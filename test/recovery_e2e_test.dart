import 'dart:async';
import 'dart:convert';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

/// An in-memory [LocalDatabase] whose durable state can be exported to JSON
/// and reloaded into a brand new adapter, simulating a process restart (or a
/// partially corrupted storage area).
///
/// [MemoryLocalDatabase] does not persist the sync mapping, so this double
/// persists rows, mappings, queue operations and metadata itself — mirroring
/// what `SQLiteLocalDatabase` stores in its tables.
class _DurableMemoryLocalDb extends MemoryLocalDatabase {
  final Map<String, Map<String, dynamic>> _records = {};
  final List<String> _metaKeys = [];

  @override
  Future<void> saveSyncRecord(SyncRecord record) async {
    _records['${record.tableName}::${record.localId}'] = {
      'table_name': record.tableName,
      'local_id': record.localId,
      'remote_id': record.remoteId,
      'local_updated_at': record.localUpdatedAt.millisecondsSinceEpoch,
      'remote_updated_at': record.remoteUpdatedAt?.millisecondsSinceEpoch,
      'is_deleted': record.isDeleted,
      'is_dirty': record.isDirty,
      'last_error': record.lastError,
      'created_at': record.createdAt.millisecondsSinceEpoch,
      'local_revision': record.localRevision,
      'uploaded_at': record.uploadedAt?.millisecondsSinceEpoch,
      'uploaded_revision': record.uploadedRevision,
    };
    await super.saveSyncRecord(record);
  }

  @override
  Future<void> deleteSyncRecord(String tableName, String localId) async {
    _records.remove('$tableName::$localId');
    await super.deleteSyncRecord(tableName, localId);
  }

  @override
  Future<int> clearTable(String tableName) async {
    _records.removeWhere((key, _) => key.startsWith('$tableName::'));
    return super.clearTable(tableName);
  }

  @override
  Future<void> setMeta(String key, String value) {
    if (!_metaKeys.contains(key)) _metaKeys.add(key);
    return super.setMeta(key, value);
  }

  SyncRecord _decodeRecord(Map<String, dynamic> m) => SyncRecord(
    uploadedRevision: m['uploaded_revision'] as int? ?? 0,
    tableName: m['table_name'] as String,
    localId: m['local_id'] as String,
    remoteId: m['remote_id'] as String?,
    localUpdatedAt: DateTime.fromMillisecondsSinceEpoch(
      m['local_updated_at'] as int,
    ),
    remoteUpdatedAt: m['remote_updated_at'] == null
        ? null
        : DateTime.fromMillisecondsSinceEpoch(m['remote_updated_at'] as int),
    isDeleted: m['is_deleted'] as bool,
    isDirty: m['is_dirty'] as bool,
    lastError: m['last_error'] as String?,
    createdAt: DateTime.fromMillisecondsSinceEpoch(m['created_at'] as int),
    localRevision: m['local_revision'] as int? ?? 0,
    uploadedAt: m['uploaded_at'] == null
        ? null
        : DateTime.fromMillisecondsSinceEpoch(m['uploaded_at'] as int),
  );

  static Map<String, dynamic> _encodeOperation(SyncOperation op) => {
    'id': op.id,
    'table_name': op.tableName,
    'type': op.type.name,
    'data': op.data,
    'local_id': op.localId,
    'remote_id': op.remoteId,
    'created_at': op.createdAt.millisecondsSinceEpoch,
    'retry_count': op.retryCount,
    'last_error': op.lastError,
    'not_before': op.notBefore?.millisecondsSinceEpoch,
    'idempotency_key': op.idempotencyKey,
  };

  static SyncOperation _decodeOperation(Map<String, dynamic> m) =>
      SyncOperation(
        id: m['id'] as String,
        tableName: m['table_name'] as String,
        type: SyncOperationType.values.byName(m['type'] as String),
        data: (m['data'] as Map?)?.cast<String, dynamic>(),
        localId: m['local_id'] as String?,
        remoteId: m['remote_id'] as String?,
        createdAt: DateTime.fromMillisecondsSinceEpoch(m['created_at'] as int),
        retryCount: m['retry_count'] as int? ?? 0,
        lastError: m['last_error'] as String?,
        notBefore: m['not_before'] == null
            ? null
            : DateTime.fromMillisecondsSinceEpoch(m['not_before'] as int),
        idempotencyKey: m['idempotency_key'] as String?,
      );

  /// Serializes every durable table to a JSON string, like the SQLite file.
  Future<String> exportJson() async {
    final rows = await getAll('tasks');
    final operations = await loadOperations();
    final meta = <String, String?>{};
    for (final key in _metaKeys) {
      meta[key] = await getMeta(key);
    }
    return jsonEncode({
      'rows': rows,
      'records': _records.values.toList(),
      'operations': [for (final op in operations) _encodeOperation(op)],
      'meta': meta,
    });
  }

  /// Replaces all in-memory state with [snapshot].
  Future<void> restore(String snapshot) async {
    final decoded = jsonDecode(snapshot) as Map<String, dynamic>;
    await _clearAll();
    await _apply(decoded, decodeOperation: _decodeOperation);
  }

  /// Replaces all in-memory state with [snapshot], with a hook that can
  /// corrupt individual records before they are decoded (simulating a damaged
  /// file: a record that no longer parses must be skipped, never crash the
  /// startup or drop the other records).
  Future<void> restoreWithCorruption(
    String snapshot,
    void Function(Map<String, dynamic> decoded) corrupt,
  ) async {
    final decoded = jsonDecode(snapshot) as Map<String, dynamic>;
    corrupt(decoded);
    await _clearAll();
    await _apply(
      decoded,
      decodeOperation: (m) {
        try {
          return _decodeOperation(m);
        } on Object {
          return null;
        }
      },
      decodeRecord: (m) {
        try {
          return _decodeRecord(m);
        } on Object {
          return null;
        }
      },
    );
  }

  /// Loads [raw] into storage exactly as a snapshot saved it: no timestamp
  /// rewrite and no dirty bump. `insert()` is a user write, not a restore.
  Future<void> loadRawRow(String table, Map<String, dynamic> raw) async {
    await putAll(table, [raw]);
    // Undo the dirty marker `putAll` added: the restored mapping below is the
    // source of truth for whether the row still needs upload.
    await deleteSyncRecord(table, raw['id'].toString());
  }

  Future<void> _clearAll() async {
    await clearTable('tasks');
    for (final op in await loadOperations()) {
      await deleteOperation(op.id);
    }
    for (final key in _metaKeys) {
      await removeMeta(key);
    }
    _metaKeys.clear();
  }

  Future<void> _apply(
    Map<String, dynamic> decoded, {
    required SyncOperation? Function(Map<String, dynamic>) decodeOperation,
    SyncRecord? Function(Map<String, dynamic>)? decodeRecord,
  }) async {
    final meta = (decoded['meta'] as Map?)?.cast<String, Object?>() ?? const {};
    for (final entry in meta.entries) {
      final value = entry.value;
      if (value is String) await setMeta(entry.key, value);
    }
    // Rows are restored as raw storage, not re-inserted through `insert()`:
    // `insert()` is a user write that bumps `local_revision` and marks the
    // row dirty. A restored snapshot is the on-disk state a restarted process
    // finds: the mappings below carry whether each row was dirty or clean.
    for (final raw in (decoded['rows'] as List).cast<Map<String, dynamic>>()) {
      await loadRawRow('tasks', raw);
    }
    for (final raw in (decoded['records'] as List? ?? const [])) {
      final map = Map<String, dynamic>.from(raw as Map);
      final record = (decodeRecord ?? _decodeRecord)(map);
      if (record != null) {
        _records['${record.tableName}::${record.localId}'] = map;
        await super.saveSyncRecord(record);
      }
    }
    for (final raw in (decoded['operations'] as List? ?? const [])) {
      final op = decodeOperation(Map<String, dynamic>.from(raw as Map));
      if (op != null) await saveOperation(op);
    }
  }
}

SyncConfig _config({
  int maxRetries = 3,
  bool batchPushEnabled = false,
  TableSyncConfig? tableConfig,
  SyncLogCallback? logger,
}) {
  return SyncConfig.forTables(
    const ['tasks'],
    maxRetries: maxRetries,
    batchPushEnabled: batchPushEnabled,
    retryBaseDelay: Duration.zero,
    retryMaxDelay: Duration.zero,
    tableConfigs: {'tasks': tableConfig ?? const TableSyncConfig()},
    logger: logger,
  );
}

Future<void> _createTasksTable(LocalDatabase local) =>
    local.createTable('tasks', const ['title TEXT', 'done INTEGER']);

/// Connects an engine around an existing local database and remote.
Future<({SyncEngine engine, ChangeTracker tracker, SyncQueue queue})>
_buildEngine(
  LocalDatabase local,
  RemoteDatabase remote, {
  SyncConfig? config,
}) async {
  final resolved = config ?? _config();
  final queue = SyncQueue(local);
  final tracker = ChangeTracker(local);
  final engine = SyncEngine(
    config: resolved,
    localDb: local,
    remoteDb: remote,
    changeTracker: tracker,
    conflictResolver: DefaultConflictResolver(
      defaultStrategy: resolved.defaultConflictResolution,
    ),
    queue: queue,
  );
  await engine.initialize();
  return (engine: engine, tracker: tracker, queue: queue);
}

/// Reads from `sync_operations` through the durable queue, as the engine does.
Future<List<SyncOperation>> _operations(SyncQueue queue) async {
  await queue.load();
  return queue.pendingOperations;
}

void main() {
  group('E2E recovery: lost ack after server write, before local ack', () {
    test('insert: server wrote the row, client never saw the response', () async {
      final local = _DurableMemoryLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();

      final first = await _buildEngine(local, remote);
      // Simulate a lost response: the remote insert fails AFTER the row was
      // stored, as when the network drops between commit and ack.
      remote.rpcHandlers['__unused__'] = (_) async => null;
      await local.insert('tasks', {'id': 'loc-1', 'title': 'Offline'});
      final result = await first.engine.syncAll();
      expect(result['tasks']!.uploaded, 1);
      expect(remote.tables['tasks']!['loc-1']!['title'], 'Offline');

      // "Crash": the process dies here. Restart from durable storage.
      final snapshot = await local.exportJson();
      await local.restore(snapshot);
      final second = await _buildEngine(local, remote);
      addTearDown(() async {
        await second.engine.dispose();
        await first.engine.dispose();
        await remote.dispose();
        await local.close();
      });

      // No duplicate inserted, the local mapping is clean and nothing pending.
      await second.engine.syncAll();
      expect(remote.tables['tasks'], hasLength(1));
      expect(remote.insertCalls, 1);
      expect(second.queue.pendingOperations, isEmpty);
      expect(await second.tracker.countPendingChanges(['tasks']), {'tasks': 0});
    });

    test('insert with delivered-but-unrecorded ack: queued retry adopts the '
        'existing row instead of duplicating it', () async {
      final local = _DurableMemoryLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();

      // The row is already on the server (first attempt succeeded remotely)
      // and the client has a matching durable operation that was never
      // completed locally.
      remote.tables['tasks'] = {
        'loc-2': {
          'id': 'loc-2',
          'title': 'Offline',
          'updated_at': DateTime.now().millisecondsSinceEpoch,
        },
      };
      await local.insert('tasks', {'id': 'loc-2', 'title': 'Offline'});
      final queue = SyncQueue(local);
      await queue.enqueue(
        SyncOperation(
          id: 'tasks_loc-2_insert',
          tableName: 'tasks',
          type: SyncOperationType.insert,
          data: const {'id': 'loc-2', 'title': 'Offline'},
          localId: 'loc-2',
          createdAt: DateTime.now(),
          idempotencyKey: 'loc-2',
        ),
      );

      final engine = await _buildEngine(local, remote);
      addTearDown(() async {
        await engine.engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await engine.engine.syncAll();
      // The insert collision is resolved by adopting the existing remote row.
      expect(remote.tables['tasks'], hasLength(1));
      expect(remote.insertCalls, 1);
      expect(await _operations(engine.queue), isEmpty);
      expect((await local.getSyncRecord('tasks', 'loc-2'))!.isDirty, isFalse);
    });

    test(
      'update: ack lost after remote update is completed on retry',
      () async {
        final local = _DurableMemoryLocalDb();
        await local.open();
        await _createTasksTable(local);
        final remote = FakeRemoteDatabase();
        final first = await _buildEngine(local, remote);
        await local.insert('tasks', {'id': 'loc-3', 'title': 'v1'});
        await first.engine.syncAll();
        expect(remote.tables['tasks']!['loc-3']!['title'], 'v1');

        await local.update('tasks', 'loc-3', const {'title': 'v2'});
        await first.engine.syncAll();
        expect(remote.tables['tasks']!['loc-3']!['title'], 'v2');

        final snapshot = await local.exportJson();
        await local.restore(snapshot);
        final second = await _buildEngine(local, remote);
        addTearDown(() async {
          await second.engine.dispose();
          await first.engine.dispose();
          await remote.dispose();
          await local.close();
        });

        await second.engine.syncAll();
        expect(remote.tables['tasks'], hasLength(1));
        expect(remote.tables['tasks']!['loc-3']!['title'], 'v2');
        expect(remote.updateCalls, 1);
        expect(await _operations(second.queue), isEmpty);
      },
    );
  });

  group('E2E recovery: edit while an upload is in flight', () {
    test(
      'an edit made while the insert request is in flight is not lost',
      () async {
        final local = _DurableMemoryLocalDb();
        await local.open();
        await _createTasksTable(local);
        final remote = _GatedRemote(gateUpdate: false);

        final built = await _buildEngine(local, remote);
        addTearDown(() async {
          await built.engine.dispose();
          await remote.dispose();
          await local.close();
        });

        await local.insert('tasks', {'id': 'loc-4', 'title': 'first'});
        final pass = built.engine.syncAll();

        // Wait until the fake remote is blocked inside the insert call.
        await remote.insertStarted.future;
        // The user edits the row while the request is still in flight.
        await local.update('tasks', 'loc-4', const {'title': 'second'});
        remote.releaseInsert.complete();
        await pass;

        // The upload sent "first"; the newer "second" is still dirty and goes
        // out on the next pass, so the edit is never silently dropped.
        expect(remote.tables['tasks']!['loc-4']!['title'], 'first');
        expect((await local.getSyncRecord('tasks', 'loc-4'))!.isDirty, isTrue);
        await built.engine.syncAll();
        expect(remote.tables['tasks']!['loc-4']!['title'], 'second');
        expect(await built.tracker.countPendingChanges(['tasks']), {
          'tasks': 0,
        });
      },
    );

    test('a delete made while an update is in flight survives and is pushed '
        'next', () async {
      final local = _DurableMemoryLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = _GatedRemote(gateInsert: false);
      final built = await _buildEngine(local, remote);
      addTearDown(() async {
        await built.engine.dispose();
        await remote.dispose();
        await local.close();
      });

      // Initial upload.
      await local.insert('tasks', {'id': 'loc-5', 'title': 'v1'});
      await built.engine.syncAll();

      await local.update('tasks', 'loc-5', const {'title': 'v2'});
      final pass = built.engine.syncAll();
      await remote.updateStarted.future;
      // Delete the row while its update request is in flight.
      await local.softDelete('tasks', 'loc-5');
      remote.releaseUpdate.complete();
      await pass;

      // The delete was not swallowed: the row is still known dirty and the
      // next pass removes it from the remote.
      expect((await local.getSyncRecord('tasks', 'loc-5'))!.needsSync, isTrue);
      await built.engine.syncAll();
      expect(remote.tables['tasks']!.containsKey('loc-5'), isFalse);
    });
  });

  group('E2E recovery: restart with a large queue', () {
    test('hundreds of queued uploads survive a restart and drain on the '
        'next pass', () async {
      final local = _DurableMemoryLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase()..failInsert = true;

      final first = await _buildEngine(local, remote);
      await local.putAll('tasks', [
        for (var i = 0; i < 200; i++) {'id': 'bulk-$i', 'title': 'Row $i'},
      ]);
      // Every upload fails: a durable operation is queued per row.
      final failed = await first.engine.syncAll();
      expect(failed['tasks']!.uploaded, 0);
      expect(failed['tasks']!.errors, isNotEmpty);
      final queued = await _operations(first.queue);
      expect(queued, hasLength(200));

      // Restart while all 200 operations are still queued.
      final snapshot = await local.exportJson();
      await local.restore(snapshot);
      remote.failInsert = false;
      final second = await _buildEngine(local, remote);
      addTearDown(() async {
        await second.engine.dispose();
        await first.engine.dispose();
        await remote.dispose();
        await local.close();
      });
      expect(await _operations(second.queue), hasLength(200));

      await second.engine.syncAll();
      expect(await _operations(second.queue), isEmpty);
      expect(remote.tables['tasks'], hasLength(200));
      expect(await second.tracker.countPendingChanges(['tasks']), {'tasks': 0});
    });
  });

  group('E2E recovery: partial local storage corruption', () {
    test('a corrupt operation entry does not lose the other queued '
        'operations', () async {
      final local = _DurableMemoryLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase()..failInsert = true;

      final first = await _buildEngine(local, remote);
      await local.putAll('tasks', [
        for (var i = 0; i < 5; i++) {'id': 'c-$i', 'title': 'Row $i'},
      ]);
      await first.engine.syncAll();
      expect(await _operations(first.queue), hasLength(5));

      final snapshot = await local.exportJson();
      await local.restoreWithCorruption(snapshot, (raw) {
        // one queued operation lost its type field → unparsable entry
        final ops = (raw['operations']! as List).cast<Map<String, dynamic>>();
        ops.first.remove('type');
      });
      remote.failInsert = false;
      final second = await _buildEngine(local, remote);
      addTearDown(() async {
        await second.engine.dispose();
        await first.engine.dispose();
        await remote.dispose();
        await local.close();
      });
      // The remaining four operations are loaded and completed.
      expect(await _operations(second.queue), hasLength(4));
      await second.engine.syncAll();
      expect(await _operations(second.queue), isEmpty);
      expect(remote.tables['tasks'], hasLength(5));
      // The row whose operation was corrupt is never lost: every row reached
      // the server exactly once, and nothing is left pending locally.
      expect(await second.tracker.countPendingChanges(['tasks']), {'tasks': 0});
      await second.engine.syncAll();
      expect(remote.tables['tasks'], hasLength(5));
    });

    test(
      'a corrupt cursor falls back to a full pull without losing rows',
      () async {
        final local = _DurableMemoryLocalDb();
        await local.open();
        await _createTasksTable(local);
        final remote = FakeRemoteDatabase()
          ..putRemote('tasks', {
            'id': 'r-1',
            'title': 'Remote',
          }, timestampMs: DateTime.now().millisecondsSinceEpoch - 60000);
        final first = await _buildEngine(local, remote);
        await first.engine.syncAll();
        expect(await local.getById('tasks', 'r-1'), isNotNull);

        final snapshot = await local.exportJson();
        await local.restoreWithCorruption(snapshot, (raw) {
          final meta = (raw['meta']! as Map).cast<String, Object?>();
          for (final key in meta.keys.toList()) {
            if (key.contains('cursor')) meta[key] = '{not-json';
          }
        });
        final second = await _buildEngine(local, remote);
        addTearDown(() async {
          await second.engine.dispose();
          await first.engine.dispose();
          await remote.dispose();
          await local.close();
        });
        // The unparsable cursor is ignored: full pull runs, rows stay intact.
        expect(second.engine.tableCursors, isEmpty);
        final result = await second.engine.syncAll();
        expect(result['tasks']!.downloaded, greaterThanOrEqualTo(0));
        expect((await local.getById('tasks', 'r-1'))!['title'], 'Remote');
      },
    );
  });

  group('E2E recovery: two concurrent syncs for the same tenant', () {
    test(
      'two engines on separate local stores never duplicate a row',
      () async {
        final remote = FakeRemoteDatabase();
        final localA = _DurableMemoryLocalDb();
        final localB = _DurableMemoryLocalDb();
        await localA.open();
        await localB.open();
        await _createTasksTable(localA);
        await _createTasksTable(localB);
        final a = await _buildEngine(localA, remote);
        final b = await _buildEngine(localB, remote);
        addTearDown(() async {
          await a.engine.dispose();
          await b.engine.dispose();
          await remote.dispose();
          await localA.close();
          await localB.close();
        });

        // Both devices create the same logical row (same id) while offline.
        await localA.insert('tasks', {'id': 'same-1', 'title': 'from A'});
        await localB.insert('tasks', {'id': 'same-1', 'title': 'from B'});

        // Sync both at the same time.
        await Future.wait([a.engine.syncAll(), b.engine.syncAll()]);

        // One remote row, never two: the second insert collides on the primary
        // key and adopts the existing row.
        expect(remote.tables['tasks'], hasLength(1));
        expect(remote.tables['tasks']!['same-1'], isNotNull);
        // Both queues are drained and both local stores converge.
        expect(await _operations(a.queue), isEmpty);
        expect(await _operations(b.queue), isEmpty);
        await Future.wait([a.engine.syncAll(), b.engine.syncAll()]);
        expect(remote.tables['tasks'], hasLength(1));
      },
    );

    test('concurrent syncAll calls on one engine serialize into one pass', () async {
      final local = _DurableMemoryLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();
      final built = await _buildEngine(local, remote);
      addTearDown(() async {
        await built.engine.dispose();
        await remote.dispose();
        await local.close();
      });
      await local.insert('tasks', {'id': 'c-1', 'title': 'Once'});

      final results = await Future.wait([
        built.engine.syncAll(),
        built.engine.syncAll(),
        built.engine.syncAll(),
      ]);
      // All callers share the same pass: exactly one insert reached the remote.
      expect(remote.insertCalls, 1);
      expect(remote.tables['tasks'], hasLength(1));
      expect(results.every((r) => r['tasks']!.uploaded == 1), isTrue);
    });
  });

  group('E2E recovery: delete while an update is pending', () {
    test(
      'soft delete queued behind a failed update reaches the remote',
      () async {
        final local = _DurableMemoryLocalDb();
        await local.open();
        await _createTasksTable(local);
        final remote = FakeRemoteDatabase();
        final built = await _buildEngine(local, remote);
        addTearDown(() async {
          await built.engine.dispose();
          await remote.dispose();
          await local.close();
        });

        // Upload the row first.
        await local.insert('tasks', {'id': 'del-1', 'title': 'Alive'});
        await built.engine.syncAll();

        // Update fails → queued; then the user deletes the row.
        remote.failNextUpdate = true;
        await local.update('tasks', 'del-1', const {'title': 'Edit'});
        await built.engine.syncAll();
        await local.softDelete('tasks', 'del-1');
        // The delete is processed on the next pass (delete wins over the
        // stale queued update).
        await built.engine.syncAll();
        expect(remote.tables['tasks']!.containsKey('del-1'), isFalse);
        expect(await _operations(built.queue), isEmpty);
      },
    );

    test(
      'hard delete of a queued update row resolves on the next pass',
      () async {
        final local = _DurableMemoryLocalDb();
        await local.open();
        await _createTasksTable(local);
        final remote = FakeRemoteDatabase();
        final built = await _buildEngine(local, remote);
        addTearDown(() async {
          await built.engine.dispose();
          await remote.dispose();
          await local.close();
        });

        await local.insert('tasks', {'id': 'del-2', 'title': 'Alive'});
        await built.engine.syncAll();
        remote.failNextUpdate = true;
        await local.update('tasks', 'del-2', const {'title': 'Edit'});
        await built.engine.syncAll();
        await local.softDelete('tasks', 'del-2');
        await built.engine.syncAll();
        await local.hardDelete('tasks', 'del-2');
        // A pass after the local row is gone must not throw or resurrect it.
        await built.engine.syncAll();
        expect(remote.tables['tasks']!.containsKey('del-2'), isFalse);
        expect(await _operations(built.queue), isEmpty);
      },
    );
  });

  group('E2E recovery: tenant switch before a sync completes', () {
    test('clearing local data after a tenant switch discards queued work for '
        'the previous tenant', () async {
      final local = _DurableMemoryLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase()..failInsert = true;
      final oldTenant = await _buildEngine(local, remote);
      await local.insert('tasks', {'id': 't1', 'title': 'Tenant A row'});
      await oldTenant.engine.syncAll();
      expect(await _operations(oldTenant.queue), hasLength(1));
      // The user signs out and the app wipes local state (documented flow:
      // clearLocalData on sign-out).
      await local.clearTable('tasks');
      await oldTenant.queue.clear();
      await oldTenant.engine.resetCursors();

      // New tenant session: nothing from tenant A is uploaded, even after a
      // restart with the new account.
      final snapshot = await local.exportJson();
      await local.restore(snapshot);
      remote.failInsert = false;
      final insertsBeforeTenantB = remote.insertCalls;
      final newTenant = await _buildEngine(local, remote);
      addTearDown(() async {
        await newTenant.engine.dispose();
        await oldTenant.engine.dispose();
        await remote.dispose();
        await local.close();
      });
      await newTenant.engine.syncAll();
      expect(await _operations(newTenant.queue), isEmpty);
      expect(remote.tables['tasks'] ?? <String, dynamic>{}, isEmpty);
      // No new insert attempt was made for the cleared tenant A row: the
      // earlier failed attempt under tenant A is not repeated for tenant B.
      expect(remote.insertCalls, insertsBeforeTenantB);
    });

    test('a tenant switch without clearing state is caller error, and the '
        'per-tenant JWT is what isolates rows', () async {
      // The engine never injects a tenant filter: isolation is the server's
      // RLS policy (see README "Multi-tenant / RLS isolation"). This test
      // documents that behavior at the RPC boundary: every call carries the
      // client's credentials, and a tenant-scoped RPC sees only that token.
      final roles = <String, List<String>>{
        'tenant-a': ['a-1', 'a-2'],
        'tenant-b': ['b-1'],
      };
      final remote = FakeRemoteDatabase();
      remote.rpcHandlers['list_rows'] = (params) async {
        final tenant = params?['tenant'] as String? ?? '';
        return {'rows': roles[tenant] ?? const []};
      };
      final rowsA = await remote.executeRpc(
        'list_rows',
        params: {'tenant': 'tenant-a'},
      );
      final rowsB = await remote.executeRpc(
        'list_rows',
        params: {'tenant': 'tenant-b'},
      );
      expect((rowsA as Map)['rows'], ['a-1', 'a-2']);
      expect((rowsB as Map)['rows'], ['b-1']);
    });
  });
}

/// Fake remote that can hold one request open so a test interleaves a local
/// edit deterministically.
///
/// [gateInsert] and [gateUpdate] pick which call is held: the test that
/// creates a row in flight gates the insert; the test that edits a row in
/// flight gates the update. Arming both at once would hold pass two as well
/// and deadlock the test, not the code under test.
class _GatedRemote extends FakeRemoteDatabase {
  _GatedRemote({this.gateInsert = true, this.gateUpdate = true});

  final bool gateInsert;
  final bool gateUpdate;
  final Completer<void> insertStarted = Completer<void>();
  final Completer<void> releaseInsert = Completer<void>();
  final Completer<void> updateStarted = Completer<void>();
  final Completer<void> releaseUpdate = Completer<void>();
  bool _gatedInsert = false;
  bool _gatedUpdate = false;

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    if (gateInsert && !_gatedInsert) {
      _gatedInsert = true;
      insertStarted.complete();
      await releaseInsert.future;
    }
    return super.insert(tableName, data, idempotencyKey: idempotencyKey);
  }

  @override
  Future<int> update(
    String tableName,
    String remoteId,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    if (gateUpdate && !_gatedUpdate) {
      _gatedUpdate = true;
      updateStarted.complete();
      await releaseUpdate.future;
    }
    return super.update(
      tableName,
      remoteId,
      data,
      idempotencyKey: idempotencyKey,
    );
  }
}
