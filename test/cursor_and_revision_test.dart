import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite_common_ffi/sqflite_ffi.dart';

import 'helpers/fake_remote.dart';

const String _cursorKey = 'logixa_db_sync.cursor.tasks';

/// Short, deterministic retry timings so queue-driven tests never wait.
SyncConfig _fastConfig({int batchSize = 100, bool batchPushEnabled = false}) =>
    SyncConfig.forTables(
      const ['tasks'],
      retryBaseDelay: const Duration(milliseconds: 1),
      retryMaxDelay: const Duration(milliseconds: 2),
      batchSize: batchSize,
      batchPushEnabled: batchPushEnabled,
    );

SyncEngine _engineFor(
  LocalDatabase local,
  RemoteDatabase remote, {
  SyncConfig? config,
}) {
  final resolved = config ?? _fastConfig();
  return SyncEngine(
    config: resolved,
    localDb: local,
    remoteDb: remote,
    changeTracker: ChangeTracker(local),
    conflictResolver: DefaultConflictResolver(
      defaultStrategy: resolved.defaultConflictResolution,
    ),
    queue: SyncQueue(local),
  );
}

/// In-memory local database pre-loaded with a table that the tests sync.
Future<MemoryLocalDatabase> _memoryDb() async {
  final local = MemoryLocalDatabase();
  await local.open();
  await local.createTable('tasks', const ['title TEXT', 'done INTEGER']);
  return local;
}

/// Remote double with two test hooks: [beforeInsert] runs while a single-row
/// insert is in flight (after the client sent it, before the server applied
/// it) and [beforeBatchUpsert] does the same for a batched upsert. Both let a
/// test write locally in the exact window the engine has to protect against.
class _HookRemote extends FakeRemoteDatabase {
  void Function()? beforeInsert;
  void Function()? beforeBatchUpsert;

  /// The payloads received by the most recent `upsertBatch` call.
  List<Map<String, dynamic>> lastBatchPayloads = const [];

  /// The payload received by the most recent single-row `insert` call.
  Map<String, dynamic>? lastInsertPayload;

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    lastInsertPayload = Map<String, dynamic>.from(data);
    beforeInsert?.call();
    beforeInsert = null;
    return super.insert(tableName, data, idempotencyKey: idempotencyKey);
  }

  @override
  Future<List<String>> upsertBatch(
    String tableName,
    List<Map<String, dynamic>> rows,
  ) async {
    lastBatchPayloads = rows.map(Map<String, dynamic>.from).toList();
    beforeBatchUpsert?.call();
    beforeBatchUpsert = null;
    return super.upsertBatch(tableName, rows);
  }
}

/// Remote double whose `getChangesAfter` ignores the keyset and keeps returning
/// the same page, to prove the pull loop stops instead of spinning.
class _StallingRemote extends FakeRemoteDatabase {
  int calls = 0;

  @override
  Future<List<Map<String, dynamic>>> getChangesAfter(
    String tableName,
    DateTime since, {
    required int limit,
    String? afterId,
    List<String>? columns,
  }) async {
    calls++;
    return super.getChangesAfter(
      tableName,
      DateTime.fromMillisecondsSinceEpoch(0),
      limit: limit,
    );
  }
}

/// A queued operation with no retry window so `processQueue` picks it up.
SyncOperation _dueOperation(SyncOperation operation) => SyncOperation(
  id: operation.id,
  tableName: operation.tableName,
  type: operation.type,
  data: operation.data,
  localId: operation.localId,
  remoteId: operation.remoteId,
  createdAt: operation.createdAt,
  retryCount: operation.retryCount,
  lastError: operation.lastError,
  idempotencyKey: operation.idempotencyKey,
);

void main() {
  setUpAll(sqfliteFfiInit);

  group('SyncCursor ordering', () {
    final t0 = DateTime.utc(2026, 1, 1, 12);

    test('orders by time first, then by record id', () {
      final a = SyncCursor(changeTime: t0, recordId: 'a');
      final b = SyncCursor(changeTime: t0, recordId: 'b');
      final later = SyncCursor(
        changeTime: t0.add(const Duration(microseconds: 1)),
        recordId: 'a',
      );

      expect(b.isAfter(a), isTrue);
      expect(a.isAfter(b), isFalse);
      expect(a.isAfter(a), isFalse);
      expect(later.isAfter(b), isTrue);
      expect(b.isAfter(later), isFalse);
    });

    test('a legacy timestamp-only cursor never skips tied rows', () {
      final legacy = SyncCursor(changeTime: t0);
      final row = SyncCursor(changeTime: t0, recordId: 'a');

      // A position without an id tie-break is treated as earlier than any
      // row at the same timestamp, so the next pull re-reads the ties.
      expect(row.isAfter(legacy), isTrue);
      expect(legacy.isAfter(row), isFalse);
      expect(legacy.isAfter(SyncCursor(changeTime: t0)), isFalse);
    });

    test('equality and hashCode include both halves of the position', () {
      expect(
        SyncCursor(changeTime: t0, recordId: 'a'),
        equals(SyncCursor(changeTime: t0, recordId: 'a')),
      );
      expect(
        SyncCursor(changeTime: t0, recordId: 'a').hashCode,
        SyncCursor(changeTime: t0, recordId: 'a').hashCode,
      );
      expect(
        SyncCursor(changeTime: t0, recordId: 'a'),
        isNot(equals(SyncCursor(changeTime: t0, recordId: 'b'))),
      );
      expect(
        SyncCursor(changeTime: t0, recordId: 'a'),
        isNot(equals(SyncCursor(changeTime: t0))),
      );
    });
  });

  group('Composite persisted pull cursor', () {
    test(
      'a page break inside equal timestamps resumes at the exact next row',
      () async {
        final local = await _memoryDb();
        final remote = FakeRemoteDatabase();
        const tie = 1700000000000;
        // Three rows share one timestamp; page size 2 splits them across
        // pages: [a, b] then [c].
        for (final id in ['a', 'b', 'c']) {
          remote.putRemote('tasks', {'id': id, 'title': id}, timestampMs: tie);
        }
        final engine = _engineFor(
          local,
          remote,
          config: _fastConfig(batchSize: 2),
        );
        await engine.initialize();
        addTearDown(engine.dispose);

        final result = await engine.pullTable('tasks');

        expect(result.downloaded, 3);
        expect((await local.getAll('tasks')).map((r) => r['id']), [
          'a',
          'b',
          'c',
        ]);
        final position = engine.tableCursorPositions['tasks']!;
        expect(position.changeTime.millisecondsSinceEpoch, tie);
        expect(position.recordId, 'c');
        // The public timestamp-only view still reports the change time.
        expect(engine.tableCursors['tasks']!.millisecondsSinceEpoch, tie);
        // Page 2 asked for rows strictly after (tie, 'b').
        expect(remote.getChangesAfterCalls, 2);
      },
    );

    test(
      'the keyset position is persisted and restored across restarts',
      () async {
        final local = await _memoryDb();
        final remote = FakeRemoteDatabase();
        const tie = 1700000000000;
        for (final id in ['a', 'b', 'c']) {
          remote.putRemote('tasks', {'id': id, 'title': id}, timestampMs: tie);
        }
        final first = _engineFor(
          local,
          remote,
          config: _fastConfig(batchSize: 2),
        );
        await first.initialize();
        await first.pullTable('tasks');
        await first.dispose();

        // The meta row carries both halves of the keyset position.
        final raw = await local.getMeta(_cursorKey);
        expect(raw, isNotNull);
        final decoded = jsonDecode(raw!) as Map<String, dynamic>;
        expect(decoded['id'], 'c');
        expect(
          DateTime.parse(decoded['t'] as String).millisecondsSinceEpoch,
          tie,
        );

        // A new engine on the same database restores the full position.
        final second = _engineFor(
          local,
          remote,
          config: _fastConfig(batchSize: 2),
        );
        await second.initialize();
        addTearDown(second.dispose);
        expect(second.tableCursorPositions['tasks']!.recordId, 'c');

        // Nothing new: the resumed pull must not re-read the tie group.
        final callsBefore = remote.getChangesAfterCalls;
        final resumed = await second.pullTable('tasks');
        expect(resumed.downloaded, 0);
        expect(remote.getChangesAfterCalls, callsBefore + 1);

        // A row that lands in the same millisecond but sorts after 'c' is the
        // only one the resumed cursor picks up.
        remote.putRemote('tasks', {'id': 'd', 'title': 'd'}, timestampMs: tie);
        final next = await second.pullTable('tasks');
        expect(next.downloaded, 1);
        expect((await local.getById('tasks', 'd'))!['title'], 'd');
        expect(second.tableCursorPositions['tasks']!.recordId, 'd');
      },
    );

    test(
      'reads legacy timestamp-only cursors (epoch ms and ISO-8601)',
      () async {
        final local = await _memoryDb();
        final remote = FakeRemoteDatabase();
        const legacy = 1700000000000;
        // Rows written after the legacy position; the pull must resume from it.
        remote
          ..putRemote('tasks', {
            'id': 'a',
            'title': 'a',
          }, timestampMs: legacy + 1000)
          ..putRemote('tasks', {
            'id': 'b',
            'title': 'b',
          }, timestampMs: legacy + 2000);

        // A release before 3.5.0 wrote the cursor as epoch milliseconds.
        await local.setMeta(_cursorKey, '$legacy');
        final fromEpoch = _engineFor(local, remote);
        await fromEpoch.initialize();
        expect(fromEpoch.tableCursors['tasks']!.millisecondsSinceEpoch, legacy);
        expect(fromEpoch.tableCursorPositions['tasks']!.recordId, isNull);
        final pulled = await fromEpoch.pullTable('tasks');
        expect(pulled.downloaded, 2);
        expect(fromEpoch.tableCursorPositions['tasks']!.recordId, 'b');
        await fromEpoch.dispose();

        // The ISO-8601 form written by earlier releases is accepted too.
        await local.setMeta(
          _cursorKey,
          DateTime.fromMillisecondsSinceEpoch(legacy).toIso8601String(),
        );
        final fromIso = _engineFor(local, remote);
        await fromIso.initialize();
        expect(fromIso.tableCursors['tasks']!.millisecondsSinceEpoch, legacy);
        expect(fromIso.tableCursorPositions['tasks']!.recordId, isNull);
        await fromIso.dispose();
      },
    );

    test(
      'a legacy timestamp-only cursor at a tie re-reads instead of skipping',
      () async {
        final local = await _memoryDb();
        final remote = FakeRemoteDatabase();
        const tie = 1700000000000;
        // One row sits before the tie and two share the tie timestamp.
        remote.putRemote('tasks', {
          'id': 'old',
          'title': 'old',
        }, timestampMs: tie - 1000);
        for (final id in ['a', 'b']) {
          remote.putRemote('tasks', {'id': id, 'title': id}, timestampMs: tie);
        }
        // The legacy cursor sits exactly on the tied timestamp with no id
        // tie-break. The pull starts from the timestamp (it must not skip
        // the whole tie group), and the tied rows are applied once each.
        await local.setMeta(_cursorKey, '$tie');
        final engine = _engineFor(
          local,
          remote,
          config: _fastConfig(batchSize: 1),
        );
        await engine.initialize();
        addTearDown(engine.dispose);

        final pulled = await engine.pullTable('tasks');

        // 'old' is strictly before the cursor; 'a' and 'b' are applied.
        expect(pulled.downloaded, 2);
        expect(await local.getById('tasks', 'old'), isNull);
        expect((await local.getById('tasks', 'a'))!['title'], 'a');
        expect((await local.getById('tasks', 'b'))!['title'], 'b');
        expect(engine.tableCursorPositions['tasks']!.recordId, 'b');
      },
    );

    test('restoreCursors never rolls back a newer keyset position', () async {
      final local = await _memoryDb();
      final remote = FakeRemoteDatabase();
      final t1 = DateTime.utc(2026, 1, 1, 12);
      final t2 = DateTime.utc(2026, 1, 1, 13);
      remote.putRemote('tasks', {
        'id': 'a',
        'title': 'a',
      }, timestampMs: t1.millisecondsSinceEpoch);
      final engine = _engineFor(local, remote);
      await engine.initialize();
      addTearDown(engine.dispose);
      await engine.pullTable('tasks');
      expect(engine.tableCursorPositions['tasks']!.recordId, 'a');

      // An older timestamp-only cursor from external storage is ignored.
      await engine.restoreCursors({'tasks': t1});
      expect(engine.tableCursorPositions['tasks']!.recordId, 'a');

      // An older timestamp is ignored as well.
      await engine.restoreCursors({
        'tasks': t1.subtract(const Duration(hours: 1)),
      });
      expect(engine.tableCursors['tasks'], t1);

      // A newer timestamp is accepted.
      await engine.restoreCursors({'tasks': t2});
      expect(engine.tableCursors['tasks'], t2);
      expect(engine.tableCursorPositions['tasks']!.recordId, isNull);
    });

    test('resetCursors clears both halves of the persisted position', () async {
      final local = await _memoryDb();
      final remote = FakeRemoteDatabase()
        ..putRemote('tasks', {
          'id': 'a',
          'title': 'a',
        }, timestampMs: 1700000000000);
      final engine = _engineFor(local, remote);
      await engine.initialize();
      addTearDown(engine.dispose);
      await engine.pullTable('tasks');
      expect(engine.tableCursorPositions, isNotEmpty);

      await engine.resetCursors();

      expect(engine.tableCursorPositions, isEmpty);
      expect(await local.getMeta(_cursorKey), isNull);
    });

    test(
      'a remote that keeps returning the same page stops the pull',
      () async {
        final local = await _memoryDb();
        final remote = _StallingRemote()
          ..putRemote('tasks', {
            'id': 'a',
            'title': 'a',
          }, timestampMs: 1700000000000);
        final engine = _engineFor(
          local,
          remote,
          config: _fastConfig(batchSize: 1),
        );
        await engine.initialize();
        addTearDown(engine.dispose);

        final result = await engine.pullTable('tasks');

        // First page consumes 'a'; the second identical page is detected as
        // stalled and ends the loop instead of paging forever.
        expect(remote.calls, lessThanOrEqualTo(3));
        expect(result.downloaded, greaterThanOrEqualTo(1));
        expect(engine.tableCursorPositions['tasks']!.recordId, 'a');
      },
    );

    test('realtime echoes never move the persisted keyset backwards', () async {
      final local = await _memoryDb();
      final remote = FakeRemoteDatabase();
      final t1 = DateTime.utc(2026, 1, 1, 12);
      final t2 = DateTime.utc(2026, 1, 1, 13);
      remote
        ..putRemote('tasks', {
          'id': 'a',
          'title': 'a',
        }, timestampMs: t1.millisecondsSinceEpoch)
        ..putRemote('tasks', {
          'id': 'b',
          'title': 'b',
        }, timestampMs: t2.millisecondsSinceEpoch);
      final engine = _engineFor(local, remote);
      await engine.initialize();
      addTearDown(engine.dispose);
      await engine.pullTable('tasks');
      expect(engine.tableCursorPositions['tasks']!.changeTime, t2);

      // A delayed realtime event for the older row arrives after the pull.
      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.update,
          recordId: 'a',
          data: {
            'id': 'a',
            'title': 'a2',
            'updated_at': t1.millisecondsSinceEpoch,
          },
          timestamp: t1,
        ),
      );

      expect(engine.tableCursorPositions['tasks']!.changeTime, t2);
      expect(engine.tableCursorPositions['tasks']!.recordId, 'b');
    });
  });

  group('local_revision on local writes', () {
    test(
      'MemoryLocalDatabase bumps the revision on every local write',
      () async {
        final local = await _memoryDb();

        await local.insert('tasks', const {'id': 'r1', 'title': 'One'});
        expect((await local.getSyncRecord('tasks', 'r1'))!.localRevision, 1);

        await local.update('tasks', 'r1', const {'title': 'Two'});
        expect((await local.getSyncRecord('tasks', 'r1'))!.localRevision, 2);

        // putAll is a local write as well.
        await local.putAll('tasks', const [
          {'id': 'r1', 'title': 'Three'},
          {'id': 'r2', 'title': 'Other'},
        ]);
        expect((await local.getSyncRecord('tasks', 'r1'))!.localRevision, 3);
        expect((await local.getSyncRecord('tasks', 'r2'))!.localRevision, 1);

        await local.softDelete('tasks', 'r1');
        expect((await local.getSyncRecord('tasks', 'r1'))!.localRevision, 4);
      },
    );

    test('SQLiteLocalDatabase persists local_revision across writes', () async {
      final db = SQLiteLocalDatabase(
        databaseName: 'revision_test',
        databaseFactory: databaseFactoryFfi,
        databasePath: ':memory:',
      );
      await db.open();
      addTearDown(db.close);
      await db.createTable('tasks', const ['title TEXT', 'done INTEGER']);

      final columns = await db.query('PRAGMA table_info(_sync_records)');
      expect(columns.map((c) => c['name']), contains('local_revision'));

      await db.insert('tasks', const {'id': 'r1', 'title': 'One'});
      expect((await db.getSyncRecord('tasks', 'r1'))!.localRevision, 1);

      await db.update('tasks', 'r1', const {'title': 'Two'});
      expect((await db.getSyncRecord('tasks', 'r1'))!.localRevision, 2);

      await db.putAll('tasks', const [
        {'id': 'r1', 'title': 'Three'},
        {'id': 'r2', 'title': 'Other'},
      ]);
      expect((await db.getSyncRecord('tasks', 'r1'))!.localRevision, 3);
      expect((await db.getSyncRecord('tasks', 'r2'))!.localRevision, 1);

      await db.softDelete('tasks', 'r1');
      expect((await db.getSyncRecord('tasks', 'r1'))!.localRevision, 4);
    });

    test(
      'a legacy database without local_revision is migrated on open',
      () async {
        final dir = await Directory.systemTemp.createTemp('logixa_sync_mig_');
        final path = p.join(dir.path, 'legacy.db');
        // Build the database an older release would have left behind: the
        // sync tables exist, but `_sync_records` has no `local_revision`
        // column yet.
        final raw = await databaseFactoryFfi.openDatabase(path);
        await raw.execute('''
          CREATE TABLE _sync_records (
            table_name TEXT NOT NULL,
            local_id TEXT NOT NULL,
            remote_id TEXT,
            local_updated_at INTEGER NOT NULL,
            remote_updated_at INTEGER,
            is_deleted INTEGER NOT NULL DEFAULT 0,
            is_dirty INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (table_name, local_id)
          )
        ''');
        await raw.close();

        final db = SQLiteLocalDatabase(
          databaseName: 'legacy',
          databaseFactory: databaseFactoryFfi,
          databasePath: path,
        );
        await db.open();
        addTearDown(db.close);
        await db.createTable('tasks', const ['title TEXT']);

        final columns = await db.query('PRAGMA table_info(_sync_records)');
        expect(columns.map((c) => c['name']), contains('local_revision'));

        await db.insert('tasks', const {'id': 'm1', 'title': 'Migrated'});
        expect((await db.getSyncRecord('tasks', 'm1'))!.localRevision, 1);

        try {
          await dir.delete(recursive: true);
        } on FileSystemException {
          // Best-effort cleanup on Windows, where a recently closed SQLite
          // file can stay locked for a moment.
        }
      },
    );
  });

  group('In-flight edit guard', () {
    test(
      'an edit during an in-flight single upload keeps the mapping dirty',
      () async {
        final local = await _memoryDb();
        final remote = _HookRemote();
        final engine = _engineFor(local, remote);
        await engine.initialize();
        addTearDown(engine.dispose);

        await local.insert('tasks', const {'id': 'u1', 'title': 'v1'});
        // While the insert is in flight the user edits the same row. The
        // hook runs synchronously inside the upload, before the server
        // applies the payload, and can land in the same millisecond.
        remote.beforeInsert = () {
          unawaited(local.update('tasks', 'u1', const {'title': 'v2'}));
        };

        await engine.pushTable('tasks');

        final mapping = await local.getSyncRecord('tasks', 'u1');
        expect(mapping!.isDirty, isTrue);
        expect(mapping.localRevision, 2);

        // The server received the row without the engine's internal marker:
        // `_local_revision` is kept only on the queued operation's payload.
        expect(remote.lastInsertPayload, isNotNull);
        expect(
          remote.lastInsertPayload!.keys.where((k) => k.startsWith('_')),
          isEmpty,
        );
        expect(
          remote.tables['tasks']!['u1']!.containsKey('_local_revision'),
          isFalse,
        );

        // The next pass uploads the newer edit and only then marks it clean.
        await engine.pushTable('tasks');
        expect(remote.tables['tasks']!['u1']!['title'], 'v2');
        expect((await local.getSyncRecord('tasks', 'u1'))!.isDirty, isFalse);
      },
    );

    test(
      'an edit during an in-flight batched upload keeps the mapping dirty',
      () async {
        final local = await _memoryDb();
        final remote = _HookRemote();
        final engine = _engineFor(
          local,
          remote,
          config: _fastConfig(batchPushEnabled: true),
        );
        await engine.initialize();
        addTearDown(engine.dispose);

        await local.insert('tasks', const {'id': 'b1', 'title': 'v1'});
        remote.beforeBatchUpsert = () {
          unawaited(local.update('tasks', 'b1', const {'title': 'v2'}));
        };

        await engine.pushTable('tasks');

        expect((await local.getSyncRecord('tasks', 'b1'))!.isDirty, isTrue);
        expect(remote.lastBatchPayloads, hasLength(1));
        expect(
          remote.lastBatchPayloads.single.keys.where((k) => k.startsWith('_')),
          isEmpty,
        );
        expect(
          remote.tables['tasks']!['b1']!.containsKey('_local_revision'),
          isFalse,
        );

        await engine.pushTable('tasks');
        expect(remote.tables['tasks']!['b1']!['title'], 'v2');
        expect((await local.getSyncRecord('tasks', 'b1'))!.isDirty, isFalse);
      },
    );

    test('a queued operation superseded by a newer edit does not clear the dirty flag', () async {
      final local = await _memoryDb();
      final remote = FakeRemoteDatabase();
      final engine = _engineFor(local, remote);
      await engine.initialize();
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'q1', 'title': 'v1'});
      // The upload fails, so the row enters the durable queue at revision 1.
      remote.failInsert = true;
      await engine.pushTable('tasks');
      expect(engine.queue.length, 1);
      expect((await local.getSyncRecord('tasks', 'q1'))!.isDirty, isTrue);
      remote.failInsert = false;

      // The user edits the row while the operation is queued: revision 2.
      await local.update('tasks', 'q1', const {'title': 'v2'});

      // Make the queued operation due and process it. The remote call
      // succeeds (idempotent), but completion must not mark the newer edit
      // clean.
      final pending = engine.queue.pendingOperations.single;
      await engine.queue.updateOperation(pending.id, _dueOperation(pending));
      await engine.processQueue();

      expect(engine.queue.isEmpty, isTrue);
      final mapping = await local.getSyncRecord('tasks', 'q1');
      expect(mapping!.isDirty, isTrue);
      expect(mapping.localRevision, 2);

      // The next pass uploads the newer edit.
      await engine.pushTable('tasks');
      expect(remote.tables['tasks']!['q1']!['title'], 'v2');
      expect((await local.getSyncRecord('tasks', 'q1'))!.isDirty, isFalse);
    });

    test('reconciliation discards a queued operation superseded by a newer revision', () async {
      final local = await _memoryDb();
      final remote = FakeRemoteDatabase();
      await local.insert('tasks', const {'id': 's1', 'title': 'v1'});
      final stale = SyncOperation(
        id: 'tasks_s1_insert',
        tableName: 'tasks',
        type: SyncOperationType.insert,
        localId: 's1',
        createdAt: DateTime.now(),
        idempotencyKey: 's1',
        data: {
          'id': 's1',
          'title': 'v1',
          'updated_at': DateTime.now().millisecondsSinceEpoch,
          '_local_revision': 1,
        },
      );
      await local.saveOperation(stale);
      // The row is edited again before the engine restarts: revision 2.
      await local.update('tasks', 's1', const {'title': 'v2'});

      final engine = _engineFor(local, remote);
      await engine.initialize();
      addTearDown(engine.dispose);

      expect(engine.queue.isEmpty, isTrue);
      // The mapping is still dirty, so the newer edit will be uploaded.
      expect((await local.getSyncRecord('tasks', 's1'))!.isDirty, isTrue);
    });

    test(
      'reconciliation keeps an operation that matches the current revision',
      () async {
        final local = await _memoryDb();
        final remote = FakeRemoteDatabase();
        await local.insert('tasks', const {'id': 's2', 'title': 'v1'});
        final operation = SyncOperation(
          id: 'tasks_s2_insert',
          tableName: 'tasks',
          type: SyncOperationType.insert,
          localId: 's2',
          createdAt: DateTime.now(),
          idempotencyKey: 's2',
          data: {
            'id': 's2',
            'title': 'v1',
            'updated_at': DateTime.now().millisecondsSinceEpoch,
            '_local_revision': 1,
          },
        );
        await local.saveOperation(operation);

        final engine = _engineFor(local, remote);
        await engine.initialize();
        addTearDown(engine.dispose);

        expect(engine.queue.length, 1);
        expect(engine.queue.pendingOperations.single.id, operation.id);
      },
    );
  });
}
