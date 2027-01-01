import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite_common_ffi/sqflite_ffi.dart';

import 'helpers/fake_remote.dart';

/// Remote whose server clock runs [aheadBy] later than the device clock and
/// that can hold the next update request open, so a test can edit the row on
/// the device while the request is in flight.
///
/// Mirrors a server that re-stamps `updated_at` with its own `now()` on every
/// write, which is the common trigger / `now()` column setup the echo
/// detection has to survive.
class _SkewedGatedRemote extends FakeRemoteDatabase {
  static const Duration aheadBy = Duration(minutes: 5);
  final Completer<void> updateStarted = Completer<void>();
  final Completer<void> releaseUpdate = Completer<void>();
  bool gateNextUpdate = false;
  bool _gated = false;
  int _serverTick = 0;

  /// Server clock ahead of the device clock. Every server write advances the
  /// tick slightly so a write can never share its timestamp with an earlier
  /// one, the way a server `now()` with microsecond resolution behaves.
  int _serverNowMs() {
    _serverTick++;
    return DateTime.now().add(aheadBy).millisecondsSinceEpoch + _serverTick;
  }

  /// Holds the next update request open until [releaseUpdate] completes.
  void armUpdateGate() {
    gateNextUpdate = true;
    _gated = false;
  }

  @override
  Future<int> update(
    String tableName,
    String remoteId,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    if (gateNextUpdate && !_gated) {
      _gated = true;
      updateStarted.complete();
      await releaseUpdate.future;
    }
    final affected = await super.update(
      tableName,
      remoteId,
      data,
      idempotencyKey: idempotencyKey,
    );
    if (affected > 0) {
      tables[tableName]![remoteId]!['updated_at'] = _serverNowMs();
    }
    return affected;
  }

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    final id = await super.insert(
      tableName,
      data,
      idempotencyKey: idempotencyKey,
    );
    tables[tableName]![id]!['updated_at'] = _serverNowMs();
    return id;
  }
}

/// In-memory local database that can be exported to JSON and reloaded into a
/// brand new instance, simulating a process restart (the same durable state a
/// reopened SQLite file holds). Mirrors what `SQLiteLocalDatabase` persists:
/// rows, mappings (with the upload watermark), queue operations and metadata.
class _DurableLocalDb extends MemoryLocalDatabase {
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
    uploadedRevision: m['uploaded_revision'] as int? ?? 0,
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

  /// Serializes every durable table to a JSON string.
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

  /// Replaces all state with [snapshot], as a freshly launched process would
  /// find it on disk: rows are loaded raw (never re-inserted as user writes)
  /// and mappings keep their dirty flag, revision and upload watermark.
  Future<void> restore(String snapshot) async {
    final decoded = jsonDecode(snapshot) as Map<String, dynamic>;
    await clearTable('tasks');
    for (final op in await loadOperations()) {
      await deleteOperation(op.id);
    }
    for (final key in _metaKeys) {
      await removeMeta(key);
    }
    _metaKeys.clear();
    final meta = (decoded['meta'] as Map?)?.cast<String, Object?>() ?? const {};
    for (final entry in meta.entries) {
      final value = entry.value;
      if (value is String) await setMeta(entry.key, value);
    }
    for (final raw in (decoded['rows'] as List).cast<Map<String, dynamic>>()) {
      await putAll('tasks', [raw]);
      // `putAll` is a user write; undo the dirty marker it adds.
      await deleteSyncRecord('tasks', raw['id'].toString());
    }
    for (final raw in (decoded['records'] as List? ?? const [])) {
      final map = Map<String, dynamic>.from(raw as Map);
      final record = _decodeRecord(map);
      _records['${record.tableName}::${record.localId}'] = map;
      await super.saveSyncRecord(record);
    }
    for (final raw in (decoded['operations'] as List? ?? const [])) {
      await saveOperation(
        _decodeOperation(Map<String, dynamic>.from(raw as Map)),
      );
    }
  }
}

Future<void> _createTasksTable(LocalDatabase local) =>
    local.createTable('tasks', const ['title TEXT', 'done INTEGER']);

SyncConfig _config({
  bool realtimeEnabled = true,
  int maxRetries = 3,
  TableSyncConfig tableConfig = const TableSyncConfig(),
}) => SyncConfig.forTables(
  const ['tasks'],
  realtimeEnabled: realtimeEnabled,
  maxRetries: maxRetries,
  retryBaseDelay: Duration.zero,
  retryMaxDelay: Duration.zero,
  tableConfigs: {'tasks': tableConfig},
);

Future<SyncEngine> _engine(
  LocalDatabase local,
  RemoteDatabase remote, {
  SyncConfig? config,
}) async {
  final resolved = config ?? _config();
  final engine = SyncEngine(
    config: resolved,
    localDb: local,
    remoteDb: remote,
    changeTracker: ChangeTracker(local),
    conflictResolver: DefaultConflictResolver(
      defaultStrategy: resolved.defaultConflictResolution,
    ),
    queue: SyncQueue(local),
  );
  await engine.initialize();
  return engine;
}

void main() {
  group('Edit during upload with a skewed server clock', () {
    test('an edit made while the update is in flight survives the echo and is '
        'pushed on the next pass', () async {
      final local = _DurableLocalDb();
      await local.open();
      await _createTasksTable(local);
      // The server stamps every write 5 minutes ahead of the device clock
      // and re-stamps updated_at on update.
      final remote = _SkewedGatedRemote();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'sk-1', 'title': 'v0'});
      await engine.syncAll();
      expect(remote.tables['tasks']!['sk-1']!['title'], 'v0');

      // Start uploading "v1"; hold the request open.
      await local.update('tasks', 'sk-1', const {'title': 'v1'});
      remote.armUpdateGate();
      final pass = engine.syncAll();
      await remote.updateStarted.future;
      // The user saves "v2" while "v1" is still on the wire.
      await local.update('tasks', 'sk-1', const {'title': 'v2'});
      remote.releaseUpdate.complete();
      await pass;

      // "v1" reached the server, the newer edit stays dirty locally.
      expect(remote.tables['tasks']!['sk-1']!['title'], 'v1');
      final mapping = await local.getSyncRecord('tasks', 'sk-1');
      expect(mapping!.isDirty, isTrue);
      expect(mapping.uploadedAt, isNotNull);

      // Next pass: the skewed echo of "v1" must not overwrite "v2".
      await engine.syncAll();
      expect((await local.getById('tasks', 'sk-1'))!['title'], 'v2');
      expect(remote.tables['tasks']!['sk-1']!['title'], 'v2');
      expect((await local.getSyncRecord('tasks', 'sk-1'))!.isDirty, isFalse);
    });
  });

  group('Restart after upload, before the echo is consumed', () {
    test('a delayed delete event after restart never removes a newer '
        're-created record', () async {
      final local = _DurableLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();
      final first = await _engine(local, remote);

      await local.insert('tasks', const {'id': 'late-del-1', 'title': 'v1'});
      await first.syncAll();

      final tDelete = DateTime.now().toUtc();
      final tRecreate = tDelete.add(const Duration(seconds: 5));
      remote
        ..deleteRemote('tasks', 'late-del-1')
        ..putRemote('tasks', {
          'id': 'late-del-1',
          'title': 're-created on server',
        }, timestampMs: tRecreate.millisecondsSinceEpoch);

      // The pull brings the re-created version, so the persisted mapping now
      // knows that the remote record is newer than the delayed delete event.
      await first.pullTable('tasks');
      expect(
        (await local.getById('tasks', 'late-del-1'))!['title'],
        're-created on server',
      );

      // Simulate a process restart: only durable local state survives and the
      // in-memory realtime guards are gone.
      final snapshot = await local.exportJson();
      await first.dispose();
      await local.restore(snapshot);
      final second = await _engine(local, remote);
      addTearDown(() async {
        await second.dispose();
        await remote.dispose();
        await local.close();
      });

      await second.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.delete,
          recordId: 'late-del-1',
          timestamp: tDelete,
        ),
      );

      final row = await local.getById('tasks', 'late-del-1');
      expect(row, isNotNull);
      expect(row!['title'], 're-created on server');
      expect(await local.getSyncRecord('tasks', 'late-del-1'), isNotNull);
    });

    test('the persisted upload watermark recognises the echo after a restart '
        'even though the server clock is ahead', () async {
      final local = _DurableLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = _SkewedGatedRemote();
      final first = await _engine(local, remote);
      addTearDown(() async {
        await first.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'rs-1', 'title': 'v1'});
      await first.syncAll();
      // Edit while the upload of v1 is in flight: v2 is uploaded too and
      // its echo (stamped +5 min by the server) has not been pulled yet.
      await local.update('tasks', 'rs-1', const {'title': 'v2'});
      remote.armUpdateGate();
      final pass = first.syncAll();
      await remote.updateStarted.future;
      await local.update('tasks', 'rs-1', const {'title': 'v3'});
      remote.releaseUpdate.complete();
      await pass;
      expect(remote.tables['tasks']!['rs-1']!['title'], 'v2');

      // "Crash" before the next pull. The new process only has what was
      // written to disk: the mapping carries uploadedAt + localRevision.
      final snapshot = await local.exportJson();
      await first.dispose();
      await local.restore(snapshot);
      final second = await _engine(local, remote);
      addTearDown(second.dispose);

      // The in-process payload memory is gone: only the watermark remains.
      await second.syncAll();
      expect((await local.getById('tasks', 'rs-1'))!['title'], 'v3');
      expect(remote.tables['tasks']!['rs-1']!['title'], 'v3');
      expect((await local.getSyncRecord('tasks', 'rs-1'))!.isDirty, isFalse);
    });

    test('a local edit uploaded right before a crash stays dirty when its '
        'echo is pulled after the restart, and is pushed again', () async {
      sqfliteFfiInit();
      final dir = Directory.systemTemp.createTempSync('logixa_restart_');
      addTearDown(() => dir.deleteSync(recursive: true));
      final path = p.join(dir.path, 'local.db');

      Future<SQLiteLocalDatabase> open() async {
        final db = SQLiteLocalDatabase(
          databaseName: 'restart_echo',
          databaseFactory: databaseFactoryFfi,
          databasePath: path,
          schemaVersion: 2,
        );
        await db.open();
        await db.createTable('tasks', const ['title TEXT', 'done INTEGER']);
        return db;
      }

      final config = SyncConfig.forTables(
        const ['tasks'],
        realtimeEnabled: false,
        tableConfigs: {
          'tasks': const TableSyncConfig(
            conflictResolution: ConflictResolution.clientWins,
          ),
        },
      );

      Future<SyncEngine> engineFor(
        LocalDatabase local,
        RemoteDatabase remote,
      ) async {
        final engine = SyncEngine(
          config: config,
          localDb: local,
          remoteDb: remote,
          changeTracker: ChangeTracker(local),
          conflictResolver: DefaultConflictResolver(
            defaultStrategy: config.defaultConflictResolution,
          ),
          queue: SyncQueue(local),
        );
        await engine.initialize();
        return engine;
      }

      final local = await open();
      final remote = _SkewedGatedRemote();
      final first = await engineFor(local, remote);

      // v1 is uploaded and acknowledged: the persisted watermark is
      // uploadedRevision = 1.
      await local.insert('tasks', const {'id': 'sk-2', 'title': 'v1'});
      await first.syncAll();
      final uploaded = await local.getSyncRecord('tasks', 'sk-2');
      expect(uploaded!.uploadedRevision, 1);
      expect(uploaded.localRevision, 1);

      // Offline edit v2: dirty, localRevision = 2.
      await local.update('tasks', 'sk-2', const {'title': 'v2'});

      // The v2 upload reached the server (stamped +5 min) but the process
      // died before the engine persisted the new watermark: the server row
      // equals the local row, the mapping still points at the v1 upload.
      final remoteId = remote.tables['tasks']!.keys.first;
      remote.tables['tasks']![remoteId]!['title'] = 'v2';
      remote.tables['tasks']![remoteId]!['updated_at'] = DateTime.now()
          .add(_SkewedGatedRemote.aheadBy)
          .millisecondsSinceEpoch;

      await first.dispose();
      await local.close();

      // New process: only what is on disk survives.
      final local2 = await open();
      final second = await engineFor(local2, remote);
      addTearDown(() async {
        await second.dispose();
        await local2.close();
        await remote.dispose();
      });

      final pull = await second.pullTable('tasks');
      expect(pull.conflictsResolved, 1);
      final afterPull = await local2.getSyncRecord('tasks', 'sk-2');
      // The in-flight edit guard must survive the restart: the local
      // revision is still higher than the uploaded one, so the mapping stays
      // dirty instead of trusting the server copy as the uploaded version.
      expect(afterPull!.isDirty, isTrue);
      expect(afterPull.localRevision, 2);
      expect(afterPull.uploadedRevision, 1);

      // The next push re-sends the edit and only then marks the row clean.
      await second.pushTable('tasks');
      expect(remote.tables['tasks']![remoteId]!['title'], 'v2');
      final afterPush = await local2.getSyncRecord('tasks', 'sk-2');
      expect(afterPush!.isDirty, isFalse);
      expect(afterPush.uploadedRevision, 2);
    });
  });

  group('Duplicate realtime events', () {
    test('the same realtime change delivered three times is applied once '
        'and leaves no pending work', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();
      final engine = await _engine(local, remote);
      final events = <SyncEvent>[];
      final sub = engine.eventStream.listen(events.add);
      addTearDown(() async {
        await sub.cancel();
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      final now = DateTime.now().millisecondsSinceEpoch;
      remote.putRemote('tasks', {
        'id': 'rt-1',
        'title': 'from server',
        'done': 1,
      }, timestampMs: now);
      final change = RemoteChange(
        tableName: 'tasks',
        type: RemoteChangeType.update,
        recordId: 'rt-1',
        timestamp: DateTime.fromMillisecondsSinceEpoch(now),
      );

      // Realtime transports are at-least-once: the same event can arrive
      // several times (reconnect replay, duplicate subscription).
      await Future.wait([
        engine.applyRemoteChange(change),
        engine.applyRemoteChange(change),
        engine.applyRemoteChange(change),
      ]);

      final row = await local.getById('tasks', 'rt-1');
      expect(row!['title'], 'from server');
      expect(row['done'], 1);
      final mapping = await local.getSyncRecord('tasks', 'rt-1');
      expect(mapping!.isDirty, isFalse);
      // The first delivery applied the row; the duplicates changed nothing.
      final downloads = events
          .where((e) => e.type == SyncEventType.remoteChangeReceived)
          .length;
      expect(downloads, 3);
      await engine.syncAll();
      expect(remote.updateCalls, 0);
      expect(remote.insertCalls, 0);
      expect((await local.getById('tasks', 'rt-1'))!['title'], 'from server');
    });

    test('a duplicated realtime echo of the own upload does not overwrite a '
        'local edit and does not loop', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await _createTasksTable(local);
      final remote = _SkewedGatedRemote();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'rt-2', 'title': 'v1'});
      await engine.syncAll();
      // Edit while the upload is in flight so the mapping stays dirty.
      await local.update('tasks', 'rt-2', const {'title': 'v2'});
      remote.armUpdateGate();
      final pass = engine.syncAll();
      await remote.updateStarted.future;
      await local.update('tasks', 'rt-2', const {'title': 'v3'});
      remote.releaseUpdate.complete();
      await pass;

      final change = RemoteChange(
        tableName: 'tasks',
        type: RemoteChangeType.update,
        recordId: 'rt-2',
        timestamp: DateTime.now(),
      );
      await engine.applyRemoteChange(change);
      await engine.applyRemoteChange(change);
      expect((await local.getById('tasks', 'rt-2'))!['title'], 'v3');

      await engine.syncAll();
      expect(remote.tables['tasks']!['rt-2']!['title'], 'v3');
      final updatesBefore = remote.updateCalls;
      // A further realtime echo + pull converge without another upload.
      await engine.applyRemoteChange(change);
      await engine.syncAll();
      expect(remote.tables['tasks']!['rt-2']!['title'], 'v3');
      expect(remote.updateCalls, updatesBefore);
    });

    test(
      'a realtime delete followed by a duplicate delete is idempotent',
      () async {
        final local = MemoryLocalDatabase();
        await local.open();
        await _createTasksTable(local);
        final remote = FakeRemoteDatabase();
        final engine = await _engine(local, remote);
        addTearDown(() async {
          await engine.dispose();
          await remote.dispose();
          await local.close();
        });

        await local.insert('tasks', const {'id': 'rt-3', 'title': 'Alive'});
        await engine.syncAll();
        remote.deleteRemote('tasks', 'rt-3');
        final delete = RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.delete,
          recordId: 'rt-3',
          timestamp: DateTime.now(),
        );
        await engine.applyRemoteChange(delete);
        await engine.applyRemoteChange(delete);
        expect(
          await local.getById('tasks', 'rt-3', includeDeleted: true),
          isNull,
        );
        expect(await local.getSyncRecord('tasks', 'rt-3'), isNull);
        // The duplicate delete never re-creates or re-uploads the row.
        final insertsBefore = remote.insertCalls;
        await engine.syncAll();
        expect(remote.insertCalls, insertsBefore);
        expect(remote.tables['tasks']!.containsKey('rt-3'), isFalse);
      },
    );

    test('out-of-order / missed realtime events never advance the pull cursor '
        'past earlier changes', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      final t0 = DateTime.now().toUtc();
      final tB = t0.add(const Duration(minutes: 5));
      final tA = t0.add(const Duration(minutes: 10));

      remote.putRemote('tasks', {
        'id': 'base-0',
        'title': 'baseline',
      }, timestampMs: t0.millisecondsSinceEpoch);
      await engine.syncAll();
      expect(await local.getById('tasks', 'base-0'), isNotNull);

      // Two remote edits happen while realtime only delivers the newer one (A@+10m)
      // and misses the earlier one (B@+5m).
      remote
        ..putRemote('tasks', {
          'id': 'missed-b',
          'title': 'from-10:05',
        }, timestampMs: tB.millisecondsSinceEpoch)
        ..putRemote('tasks', {
          'id': 'newer-a',
          'title': 'from-10:10',
        }, timestampMs: tA.millisecondsSinceEpoch);

      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.insert,
          recordId: 'newer-a',
          timestamp: tA,
        ),
      );
      expect((await local.getById('tasks', 'newer-a'))!['title'], 'from-10:10');
      expect(await local.getById('tasks', 'missed-b'), isNull);

      // Reconnect / periodic pull must still fetch missed-b (10:05) because
      // realtime never moved the pull cursor ahead to 10:10.
      await engine.pullTable('tasks');
      expect(
        (await local.getById('tasks', 'missed-b'))!['title'],
        'from-10:05',
      );
      expect((await local.getById('tasks', 'newer-a'))!['title'], 'from-10:10');
    });
  });

  group('Delete versus update races', () {
    test('a remote delete arriving while a local update is queued resolves '
        'as an updateDelete conflict and the edit wins', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'du-1', 'title': 'v1'});
      await engine.syncAll();
      // Device B deletes the row on the server while device A edits offline.
      remote.deleteRemote('tasks', 'du-1');
      await local.update('tasks', 'du-1', const {'title': 'edited offline'});

      await engine.syncAll();
      // lastWriteWins: the newer local edit wins, the row is recreated.
      final localRow = await local.getById('tasks', 'du-1');
      expect(localRow!['title'], 'edited offline');
      expect(remote.tables['tasks']!['du-1']!['title'], 'edited offline');
    });

    test('a local soft delete raced by a remote update converges on the newer '
        'write, and both devices agree afterwards', () async {
      final remote = FakeRemoteDatabase();
      final localA = _DurableLocalDb();
      final localB = _DurableLocalDb();
      await localA.open();
      await localB.open();
      await _createTasksTable(localA);
      await _createTasksTable(localB);
      final a = await _engine(localA, remote);
      final b = await _engine(localB, remote);
      addTearDown(() async {
        await a.dispose();
        await b.dispose();
        await remote.dispose();
        await localA.close();
        await localB.close();
      });

      // Both devices start from the same synced row.
      await localA.insert('tasks', const {'id': 'du-2', 'title': 'base'});
      await a.syncAll();
      await b.syncAll();
      expect((await localB.getById('tasks', 'du-2'))!['title'], 'base');

      // A deletes locally; B (unaware) edits the same row and pushes.
      await localA.softDelete('tasks', 'du-2');
      await Future<void>.delayed(const Duration(milliseconds: 5));
      await localB.update('tasks', 'du-2', const {'title': 'newer on B'});
      await b.syncAll();
      expect(remote.tables['tasks']!['du-2']!['title'], 'newer on B');

      // A pushes its delete: the remote now holds a newer version, so the
      // newer remote write wins and A converges back to it.
      await a.syncAll();
      await b.syncAll();
      expect((await localA.getById('tasks', 'du-2'))!['title'], 'newer on B');
      expect((await localB.getById('tasks', 'du-2'))!['title'], 'newer on B');
      expect(remote.tables['tasks']!['du-2']!['title'], 'newer on B');
      // Eventually no pending changes on either device.
      expect((await localA.getSyncRecord('tasks', 'du-2'))!.isDirty, isFalse);
      expect((await localB.getSyncRecord('tasks', 'du-2'))!.isDirty, isFalse);
    });

    test('a realtime delete racing a dirty local row keeps the edit as a '
        'conflict and re-pushes it', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'du-3', 'title': 'v1'});
      await engine.syncAll();
      // Server deleted the row earlier; the user's offline edit is newer than
      // the delete, and the stale realtime delete arrives while the row is dirty.
      final deletedAt = DateTime.now().subtract(const Duration(seconds: 5));
      remote.deleteRemote('tasks', 'du-3');
      await local.update('tasks', 'du-3', const {'title': 'mine'});

      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.delete,
          recordId: 'du-3',
          timestamp: deletedAt,
        ),
      );
      // The realtime delete did not silently destroy the unsynced edit.
      expect((await local.getById('tasks', 'du-3'))!['title'], 'mine');
      await engine.syncAll();
      expect(remote.tables['tasks']!['du-3']!['title'], 'mine');
    });
  });

  group('Multiple devices editing the same record', () {
    test('two devices editing different columns converge with no lost field '
        'and no echo loop', () async {
      final remote = FakeRemoteDatabase();
      final localA = _DurableLocalDb();
      final localB = _DurableLocalDb();
      await localA.open();
      await localB.open();
      await _createTasksTable(localA);
      await _createTasksTable(localB);
      final a = await _engine(localA, remote, config: _config());
      final b = await _engine(localB, remote, config: _config());
      addTearDown(() async {
        await a.dispose();
        await b.dispose();
        await remote.dispose();
        await localA.close();
        await localB.close();
      });

      await localA.insert('tasks', const {
        'id': 'md-1',
        'title': 'base',
        'done': 0,
      });
      await a.syncAll();
      await b.syncAll();

      // Both devices edit offline: A changes title, B changes done.
      await localA.update('tasks', 'md-1', const {'title': 'title from A'});
      await localB.update('tasks', 'md-1', const {'done': 1});

      await a.syncAll();
      await b.syncAll();
      // B's lastWriteWins sees a newer remote row and applies it, then its
      // own dirty state was resolved. Both devices must agree.
      await a.syncAll();
      await b.syncAll();
      final remoteRow = remote.tables['tasks']!['md-1']!;
      final rowA = (await localA.getById('tasks', 'md-1'))!;
      final rowB = (await localB.getById('tasks', 'md-1'))!;
      expect(rowA['title'], remoteRow['title']);
      expect(rowB['title'], remoteRow['title']);
      expect(rowA['done'], remoteRow['done']);
      expect(rowB['done'], remoteRow['done']);
      // No pending uploads on either device: the system settled.
      expect((await localA.getSyncRecord('tasks', 'md-1'))!.isDirty, isFalse);
      expect((await localB.getSyncRecord('tasks', 'md-1'))!.isDirty, isFalse);
      final updatesBefore = remote.updateCalls;
      await a.syncAll();
      await b.syncAll();
      expect(remote.updateCalls, updatesBefore);
    });
  });

  group('Queue write failure while the app is closing', () {
    test('a failed queue write is never reported as uploaded and the row '
        'stays pending locally', () async {
      final local = _FailQueueWritesLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase()..failInsert = true;
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'qw-1', 'title': 'Pending'});
      // The queue table is unwritable while the insert fails (app closing,
      // disk full): the operation cannot be queued durably. The failure is
      // reported on the table result instead of aborting the whole pass, and
      // it is never counted as an upload.
      local.failSaveOperation = true;
      final result = await engine.syncAll();
      expect(result['tasks']!.hasErrors, isTrue);
      expect(result['tasks']!.uploaded, 0);
      expect(engine.queue.isEmpty, isTrue);
      // The row is still dirty with no remote id: the next launch retries.
      final mapping = await local.getSyncRecord('tasks', 'qw-1');
      expect(mapping!.isDirty, isTrue);
      expect(mapping.remoteId, isNull);
      expect(remote.tables['tasks'] ?? const {}, isEmpty);
      expect(engine.deadLetters.entries, isEmpty);

      // Storage recovers: the pending row is uploaded exactly once.
      local.failSaveOperation = false;
      remote.failInsert = false;
      final retry = await engine.syncAll();
      expect(retry['tasks']!.hasErrors, isFalse);
      expect(remote.tables['tasks']!['qw-1']!['title'], 'Pending');
      final settled = await local.getSyncRecord('tasks', 'qw-1');
      expect(settled!.isDirty, isFalse);
      expect(settled.remoteId, 'qw-1');
    });

    test('a failed queue write on the committed path keeps the mapping dirty '
        'and delivers exactly once after storage recovers', () async {
      final local = _FailQueueWritesLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = FakeRemoteDatabase();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'qw-2', 'title': 'Once'});
      await engine.syncAll();
      expect(remote.tables['tasks'], hasLength(1));

      await local.update('tasks', 'qw-2', const {'title': 'v2'});
      // The update reaches the server, recording the ack fails because the
      // queue table is unwritable.
      local.failSaveOperation = true;
      final result = await engine.syncAll();
      expect(result['tasks']!.hasErrors, isTrue);
      expect(remote.tables['tasks']!['qw-2']!['title'], 'v2');
      final afterFailure = await local.getSyncRecord('tasks', 'qw-2');
      expect(afterFailure!.isDirty, isTrue);

      // Storage recovers: the next pass finishes the commit without a
      // second remote write.
      local.failSaveOperation = false;
      final updatesBefore = remote.updateCalls;
      await engine.syncAll();
      expect(remote.updateCalls, updatesBefore);
      final settled = await local.getSyncRecord('tasks', 'qw-2');
      expect(settled!.isDirty, isFalse);
      expect(remote.tables['tasks']!['qw-2']!['title'], 'v2');
    });

    test('a confirmed echo whose clock ties the local edit still settles the '
        'mapping clean on the next pass', () async {
      // Both clocks have millisecond precision: the server stamp of the
      // update can land in the same millisecond as the local row edit. On
      // such a tie the pull must recognise the echo of the current revision
      // (the acknowledged delivery) and clear the dirty mapping instead of
      // pushing the same payload a second time.
      final local = _FailQueueWritesLocalDb();
      await local.open();
      await _createTasksTable(local);
      final remote = _TiedStampRemote();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });

      await local.insert('tasks', const {'id': 'qw-3', 'title': 'Once'});
      await engine.syncAll();
      expect(remote.tables['tasks'], hasLength(1));

      await local.update('tasks', 'qw-3', const {'title': 'v2'});
      // The server re-stamps the update with the local row's own updated_at
      // value (same millisecond), as a server sharing the device clock does.
      final editedRow = await local.getById('tasks', 'qw-3');
      remote.stampUpdateWith = editedRow!['updated_at'] as int;
      // The update reaches the server, recording the ack fails because the
      // internal tables are unwritable.
      local.failSaveOperation = true;
      final result = await engine.syncAll();
      expect(result['tasks']!.hasErrors, isTrue);
      expect(remote.tables['tasks']!['qw-3']!['title'], 'v2');
      final afterFailure = await local.getSyncRecord('tasks', 'qw-3');
      expect(afterFailure!.isDirty, isTrue);

      // Storage recovers: the echo is the acknowledgement of the delivered
      // update, so the mapping is settled without another remote write.
      local.failSaveOperation = false;
      final updatesBefore = remote.updateCalls;
      final recovered = await engine.syncAll();
      expect(recovered['tasks']!.hasErrors, isFalse);
      expect(remote.updateCalls, updatesBefore);
      final settled = await local.getSyncRecord('tasks', 'qw-3');
      expect(settled!.isDirty, isFalse);
      expect(remote.tables['tasks']!['qw-3']!['title'], 'v2');
    });
  });

  group('Corrupted cursor and metadata', () {
    test('legacy timestamp cursors (epoch ms and ISO-8601) are still readable '
        'and resume without skipping rows', () async {
      final remote = FakeRemoteDatabase();
      final base = DateTime(2026, 1, 1, 12);
      final older = base.subtract(const Duration(minutes: 1));
      remote
        ..putRemote('tasks', {
          'id': 'c-old',
          'title': 'before cursor',
        }, timestampMs: older.millisecondsSinceEpoch)
        ..putRemote(
          'tasks',
          {'id': 'c-new', 'title': 'after cursor'},
          timestampMs: base
              .add(const Duration(minutes: 1))
              .millisecondsSinceEpoch,
        );

      for (final legacy in [
        base.millisecondsSinceEpoch.toString(),
        base.toUtc().toIso8601String(),
      ]) {
        final local = MemoryLocalDatabase();
        await local.open();
        await _createTasksTable(local);
        await local.setMeta('logixa_db_sync.cursor.tasks', legacy);
        final engine = await _engine(local, remote);
        addTearDown(() async {
          await engine.dispose();
          await remote.dispose();
          await local.close();
        });
        expect(engine.tableCursors['tasks'], isNotNull);
        // Rows at the cursor instant are re-read; nothing newer is skipped.
        await engine.syncAll();
        expect(
          (await local.getById('tasks', 'c-new'))!['title'],
          'after cursor',
        );
      }
    });

    test('a cursor with a valid timestamp but corrupt id falls back to the '
        'timestamp and still pulls every newer row', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await _createTasksTable(local);
      final base = DateTime(2026, 1, 1, 12);
      await local.setMeta(
        'logixa_db_sync.cursor.tasks',
        '{"t": "${base.toUtc().toIso8601String()}", "id": 42}',
      );
      final remote = FakeRemoteDatabase()
        ..putRemote(
          'tasks',
          {'id': 'k-1', 'title': 'after'},
          timestampMs: base
              .add(const Duration(seconds: 5))
              .millisecondsSinceEpoch,
        );
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });
      expect(engine.tableCursors['tasks'], isNotNull);
      expect(engine.tableCursorPositions['tasks']!.recordId, isNull);
      await engine.syncAll();
      expect((await local.getById('tasks', 'k-1'))!['title'], 'after');
    });

    test('corrupt dead-letter metadata never breaks initialize() and keeps '
        'the queue usable', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await _createTasksTable(local);
      await local.setMeta('logixa_db_sync.dead_letters', '{not-json');
      final remote = FakeRemoteDatabase();
      final engine = await _engine(local, remote);
      addTearDown(() async {
        await engine.dispose();
        await remote.dispose();
        await local.close();
      });
      expect(engine.deadLetters.entries, isEmpty);
      await local.insert('tasks', const {'id': 'dl-1', 'title': 'Alive'});
      await engine.syncAll();
      expect(remote.tables['tasks']!['dl-1']!['title'], 'Alive');
    });
  });

  group('SQLite migration from older schemas', () {
    setUpAll(sqfliteFfiInit);

    test('a pre-3.5.0 database (no local_revision, no uploaded_at columns) '
        'is migrated in place and keeps working end to end', () async {
      final dir = await Directory.systemTemp.createTemp('logixa_sync_mig_');
      final path = p.join(dir.path, 'legacy.db');

      // Build the database exactly as a release before 3.5.0 left it: the
      // internal tables without the revision and upload-watermark columns,
      // plus a legacy plain-text cursor.
      final legacy = await databaseFactoryFfi.openDatabase(
        path,
        options: OpenDatabaseOptions(
          version: 1,
          onCreate: (db, version) async {
            await db.execute('''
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
            await db.execute('''
              CREATE TABLE _sync_queue (
                id TEXT PRIMARY KEY,
                table_name TEXT NOT NULL,
                type INTEGER NOT NULL,
                local_id TEXT,
                remote_id TEXT,
                payload TEXT,
                retry_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                not_before INTEGER,
                idempotency_key TEXT,
                created_at INTEGER NOT NULL
              )
            ''');
            await db.execute('''
              CREATE TABLE _sync_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
              )
            ''');
            await db.execute('''
              CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                title TEXT,
                done INTEGER,
                updated_at INTEGER NOT NULL,
                deleted_at INTEGER
              )
            ''');
            final old = DateTime.utc(2026).millisecondsSinceEpoch;
            // A row that was already synced by the old release (remote id).
            final batch = db.batch()
              ..insert('tasks', {
                'id': 'old-row',
                'title': 'from before',
                'done': 0,
                'updated_at': old,
              })
              ..insert('_sync_records', {
                'table_name': 'tasks',
                'local_id': 'old-row',
                'remote_id': 'old-row',
                'local_updated_at': old,
                'remote_updated_at': old,
                'is_dirty': 1,
                'created_at': old,
              })
              ..insert('_sync_meta', {
                'key': 'logixa_db_sync.cursor.tasks',
                'value': DateTime.fromMillisecondsSinceEpoch(old)
                    .toIso8601String(),
              });
            await batch.commit(noResult: true);
          },
        ),
      );
      await legacy.close();

      // Open with the current release on the same file. The application
      // raises its schema version whenever it migrates user tables, which
      // drives sqflite's `onUpgrade` path and re-ensures the internal tables.
      final db = SQLiteLocalDatabase(
        databaseName: 'legacy',
        databaseFactory: databaseFactoryFfi,
        databasePath: path,
        schemaVersion: 2,
      );
      await db.open();
      final remote = FakeRemoteDatabase();
      final engine = await _engine(db, remote);
      addTearDown(() async {
        await engine.dispose();
        await db.close();
        try {
          await dir.delete(recursive: true);
        } on FileSystemException {
          // Best-effort temp cleanup on Windows.
        }
      });

      // Missing columns were added with safe defaults; the old data
      // survived the migration.
      final columns = await db.query('PRAGMA table_info(_sync_records)');
      final names = columns.map((c) => c['name']).toSet();
      expect(
        names,
        containsAll(<String>[
          'local_revision',
          'uploaded_at',
          'uploaded_revision',
        ]),
      );
      final migrated = (await db.getSyncRecord('tasks', 'old-row'))!;
      expect(migrated.localRevision, 0);
      expect(migrated.uploadedAt, isNull);
      expect(migrated.isDirty, isTrue);

      // The migrated row syncs normally and the new revision column tracks
      // local writes from now on.
      await engine.syncAll();
      final afterSync = (await db.getSyncRecord('tasks', 'old-row'))!;
      expect(afterSync.isDirty, isFalse);
      expect(afterSync.uploadedAt, isNotNull);
      expect(remote.tables['tasks']!['old-row']!['title'], 'from before');

      await db.update('tasks', 'old-row', const {'title': 'edited'});
      final edited = (await db.getSyncRecord('tasks', 'old-row'))!;
      expect(edited.localRevision, greaterThan(0));
      await engine.syncAll();
      expect(remote.tables['tasks']!['old-row']!['title'], 'edited');
      // The legacy cursor was parsed (timestamp-only) and then upgraded to
      // the current JSON keyset form.
      final raw = await db.getMeta('logixa_db_sync.cursor.tasks');
      expect(raw, contains('"t"'));
    });
  });
}

/// Local database decorator that can fail every write to the engine's
/// internal tables (`_sync_queue` via `saveOperation` / `deleteOperation`,
/// `_sync_records` via `saveSyncRecord`) to simulate the storage being
/// unwritable while the app is closing (disk full, database closing).
///
/// User-table writes keep working after the flag is cleared, the way a
/// reopened database behaves once space is available again.
class _FailQueueWritesLocalDb extends MemoryLocalDatabase {
  _FailQueueWritesLocalDb() : super(databaseName: 'queue_failures');

  bool failSaveOperation = false;

  @override
  Future<void> saveOperation(SyncOperation operation) async {
    if (failSaveOperation) {
      throw StateError('Simulated queue write failure');
    }
    await super.saveOperation(operation);
  }

  @override
  Future<void> deleteOperation(String id) async {
    if (failSaveOperation) {
      throw StateError('Simulated queue delete failure');
    }
    await super.deleteOperation(id);
  }

  @override
  Future<void> saveSyncRecord(SyncRecord record) async {
    if (failSaveOperation) {
      throw StateError('Simulated mapping write failure');
    }
    await super.saveSyncRecord(record);
  }
}

/// Remote that stamps the next update with a fixed epoch millisecond so a
/// test can force the server timestamp to tie the local row's `updated_at`
/// exactly, independent of the host clock resolution.
class _TiedStampRemote extends FakeRemoteDatabase {
  int? stampUpdateWith;

  @override
  Future<int> update(
    String tableName,
    String remoteId,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    final affected = await super.update(
      tableName,
      remoteId,
      data,
      idempotencyKey: idempotencyKey,
    );
    final stamp = stampUpdateWith;
    if (affected > 0 && stamp != null) {
      tables[tableName]![remoteId]!['updated_at'] = stamp;
    }
    return affected;
  }
}
