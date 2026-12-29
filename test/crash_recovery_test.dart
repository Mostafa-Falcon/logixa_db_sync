import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite_common_ffi/sqflite_ffi.dart';

import 'helpers/fake_remote.dart';

/// A [RemoteDatabase] double that models a lost acknowledgement: the server
/// applies the request, but the client receives an error instead of the
/// acknowledgement. This is the window in which a crash (or a dropped
/// connection) leaves the server ahead of the local bookkeeping.
class _LostAckRemote extends FakeRemoteDatabase {
  bool dropNextInsertAck = false;
  bool dropNextUpdateAck = false;
  bool dropNextDeleteAck = false;
  bool failUpdate = false;
  bool failDelete = false;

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
    if (dropNextInsertAck) {
      dropNextInsertAck = false;
      throw Exception('connection lost after the server committed');
    }
    return id;
  }

  @override
  Future<int> update(
    String tableName,
    String remoteId,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    if (failUpdate) {
      throw Exception('Remote update failed');
    }
    final affected = await super.update(
      tableName,
      remoteId,
      data,
      idempotencyKey: idempotencyKey,
    );
    if (dropNextUpdateAck) {
      dropNextUpdateAck = false;
      throw Exception('connection lost after the server committed');
    }
    return affected;
  }

  @override
  Future<int> delete(String tableName, String remoteId) async {
    if (failDelete) {
      throw Exception('Remote delete failed');
    }
    final affected = await super.delete(tableName, remoteId);
    if (dropNextDeleteAck) {
      dropNextDeleteAck = false;
      throw Exception('connection lost after the server committed');
    }
    return affected;
  }
}

/// A [LocalDatabase] decorator that can fail the delete of a queued operation
/// to simulate a crash between "mapping saved" and "operation removed".
class _FailDeleteOperationLocalDb
    implements BulkFetchLocalDatabase, TransactionalSyncLocalDatabase {
  _FailDeleteOperationLocalDb(this._inner);

  final LocalDatabase _inner;
  int failDeleteOperationCount = 0;

  @override
  String get databaseName => _inner.databaseName;

  @override
  Future<void> open() => _inner.open();

  @override
  Future<void> close() => _inner.close();

  @override
  bool get isOpen => _inner.isOpen;

  @override
  Future<int> execute(String sql, [List<Object?>? arguments]) =>
      _inner.execute(sql, arguments);

  @override
  Future<List<Map<String, dynamic>>> query(
    String sql, [
    List<Object?>? arguments,
  ]) => _inner.query(sql, arguments);

  @override
  Future<void> createTable(String tableName, List<String> columnDefinitions) =>
      _inner.createTable(tableName, columnDefinitions);

  @override
  Future<void> dropTable(String tableName) => _inner.dropTable(tableName);

  @override
  Future<List<Map<String, dynamic>>> getAll(String tableName) =>
      _inner.getAll(tableName);

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String id, {
    bool includeDeleted = false,
  }) => _inner.getById(tableName, id, includeDeleted: includeDeleted);

  @override
  Future<List<Map<String, dynamic>>> getByIds(
    String tableName,
    List<String> ids, {
    bool includeDeleted = false,
  }) => (_inner as BulkFetchLocalDatabase).getByIds(
    tableName,
    ids,
    includeDeleted: includeDeleted,
  );

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  }) => _inner.insert(tableName, data, preserveTimestamps: preserveTimestamps);

  @override
  Future<List<String>> putAll(
    String tableName,
    List<Map<String, dynamic>> rows,
  ) => _inner.putAll(tableName, rows);

  @override
  Future<int> update(
    String tableName,
    String id,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  }) => _inner.update(
    tableName,
    id,
    data,
    preserveTimestamps: preserveTimestamps,
  );

  @override
  Future<int> softDelete(String tableName, String id) =>
      _inner.softDelete(tableName, id);

  @override
  Future<int> hardDelete(String tableName, String id) =>
      _inner.hardDelete(tableName, id);

  @override
  Future<List<Map<String, dynamic>>> getChangedSince(
    String tableName,
    DateTime since,
  ) => _inner.getChangedSince(tableName, since);

  @override
  Future<List<Map<String, dynamic>>> getDeletedSince(
    String tableName,
    DateTime since,
  ) => _inner.getDeletedSince(tableName, since);

  @override
  Future<SyncRecord?> getSyncRecord(String tableName, String localId) =>
      _inner.getSyncRecord(tableName, localId);

  @override
  Future<SyncRecord?> getSyncRecordByRemoteId(
    String tableName,
    String remoteId,
  ) => _inner.getSyncRecordByRemoteId(tableName, remoteId);

  @override
  Future<void> saveSyncRecord(SyncRecord record) =>
      _inner.saveSyncRecord(record);

  @override
  Future<void> deleteSyncRecord(String tableName, String localId) =>
      _inner.deleteSyncRecord(tableName, localId);

  @override
  Future<List<SyncRecord>> getAllSyncRecords(String tableName) =>
      _inner.getAllSyncRecords(tableName);

  @override
  Future<void> applyRemoteRecord(
    String tableName,
    Map<String, dynamic> row, {
    SyncRecord? mapping,
  }) => _inner.applyRemoteRecord(tableName, row, mapping: mapping);

  @override
  Future<int> clearTable(String tableName) => _inner.clearTable(tableName);

  @override
  Future<String?> getMeta(String key) => _inner.getMeta(key);

  @override
  Future<void> setMeta(String key, String value) => _inner.setMeta(key, value);

  @override
  Future<void> removeMeta(String key) => _inner.removeMeta(key);

  @override
  Future<List<SyncOperation>> loadOperations() => _inner.loadOperations();

  @override
  Future<void> saveOperation(SyncOperation operation) =>
      _inner.saveOperation(operation);

  @override
  Future<void> deleteOperation(String id) async {
    if (failDeleteOperationCount > 0) {
      failDeleteOperationCount--;
      throw StateError('Simulated crash while deleting operation $id');
    }
    await _inner.deleteOperation(id);
  }

  @override
  Future<void> saveSyncRecordAndDeleteOperation(
    SyncRecord mapping,
    String operationId,
  ) => (_inner as TransactionalSyncLocalDatabase)
      .saveSyncRecordAndDeleteOperation(mapping, operationId);
}

/// A [LocalDatabase] decorator that lets a test fail the write that records a
/// successful upload (the clean mapping) to simulate a crash right after the
/// remote call succeeded but before the local commit finished.
class _FailSaveSyncRecordLocalDb
    implements BulkFetchLocalDatabase, TransactionalSyncLocalDatabase {
  _FailSaveSyncRecordLocalDb(this._inner);

  final LocalDatabase _inner;
  int failSaveSyncRecordCount = 0;

  @override
  String get databaseName => _inner.databaseName;

  @override
  Future<void> open() => _inner.open();

  @override
  Future<void> close() => _inner.close();

  @override
  bool get isOpen => _inner.isOpen;

  @override
  Future<int> execute(String sql, [List<Object?>? arguments]) =>
      _inner.execute(sql, arguments);

  @override
  Future<List<Map<String, dynamic>>> query(
    String sql, [
    List<Object?>? arguments,
  ]) => _inner.query(sql, arguments);

  @override
  Future<void> createTable(String tableName, List<String> columnDefinitions) =>
      _inner.createTable(tableName, columnDefinitions);

  @override
  Future<void> dropTable(String tableName) => _inner.dropTable(tableName);

  @override
  Future<List<Map<String, dynamic>>> getAll(String tableName) =>
      _inner.getAll(tableName);

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String id, {
    bool includeDeleted = false,
  }) => _inner.getById(tableName, id, includeDeleted: includeDeleted);

  @override
  Future<List<Map<String, dynamic>>> getByIds(
    String tableName,
    List<String> ids, {
    bool includeDeleted = false,
  }) => (_inner as BulkFetchLocalDatabase).getByIds(
    tableName,
    ids,
    includeDeleted: includeDeleted,
  );

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  }) => _inner.insert(tableName, data, preserveTimestamps: preserveTimestamps);

  @override
  Future<List<String>> putAll(
    String tableName,
    List<Map<String, dynamic>> rows,
  ) => _inner.putAll(tableName, rows);

  @override
  Future<int> update(
    String tableName,
    String id,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  }) => _inner.update(
    tableName,
    id,
    data,
    preserveTimestamps: preserveTimestamps,
  );

  @override
  Future<int> softDelete(String tableName, String id) =>
      _inner.softDelete(tableName, id);

  @override
  Future<int> hardDelete(String tableName, String id) =>
      _inner.hardDelete(tableName, id);

  @override
  Future<List<Map<String, dynamic>>> getChangedSince(
    String tableName,
    DateTime since,
  ) => _inner.getChangedSince(tableName, since);

  @override
  Future<List<Map<String, dynamic>>> getDeletedSince(
    String tableName,
    DateTime since,
  ) => _inner.getDeletedSince(tableName, since);

  @override
  Future<SyncRecord?> getSyncRecord(String tableName, String localId) =>
      _inner.getSyncRecord(tableName, localId);

  @override
  Future<SyncRecord?> getSyncRecordByRemoteId(
    String tableName,
    String remoteId,
  ) => _inner.getSyncRecordByRemoteId(tableName, remoteId);

  @override
  Future<void> saveSyncRecord(SyncRecord record) async {
    if (failSaveSyncRecordCount > 0) {
      failSaveSyncRecordCount--;
      throw StateError('Simulated crash while saving ${record.localId}');
    }
    await _inner.saveSyncRecord(record);
  }

  @override
  Future<void> deleteSyncRecord(String tableName, String localId) =>
      _inner.deleteSyncRecord(tableName, localId);

  @override
  Future<List<SyncRecord>> getAllSyncRecords(String tableName) =>
      _inner.getAllSyncRecords(tableName);

  @override
  Future<void> applyRemoteRecord(
    String tableName,
    Map<String, dynamic> row, {
    SyncRecord? mapping,
  }) => _inner.applyRemoteRecord(tableName, row, mapping: mapping);

  @override
  Future<int> clearTable(String tableName) => _inner.clearTable(tableName);

  @override
  Future<String?> getMeta(String key) => _inner.getMeta(key);

  @override
  Future<void> setMeta(String key, String value) => _inner.setMeta(key, value);

  @override
  Future<void> removeMeta(String key) => _inner.removeMeta(key);

  @override
  Future<List<SyncOperation>> loadOperations() => _inner.loadOperations();

  @override
  Future<void> saveOperation(SyncOperation operation) =>
      _inner.saveOperation(operation);

  @override
  Future<void> deleteOperation(String id) => _inner.deleteOperation(id);

  @override
  Future<void> saveSyncRecordAndDeleteOperation(
    SyncRecord mapping,
    String operationId,
  ) async {
    if (failSaveSyncRecordCount > 0) {
      failSaveSyncRecordCount--;
      throw StateError('Simulated crash while saving ${mapping.localId}');
    }
    await (_inner as TransactionalSyncLocalDatabase)
        .saveSyncRecordAndDeleteOperation(mapping, operationId);
  }
}

/// Returns a copy of [operation] that is eligible for retry right now.
SyncOperation _due(SyncOperation operation) => SyncOperation(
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

/// Clears the retry window of the single queued operation so a test can drive
/// the next attempt deterministically without waiting for the backoff.
Future<void> _makeDue(SyncEngine engine) async {
  final pending = engine.queue.pendingOperations.single;
  await engine.queue.updateOperation(pending.id, _due(pending));
}

SyncConfig _fastConfig() => SyncConfig.forTables(
  const ['tasks'],
  retryBaseDelay: const Duration(milliseconds: 1),
  retryMaxDelay: const Duration(milliseconds: 2),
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

Future<MemoryLocalDatabase> _memoryDb() async {
  final local = MemoryLocalDatabase();
  await local.open();
  await local.createTable('tasks', const ['title TEXT', 'done INTEGER']);
  return local;
}

void main() {
  group('crash recovery: local mapping vs durable queue', () {
    test('an insert whose acknowledgement is lost is adopted on retry and '
        'never duplicated', () async {
      final local = await _memoryDb();
      final remote = _LostAckRemote();
      final engine = _engineFor(local, remote);
      await engine.initialize();

      await local.insert('tasks', const {'id': 'c1', 'title': 'Created'});
      // The server is down for the first pass: the insert fails, is queued,
      // and the in-pass retry fails too, so the operation stays pending.
      remote.failInsert = true;
      final firstPass = await engine.syncAll();
      expect(firstPass['tasks']!.hasErrors, isTrue);
      expect(engine.queue.length, 1);
      expect(remote.tables['tasks'], isNull);
      expect((await local.getSyncRecord('tasks', 'c1'))!.isDirty, isTrue);
      remote.failInsert = false;

      // Retry: the server commits the row but the acknowledgement is lost.
      await _makeDue(engine);
      remote.dropNextInsertAck = true;
      await engine.processQueue();

      // The engine adopts the row the server already stored instead of
      // duplicating it, and the queue is drained.
      expect(engine.queue.isEmpty, isTrue);
      expect(remote.tables['tasks']!.containsKey('c1'), isTrue);
      expect(remote.tables['tasks'], hasLength(1));
      final mapping = await local.getSyncRecord('tasks', 'c1');
      expect(mapping!.isDirty, isFalse);
      expect(mapping.remoteId, 'c1');
      await engine.dispose();

      // Process restart: a new engine on the same store must not re-upload.
      final second = _engineFor(local, remote);
      await second.initialize();
      addTearDown(second.dispose);
      expect(second.queue.isEmpty, isTrue);
      final insertsBefore = remote.insertCalls;
      final pass = await second.syncAll();
      expect(pass['tasks']!.uploaded, 0);
      expect(remote.insertCalls, insertsBefore);
      expect(remote.tables['tasks'], hasLength(1));
    });

    test('an update whose acknowledgement is lost is re-queued and completed '
        'exactly once after a restart', () async {
      final local = await _memoryDb();
      final remote = _LostAckRemote();
      final engine = _engineFor(local, remote);
      await engine.initialize();

      await local.insert('tasks', const {'id': 'u1', 'title': 'v1'});
      await engine.syncAll();
      expect(engine.queue.isEmpty, isTrue);

      await local.update('tasks', 'u1', const {'title': 'v2'});
      // Server down for the whole pass: the upload fails, is queued, and the
      // in-pass retry fails too, so the operation stays pending.
      remote.failUpdate = true;
      final pass = await engine.syncAll();
      expect(pass['tasks']!.hasErrors, isTrue);
      expect(engine.queue.length, 1);
      expect(
        engine.queue.pendingOperations.single.type,
        SyncOperationType.update,
      );
      expect((await local.getSyncRecord('tasks', 'u1'))!.isDirty, isTrue);
      remote.failUpdate = false;

      // The retry reaches the server, but the acknowledgement is lost.
      await _makeDue(engine);
      remote.dropNextUpdateAck = true;
      await engine.processQueue();
      expect(remote.tables['tasks']!['u1']!['title'], 'v2');
      // The server already applied the update, so the operation must not be
      // dropped as "done": it is re-queued for a later, idempotent retry.
      expect(engine.queue.length, 1);
      expect((await local.getSyncRecord('tasks', 'u1'))!.isDirty, isTrue);
      await engine.dispose();

      final restarted = _engineFor(local, remote);
      await restarted.initialize();
      addTearDown(restarted.dispose);
      expect(restarted.queue.length, 1);

      await _makeDue(restarted);
      await restarted.processQueue();

      expect(restarted.queue.isEmpty, isTrue);
      expect((await local.getSyncRecord('tasks', 'u1'))!.isDirty, isFalse);
      expect(remote.tables['tasks']!['u1']!['title'], 'v2');
      expect(remote.tables['tasks'], hasLength(1));
    });

    test('a delete whose acknowledgement is lost is re-queued and finished on '
        'restart without resurrecting the row', () async {
      final local = await _memoryDb();
      final remote = _LostAckRemote();
      final engine = _engineFor(local, remote);
      await engine.initialize();

      await local.insert('tasks', const {'id': 'd1', 'title': 'Bye'});
      await engine.syncAll();
      expect(remote.tables['tasks']!.containsKey('d1'), isTrue);

      await local.softDelete('tasks', 'd1');
      // Server down for the whole pass: the delete fails, is queued, and the
      // in-pass retry fails too, so the operation stays pending.
      remote.failDelete = true;
      final pass = await engine.syncAll();
      expect(pass['tasks']!.hasErrors, isTrue);
      expect(engine.queue.length, 1);
      expect(
        engine.queue.pendingOperations.single.type,
        SyncOperationType.delete,
      );
      expect(remote.tables['tasks']!.containsKey('d1'), isTrue);
      remote.failDelete = false;

      // The retry reaches the server, but the acknowledgement is lost.
      await _makeDue(engine);
      remote.dropNextDeleteAck = true;
      await engine.processQueue();
      expect(remote.tables['tasks']!.containsKey('d1'), isFalse);
      // The row is still local until the delete is acknowledged.
      expect(engine.queue.length, 1);
      await engine.dispose();

      final restarted = _engineFor(local, remote);
      await restarted.initialize();
      addTearDown(restarted.dispose);
      expect(restarted.queue.length, 1);

      await _makeDue(restarted);
      await restarted.processQueue();

      expect(restarted.queue.isEmpty, isTrue);
      expect(await local.getById('tasks', 'd1', includeDeleted: true), isNull);
      expect(await local.getSyncRecord('tasks', 'd1'), isNull);
      expect(remote.tables['tasks']!.containsKey('d1'), isFalse);

      // Nothing is re-inserted by a later pass.
      final insertsBefore = remote.insertCalls;
      await restarted.syncAll();
      expect(remote.insertCalls, insertsBefore);
    });

    test('a failure between the mapping write and the queue delete rolls the '
        'mapping back so the operation is retried, not lost', () async {
      final inner = await _memoryDb();
      final local = _FailDeleteOperationLocalDb(inner);
      final remote = _LostAckRemote();
      final config = _fastConfig();
      final engine = _engineFor(local, remote, config: config);
      await engine.initialize();

      await local.insert('tasks', const {'id': 'f1', 'title': 'v1'});
      await engine.syncAll();
      expect(engine.queue.isEmpty, isTrue);

      // The server is down: the update fails, is queued, and the in-pass
      // retry fails too, so the operation stays pending.
      remote.failUpdate = true;
      await local.update('tasks', 'f1', const {'title': 'v2'});
      await engine.syncAll();
      expect(engine.queue.length, 1);
      expect((await inner.getSyncRecord('tasks', 'f1'))!.isDirty, isTrue);
      remote.failUpdate = false;
      await _makeDue(engine);

      // The retry reaches the server, but deleting the queue entry fails.
      // Without the rollback the mapping would already be clean and the
      // operation would look "done" even though the queue still holds it.
      // The in-pass retry succeeds once the injected failure is consumed.
      local.failDeleteOperationCount = 1;
      await engine.processQueue();

      expect(engine.queue.isEmpty, isTrue);
      expect((await inner.getSyncRecord('tasks', 'f1'))!.isDirty, isFalse);
      expect(remote.tables['tasks']!['f1']!['title'], 'v2');
      await engine.dispose();
    });

    test('a failure to record a delivered upload queues an idempotent retry '
        'instead of re-uploading blindly', () async {
      final inner = await _memoryDb();
      final local = _FailSaveSyncRecordLocalDb(inner);
      final remote = _LostAckRemote();
      final engine = _engineFor(local, remote);
      await engine.initialize();

      await inner.insert('tasks', const {'id': 'g1', 'title': 'v1'});
      // The upload succeeds on the server, then the local commit fails.
      local.failSaveSyncRecordCount = 1;
      final pass = await engine.syncAll();

      expect(pass['tasks']!.hasErrors, isTrue);
      expect(remote.tables['tasks']!['g1']!['title'], 'v1');
      // The delivery was recorded as an error rather than a clean upload, and
      // the acknowledgement was queued for an idempotent retry.
      expect(pass['tasks']!.uploaded, 0);
      expect(engine.queue.isEmpty, isTrue);
      expect(remote.tables['tasks'], hasLength(1));
      final mapping = await inner.getSyncRecord('tasks', 'g1');
      expect(mapping!.isDirty, isFalse);
      expect(mapping.remoteId, 'g1');

      // A further pass does not insert the row again.
      final insertsBefore = remote.insertCalls;
      await engine.syncAll();
      expect(remote.insertCalls, insertsBefore);
      expect(remote.tables['tasks'], hasLength(1));
      await engine.dispose();
    });

    test(
      'initialize() discards queue entries left behind after a completed '
      'commit (clean mapping, or delete whose row and mapping are gone)',
      () async {
        final local = await _memoryDb();
        final remote = _LostAckRemote();
        final config = _fastConfig();

        // Shape 1: the operation was committed, only the queue row survived.
        await local.insert('tasks', const {'id': 'done1', 'title': 'Done'});
        await local.applyRemoteRecord('tasks', {
          'id': 'done1',
          'title': 'Done',
          'updated_at': DateTime.now().millisecondsSinceEpoch,
          'deleted_at': null,
        });
        await local.saveOperation(
          SyncOperation(
            id: 'tasks_done1_insert',
            tableName: 'tasks',
            type: SyncOperationType.insert,
            localId: 'done1',
            createdAt: DateTime.now(),
          ),
        );
        // Shape 2: a delete whose row and mapping were already removed.
        await local.saveOperation(
          SyncOperation(
            id: 'tasks_gone_delete',
            tableName: 'tasks',
            type: SyncOperationType.delete,
            localId: 'gone',
            remoteId: 'gone',
            createdAt: DateTime.now(),
          ),
        );
        // A genuine pending operation must survive the reconciliation.
        await local.insert('tasks', const {'id': 'pending1', 'title': 'Todo'});
        await local.saveOperation(
          SyncOperation(
            id: 'tasks_pending1_insert',
            tableName: 'tasks',
            type: SyncOperationType.insert,
            localId: 'pending1',
            createdAt: DateTime.now(),
          ),
        );

        final engine = _engineFor(local, remote, config: config);
        await engine.initialize();
        addTearDown(engine.dispose);

        expect(engine.queue.pendingOperations.map((op) => op.id), [
          'tasks_pending1_insert',
        ]);
        expect(
          (await local.getSyncRecord('tasks', 'pending1'))!.isDirty,
          isTrue,
        );
      },
    );
  });

  group('SQLiteLocalDatabase atomic mapping + queue commit', () {
    setUpAll(sqfliteFfiInit);

    test(
      'saveSyncRecordAndDeleteOperation commits both writes together',
      () async {
        final db = SQLiteLocalDatabase(
          databaseName: 'atomic_test',
          databaseFactory: databaseFactoryFfi,
          databasePath: ':memory:',
        );
        await db.open();
        addTearDown(db.close);
        await db.createTable('tasks', const ['title TEXT']);

        await db.insert('tasks', const {'id': 's1', 'title': 'Row'});
        final mapping = (await db.getSyncRecord('tasks', 's1'))!;
        await db.saveOperation(
          SyncOperation(
            id: 'tasks_s1_insert',
            tableName: 'tasks',
            type: SyncOperationType.insert,
            localId: 's1',
            createdAt: DateTime.now(),
          ),
        );
        expect(await db.loadOperations(), hasLength(1));

        await db.saveSyncRecordAndDeleteOperation(
          mapping.copyWith(remoteId: 's1', isDirty: false),
          'tasks_s1_insert',
        );

        final after = await db.getSyncRecord('tasks', 's1');
        expect(after!.isDirty, isFalse);
        expect(after.remoteId, 's1');
        expect(await db.loadOperations(), isEmpty);
      },
    );

    test(
      'a failing statement inside the atomic commit rolls the mapping back',
      () async {
        final db = SQLiteLocalDatabase(
          databaseName: 'atomic_rollback_test',
          databaseFactory: databaseFactoryFfi,
          databasePath: ':memory:',
        );
        await db.open();
        addTearDown(db.close);
        await db.createTable('tasks', const ['title TEXT']);

        await db.insert('tasks', const {'id': 's2', 'title': 'Row'});
        final mapping = (await db.getSyncRecord('tasks', 's2'))!;
        await db.saveOperation(
          SyncOperation(
            id: 'tasks_s2_insert',
            tableName: 'tasks',
            type: SyncOperationType.insert,
            localId: 's2',
            createdAt: DateTime.now(),
          ),
        );

        // Drop the queue table underneath the transaction: the mapping upsert
        // runs first, then the delete fails. The whole commit must roll back.
        await db.execute('DROP TABLE _sync_queue');
        await expectLater(
          db.saveSyncRecordAndDeleteOperation(
            mapping.copyWith(remoteId: 's2', isDirty: false),
            'tasks_s2_insert',
          ),
          throwsA(isA<Exception>()),
        );

        final after = await db.getSyncRecord('tasks', 's2');
        expect(after!.isDirty, isTrue);
        expect(after.remoteId, isNull);
      },
    );

    test(
      'end-to-end on SQLite: a lost insert ack is recovered after a restart',
      () async {
        final dir = await Directory.systemTemp.createTemp('logixa_sync_crash_');
        final path = p.join(dir.path, 'sync.db');

        Future<SQLiteLocalDatabase> openDb() async {
          final db = SQLiteLocalDatabase(
            databaseName: 'crash_e2e',
            databaseFactory: databaseFactoryFfi,
            databasePath: path,
          );
          await db.open();
          await db.createTable('tasks', const ['title TEXT', 'done INTEGER']);
          return db;
        }

        final remote = _LostAckRemote();
        final firstDb = await openDb();
        final first = _engineFor(firstDb, remote);
        await first.initialize();
        await firstDb.insert('tasks', const {'id': 'e2e1', 'title': 'Once'});
        // The server is down: the insert fails, is queued, and the in-pass
        // retry fails too, so the operation stays pending in SQLite.
        remote.failInsert = true;
        final failed = await first.syncAll();
        expect(failed['tasks']!.hasErrors, isTrue);
        expect(first.queue.length, 1);
        expect((await firstDb.getSyncRecord('tasks', 'e2e1'))!.isDirty, isTrue);
        remote.failInsert = false;
        await first.dispose();
        await firstDb.close();

        // Restart on the same database file: the queued operation survives.
        final secondDb = await openDb();
        final second = _engineFor(secondDb, remote);
        await second.initialize();
        expect(second.queue.length, 1);

        // The retry reaches the server but the acknowledgement is lost.
        final pending = second.queue.pendingOperations.single;
        await second.queue.updateOperation(pending.id, _due(pending));
        remote.dropNextInsertAck = true;
        await second.processQueue();
        expect(second.queue.isEmpty, isTrue);
        expect(remote.tables['tasks'], hasLength(1));
        final mapping = await secondDb.getSyncRecord('tasks', 'e2e1');
        expect(mapping!.isDirty, isFalse);
        expect(mapping.remoteId, 'e2e1');

        // A later pass does not insert a duplicate.
        final insertsBefore = remote.insertCalls;
        await second.syncAll();
        expect(remote.insertCalls, insertsBefore);
        expect(remote.tables['tasks'], hasLength(1));

        await second.dispose();
        await secondDb.close();
        try {
          await dir.delete(recursive: true);
        } on FileSystemException {
          // The temporary directory is best-effort cleanup on Windows, where a
          // recently closed SQLite file can stay locked for a moment.
        }
      },
    );
  });
}
