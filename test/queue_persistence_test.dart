import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

/// Decorates a [LocalDatabase] so a test can fail the next queue writes.
/// Used to prove [SyncQueue] is persistence-first: a failed disk write must
/// leave the in-memory view untouched so the session matches the next launch.
class _FailingQueueLocalDb implements LocalDatabase {
  _FailingQueueLocalDb(this._inner);

  final LocalDatabase _inner;
  int failSaveOperationCount = 0;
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
  Future<void> saveOperation(SyncOperation operation) async {
    if (failSaveOperationCount > 0) {
      failSaveOperationCount--;
      throw StateError('Simulated disk failure while saving an operation');
    }
    await _inner.saveOperation(operation);
  }

  @override
  Future<void> deleteOperation(String id) async {
    if (failDeleteOperationCount > 0) {
      failDeleteOperationCount--;
      throw StateError('Simulated disk failure while deleting an operation');
    }
    await _inner.deleteOperation(id);
  }
}

SyncOperation _operation(String id, {DateTime? notBefore}) => SyncOperation(
  id: id,
  tableName: 'tasks',
  type: SyncOperationType.insert,
  data: const {'id': 'r1', 'title': 'Row'},
  localId: 'r1',
  createdAt: DateTime(2026, 1, 1, 12),
  notBefore: notBefore,
  idempotencyKey: id,
);

void main() {
  group('SyncConfig batch validation', () {
    test('rejects a zero or negative global batchSize', () {
      expect(
        () => SyncConfig(tables: const {'tasks'}, batchSize: 0),
        throwsArgumentError,
      );
      expect(
        () => SyncConfig(tables: const {'tasks'}, batchSize: -5),
        throwsArgumentError,
      );
    });

    test('rejects a zero or negative per-table batchSize override', () {
      expect(
        () => SyncConfig(
          tables: const {'tasks'},
          tableConfigs: const {'tasks': TableSyncConfig(batchSize: 0)},
        ),
        throwsArgumentError,
      );
      expect(
        () => SyncConfig(
          tables: const {'tasks'},
          tableConfigs: const {'tasks': TableSyncConfig(batchSize: -1)},
        ),
        throwsArgumentError,
      );
    });

    test('accepts positive values and null override', () {
      expect(SyncConfig(tables: const {'tasks'}, batchSize: 1).batchSize, 1);
      expect(const TableSyncConfig().batchSize, isNull);
      expect(const TableSyncConfig(batchSize: 25).batchSize, 25);
      expect(SyncConfig(tables: const {'tasks'}).batchSizeFor('tasks'), 100);
    });

    test('rejects negative maxRetries and non-positive syncTimeout', () {
      expect(
        () => SyncConfig(tables: const {'tasks'}, maxRetries: -1),
        throwsArgumentError,
      );
      expect(
        () => SyncConfig(tables: const {'tasks'}, syncTimeout: Duration.zero),
        throwsArgumentError,
      );
    });

    test('rejects invalid retry delays, auto-sync interval and throttle', () {
      expect(
        () => SyncConfig(
          tables: const {'tasks'},
          retryBaseDelay: const Duration(seconds: -1),
        ),
        throwsArgumentError,
      );
      expect(
        () => SyncConfig(
          tables: const {'tasks'},
          retryMaxDelay: const Duration(seconds: -1),
        ),
        throwsArgumentError,
      );
      expect(
        () => SyncConfig(
          tables: const {'tasks'},
          retryBaseDelay: const Duration(seconds: 30),
          retryMaxDelay: const Duration(seconds: 1),
        ),
        throwsArgumentError,
      );
      expect(
        () => SyncConfig(
          tables: const {'tasks'},
          autoSyncInterval: Duration.zero,
        ),
        throwsArgumentError,
      );
      expect(
        () => SyncConfig(
          tables: const {'tasks'},
          realtimeThrottle: const Duration(milliseconds: -1),
        ),
        throwsArgumentError,
      );
    });

    test('accepts zero retry delays and equal caps', () {
      final zeroBase = SyncConfig(
        tables: const {'tasks'},
        retryBaseDelay: Duration.zero,
      );
      expect(zeroBase.retryBaseDelay, Duration.zero);
      final equal = SyncConfig(
        tables: const {'tasks'},
        retryBaseDelay: const Duration(seconds: 5),
        retryMaxDelay: const Duration(seconds: 5),
      );
      expect(equal.retryMaxDelay, equal.retryBaseDelay);
    });
  });

  group('SyncOperation clearNotBefore', () {
    test('copyWith keeps notBefore unless clearNotBefore is true', () {
      final notBefore = DateTime(2026, 1, 1, 12);
      final op = _operation('op-1', notBefore: notBefore);
      expect(op.copyWith().notBefore, notBefore);
      expect(op.copyWith(clearNotBefore: true).notBefore, isNull);
    });
  });

  group('SyncQueue persistence-first', () {
    test('a failed enqueue leaves memory and disk in agreement', () async {
      final inner = MemoryLocalDatabase();
      await inner.open();
      final db = _FailingQueueLocalDb(inner);
      final queue = SyncQueue(db);

      db.failSaveOperationCount = 1;
      await expectLater(queue.enqueue(_operation('op-1')), throwsStateError);
      expect(queue.isEmpty, isTrue);
      expect(await inner.loadOperations(), isEmpty);

      // The next attempt succeeds and both sides converge.
      await queue.enqueue(_operation('op-1'));
      expect(queue.length, 1);
      expect(await inner.loadOperations(), hasLength(1));
    });

    test(
      'a failed updateOperation leaves the previous value in memory',
      () async {
        final inner = MemoryLocalDatabase();
        await inner.open();
        final db = _FailingQueueLocalDb(inner);
        final queue = SyncQueue(db);
        final original = _operation('op-1');
        await queue.enqueue(original);

        db.failSaveOperationCount = 1;
        await expectLater(
          queue.updateOperation('op-1', original.copyWith(retryCount: 2)),
          throwsStateError,
        );
        expect(queue.pendingOperations.single.retryCount, 0);
        expect((await inner.loadOperations()).single.retryCount, 0);

        await queue.updateOperation('op-1', original.copyWith(retryCount: 2));
        expect(queue.pendingOperations.single.retryCount, 2);
        expect((await inner.loadOperations()).single.retryCount, 2);
      },
    );

    test('a failed removeOperation keeps the entry in memory', () async {
      final inner = MemoryLocalDatabase();
      await inner.open();
      final db = _FailingQueueLocalDb(inner);
      final queue = SyncQueue(db);
      await queue.enqueue(_operation('op-1'));

      db.failDeleteOperationCount = 1;
      await expectLater(queue.removeOperation('op-1'), throwsStateError);
      expect(queue.length, 1);
      expect(await inner.loadOperations(), hasLength(1));

      await queue.removeOperation('op-1');
      expect(queue.isEmpty, isTrue);
      expect(await inner.loadOperations(), isEmpty);
    });

    test('clear keeps entries whose disk delete failed', () async {
      final inner = MemoryLocalDatabase();
      await inner.open();
      final db = _FailingQueueLocalDb(inner);
      final queue = SyncQueue(db);
      await queue.enqueue(_operation('op-1'));
      await queue.enqueue(_operation('op-2'));

      db.failDeleteOperationCount = 1;
      await expectLater(queue.clear(), throwsStateError);
      // op-1 failed to delete so it stays in memory; op-2 is untouched.
      expect(queue.length, 2);
      expect(await inner.loadOperations(), hasLength(2));

      await queue.clear();
      expect(queue.isEmpty, isTrue);
      expect(await inner.loadOperations(), isEmpty);
    });
  });

  group('SyncEngine batch push with valid batch sizes', () {
    test(
      'batch push uploads all rows in chunks of the configured size',
      () async {
        final local = MemoryLocalDatabase();
        await local.open();
        await local.createTable('tasks', const ['title TEXT']);
        final remote = FakeRemoteDatabase();
        final config = SyncConfig.forTables(
          const ['tasks'],
          batchSize: 2,
          batchPushEnabled: true,
        );
        final engine = SyncEngine(
          config: config,
          localDb: local,
          remoteDb: remote,
          changeTracker: ChangeTracker(local),
          conflictResolver: DefaultConflictResolver(),
          queue: SyncQueue(local),
        );
        await engine.initialize();
        addTearDown(engine.dispose);

        for (var i = 0; i < 5; i++) {
          await local.insert('tasks', {'id': 't$i', 'title': 'Row $i'});
        }
        final result = await engine.syncAll();
        expect(result['tasks']!.uploaded, 5);
        expect(remote.tables['tasks'], hasLength(5));
        expect(remote.batchUpsertCalls, 3);
      },
    );
  });
}
