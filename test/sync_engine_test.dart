import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

Future<(SyncEngine, MemoryLocalDatabase, FakeRemoteDatabase)> _setup({
  SyncConfig? config,
}) async {
  final local = MemoryLocalDatabase();
  await local.open();
  await local.createTable('tasks', const ['title TEXT', 'done INTEGER']);
  await local.createTable('orders', const ['amount INTEGER']);
  final remote = FakeRemoteDatabase();
  final resolvedConfig = config ?? SyncConfig.forTable('tasks');
  final engine = SyncEngine(
    config: resolvedConfig,
    localDb: local,
    remoteDb: remote,
    changeTracker: ChangeTracker(local),
    conflictResolver: DefaultConflictResolver(
      defaultStrategy: resolvedConfig.defaultConflictResolution,
    ),
    queue: SyncQueue(local),
  );
  await engine.initialize();
  return (engine, local, remote);
}

void main() {
  group('SyncEngine bidirectional sync', () {
    test(
      'pushes local inserts and pulls remote inserts without sync loops',
      () async {
        final (engine, local, remote) = await _setup(
          config: SyncConfig.forTables(const ['tasks']),
        );
        addTearDown(engine.dispose);

        await local.insert('tasks', const {
          'id': 'l1',
          'title': 'Local',
          'done': 0,
        });
        remote.putRemote('tasks', {'id': 'r1', 'title': 'Remote', 'done': 1});

        final result = await engine.syncAll();
        expect(result['tasks']!.uploaded, 1);
        expect(result['tasks']!.downloaded, 1);
        expect(remote.tables['tasks']!['l1']!['title'], 'Local');
        expect((await local.getById('tasks', 'r1'))!['title'], 'Remote');

        final inserts = remote.insertCalls;
        final updates = remote.updateCalls;
        final second = await engine.syncAll();
        expect(second['tasks']!.uploaded, 0);
        expect(second['tasks']!.downloaded, 0);
        expect(remote.insertCalls, inserts);
        expect(remote.updateCalls, updates);
      },
    );

    test('uses persisted cursor for incremental pulls', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const ['tasks']),
      );
      addTearDown(engine.dispose);

      final old = DateTime.now().millisecondsSinceEpoch - 60000;
      remote.putRemote('tasks', {
        'id': 'old',
        'title': 'Old',
      }, timestampMs: old);
      await engine.syncAll();
      expect(engine.tableCursors['tasks']!.millisecondsSinceEpoch, old);
      expect((await local.getById('tasks', 'old'))!['title'], 'Old');

      final recent = DateTime.now().millisecondsSinceEpoch + 60000;
      remote.putRemote('tasks', {
        'id': 'new',
        'title': 'New',
      }, timestampMs: recent);
      final second = await engine.syncAll();
      expect(second['tasks']!.downloaded, 1);
      expect(engine.tableCursors['tasks']!.millisecondsSinceEpoch, recent);
      expect((await local.getById('tasks', 'new'))!['title'], 'New');
    });

    test('clientWins uploads local version when both sides changed', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const [
          'tasks',
        ], resolution: ConflictResolution.clientWins),
      );
      addTearDown(engine.dispose);

      final past = DateTime.now().millisecondsSinceEpoch - 60000;
      remote.putRemote('tasks', {
        'id': 'c1',
        'title': 'Base',
      }, timestampMs: past);
      await engine.syncAll();

      await local.update('tasks', 'c1', const {'title': 'Local change'});
      remote.putRemote('tasks', {'id': 'c1', 'title': 'Remote change'});
      final events = <SyncEvent>[];
      engine.eventStream.listen(events.add);

      await engine.syncAll();
      expect(remote.tables['tasks']!['c1']!['title'], 'Local change');
      expect(
        events.where((e) => e.type == SyncEventType.conflictDetected).length,
        1,
      );
      expect(
        events.where((e) => e.type == SyncEventType.conflictResolved).length,
        1,
      );
    });

    test('serverWins discards local change and applies remote row', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const [
          'tasks',
        ], resolution: ConflictResolution.serverWins),
      );
      addTearDown(engine.dispose);

      final past = DateTime.now().millisecondsSinceEpoch - 60000;
      remote.putRemote('tasks', {
        'id': 'c2',
        'title': 'Base',
      }, timestampMs: past);
      await engine.syncAll();

      await local.update('tasks', 'c2', const {'title': 'Local change'});
      remote.putRemote('tasks', {'id': 'c2', 'title': 'Remote change'});
      await engine.syncAll();

      expect((await local.getById('tasks', 'c2'))!['title'], 'Remote change');
      expect(remote.tables['tasks']!['c2']!['title'], 'Remote change');
      final mapping = await local.getSyncRecord('tasks', 'c2');
      expect(mapping!.isDirty, isFalse);
    });

    test('merge honors localPriorityFields and uploads merged row', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(
          const ['tasks'],
          tableConfigs: const {
            'tasks': TableSyncConfig(
              conflictResolution: ConflictResolution.merge,
              localPriorityFields: {'title'},
            ),
          },
        ),
      );
      addTearDown(engine.dispose);

      final past = DateTime.now().millisecondsSinceEpoch - 60000;
      remote.putRemote('tasks', {
        'id': 'm1',
        'title': 'Base',
        'done': 0,
      }, timestampMs: past);
      await engine.syncAll();
      await local.update('tasks', 'm1', const {
        'title': 'Local title',
        'done': 0,
      });
      remote.putRemote('tasks', {
        'id': 'm1',
        'title': 'Remote title',
        'done': 1,
      });

      await engine.syncAll();
      expect((await local.getById('tasks', 'm1'))!['title'], 'Local title');
      expect((await local.getById('tasks', 'm1'))!['done'], 1);
      expect(remote.tables['tasks']!['m1']!['title'], 'Local title');
    });

    test(
      'custom resolvers and upload/download transforms are applied',
      () async {
        final (engine, local, remote) = await _setup(
          config: SyncConfig.forTables(
            const ['tasks'],
            customConflictResolvers: {
              'tasks': (_) => ConflictResolution.serverWins,
            },
            beforeUploadTransforms: {
              'tasks': (row) => {...row, 'title': '[${row['title']}]'},
            },
            afterDownloadTransforms: {
              'tasks': (row) => {...row, 'title': '(${row['title']})'},
            },
          ),
        );
        addTearDown(engine.dispose);

        await local.insert('tasks', const {'id': 't1', 'title': 'Hello'});
        await engine.syncAll();
        expect(remote.tables['tasks']!['t1']!['title'], '[Hello]');

        remote.putRemote('tasks', {'id': 't2', 'title': 'World'});
        await engine.syncAll();
        expect((await local.getById('tasks', 't2'))!['title'], '(World)');
      },
    );

    test('soft delete and remote deletion propagate', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const ['tasks']),
      );
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'd1', 'title': 'Delete me'});
      await engine.syncAll();
      expect(remote.tables['tasks']!.containsKey('d1'), isTrue);

      await local.softDelete('tasks', 'd1');
      final result = await engine.syncAll();
      expect(result['tasks']!.deleted, 1);
      expect(remote.tables['tasks']!.containsKey('d1'), isFalse);
      expect(await local.getById('tasks', 'd1'), isNull);

      remote.putRemote('tasks', {'id': 'd2', 'title': 'Remote'});
      await engine.syncAll();
      final tombstoneTime = DateTime.now().millisecondsSinceEpoch + 1000;
      remote.putRemote('tasks', {
        'id': 'd2',
        'title': 'Remote',
        'deleted_at': tombstoneTime,
      }, timestampMs: tombstoneTime);
      await engine.syncAll();
      expect(await local.getById('tasks', 'd2'), isNull);

      remote.putRemote('tasks', {'id': 'd3', 'title': 'Live'});
      await engine.syncAll();
      remote.deleteRemote('tasks', 'd3');
      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.delete,
          recordId: 'd3',
          timestamp: DateTime.now(),
        ),
      );
      expect(await local.getById('tasks', 'd3'), isNull);
    });

    test(
      'durable queue retries failed uploads and survives engine restart',
      () async {
        final config = SyncConfig.forTables(
          const ['tasks'],
          retryBaseDelay: const Duration(milliseconds: 1),
          retryMaxDelay: const Duration(milliseconds: 10),
        );
        final (engine, local, remote) = await _setup(config: config);
        addTearDown(engine.dispose);

        await local.insert('tasks', const {'id': 'q1', 'title': 'Queued'});
        remote.failInsert = true;
        final failed = await engine.syncAll();
        expect(failed['tasks']!.hasErrors, isTrue);
        expect(engine.queue.length, 1);
        expect(engine.queue.pendingOperations.first.idempotencyKey, 'q1');

        // Simulate process restart with a brand new engine over the same local DB.
        final restarted = SyncEngine(
          config: config,
          localDb: local,
          remoteDb: remote,
          changeTracker: ChangeTracker(local),
          conflictResolver: DefaultConflictResolver(),
          queue: SyncQueue(local),
        );
        await restarted.initialize();
        addTearDown(restarted.dispose);
        expect(restarted.queue.length, 1);

        // After a restart the persisted retry window may not have elapsed yet
        // (wall-clock dependent). Clear it so the retry is eligible now — this
        // is what the scheduler would do once `nextRetryAt` arrives.
        final pending = restarted.queue.pendingOperations.single;
        await restarted.queue.updateOperation(pending.id, pending.copyWith());

        remote.failInsert = false;
        await restarted.processQueue();
        expect(restarted.queue.isEmpty, isTrue);
        expect(remote.tables['tasks']!['q1']!['title'], 'Queued');
        final mapping = await local.getSyncRecord('tasks', 'q1');
        expect(mapping!.isDirty, isFalse);
      },
    );

    test('retry after an unconfirmed insert adopts the remote row without duplicates', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const ['tasks']),
      );
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'inv-1', 'title': 'Invoice'});
      remote.failInsert = true;
      final first = await engine.syncAll();
      expect(first['tasks']!.hasErrors, isTrue);
      expect(remote.tables['tasks'], isNull);

      // Simulate the classic lost-acknowledgement window: the server stored
      // the row under the idempotency key, but the client never saw the
      // response and retried the same operation.
      // The remote row is stamped a moment after the local row so the
      // "edited while in flight" guard does not keep the mapping dirty.
      remote.tables.putIfAbsent(
        'tasks',
        () => <String, Map<String, dynamic>>{},
      )['inv-1'] = <String, dynamic>{
        'id': 'inv-1',
        'title': 'Invoice',
        'updated_at': DateTime.now()
            .add(const Duration(seconds: 1))
            .millisecondsSinceEpoch,
      };
      remote.failInsert = false;
      // Clear the retry window so the queued operation is due right now.
      // `copyWith(notBefore: null)` keeps the old timestamp (null means "keep"
      // in copyWith), so build the due operation explicitly.
      final pending = engine.queue.pendingOperations.single;
      await engine.queue.updateOperation(
        pending.id,
        SyncOperation(
          id: pending.id,
          tableName: pending.tableName,
          type: pending.type,
          data: pending.data,
          localId: pending.localId,
          remoteId: pending.remoteId,
          createdAt: pending.createdAt,
          idempotencyKey: pending.idempotencyKey,
        ),
      );

      await engine.processQueue();

      final rows = remote.tables['tasks']!;
      expect(rows.keys.where((k) => k == 'inv-1'), hasLength(1));
      expect(rows, hasLength(1));
      expect(rows['inv-1']!['title'], 'Invoice');
      final mapping = await local.getSyncRecord('tasks', 'inv-1');
      expect(mapping!.isDirty, isFalse);
      expect(mapping.remoteId, 'inv-1');
      expect(engine.queue.isEmpty, isTrue);
    });

    test('syncTable only synchronizes the requested table', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const ['tasks', 'orders']),
      );
      addTearDown(engine.dispose);

      await local.insert('orders', const {'id': 'o1', 'amount': 5});
      final result = await engine.syncTable('tasks');
      expect(result.tableName, 'tasks');
      expect(remote.tables.containsKey('orders'), isFalse);

      await engine.syncTable('orders');
      expect(remote.tables['orders']!['o1']!['amount'], 5);
    });

    test('pullOnly and pushOnly directions are respected', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(
          const ['tasks', 'orders'],
          tableConfigs: const {
            'tasks': TableSyncConfig(direction: SyncDirection.pushOnly),
            'orders': TableSyncConfig(direction: SyncDirection.pullOnly),
          },
        ),
      );
      addTearDown(engine.dispose);

      remote.putRemote('tasks', {'id': 'r', 'title': 'Should not pull'});
      await local.insert('orders', const {'id': 'l', 'amount': 1});
      remote.putRemote('orders', {'id': 'ro', 'amount': 9});

      await engine.syncAll();
      expect(await local.getById('tasks', 'r'), isNull);
      expect(remote.tables['orders']!['l'], isNull);
      expect((await local.getById('orders', 'ro'))!['amount'], 9);
    });

    test('realtime applyRemoteChange inserts and deletes locally', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const ['tasks']),
      );
      addTearDown(engine.dispose);

      remote.putRemote('tasks', {'id': 'rt1', 'title': 'Live'});
      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.insert,
          recordId: 'rt1',
          timestamp: DateTime.now(),
        ),
      );
      expect((await local.getById('tasks', 'rt1'))!['title'], 'Live');

      remote.deleteRemote('tasks', 'rt1');
      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.delete,
          recordId: 'rt1',
          timestamp: DateTime.now(),
        ),
      );
      expect(await local.getById('tasks', 'rt1'), isNull);
    });

    test('manual resolveConflict applies chosen strategy', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(const ['tasks']),
      );
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'mc1', 'title': 'Local'});
      await engine.syncAll();
      final conflict = Conflict(
        id: 'manual_1',
        tableName: 'tasks',
        localId: 'mc1',
        remoteId: 'mc1',
        type: ConflictType.updateDelete,
        localData: const {'id': 'mc1', 'title': 'Local'},
        remoteData: const {'id': 'mc1'},
        detectedAt: DateTime.now(),
        suggestedResolution: ConflictResolution.clientWins,
      );
      await engine.resolveConflict(conflict, ConflictResolution.serverWins);
      expect(await local.getById('tasks', 'mc1'), isNull);
    });

    test('remote timeout is surfaced as SyncError.code.timeout', () async {
      final (engine, _, remote) = await _setup(
        config: SyncConfig.forTables(const [
          'tasks',
        ], syncTimeout: const Duration(milliseconds: 10)),
      );
      addTearDown(engine.dispose);

      remote.simulatedLatency = const Duration(milliseconds: 80);
      final result = await engine.syncAll();
      expect(result['tasks']!.errors.join(), contains('timeout'));
      expect(engine.status, SyncStatus.error);
    });

    test(
      'update failure is not swallowed and queues transformed retry',
      () async {
        final (engine, local, remote) = await _setup(
          config: SyncConfig.forTables(
            const ['tasks'],
            retryBaseDelay: const Duration(milliseconds: 50),
            retryMaxDelay: const Duration(milliseconds: 100),
            beforeUploadTransforms: {
              'tasks': (row) => {...row, 'title': 'tx:${row['title']}'},
            },
          ),
        );
        addTearDown(engine.dispose);

        await local.insert('tasks', const {'id': 'u1', 'title': 'v1'});
        await engine.syncAll();
        expect(remote.tables['tasks']!['u1']!['title'], 'tx:v1');

        await local.update('tasks', 'u1', const {'title': 'v2'});
        remote.failNextUpdate = true;
        final failed = await engine.syncAll();
        expect(failed['tasks']!.hasErrors, isTrue);
        expect(engine.queue.length, 1);
        expect(remote.tables['tasks']!['u1']!['title'], 'tx:v1');
        expect((await local.getSyncRecord('tasks', 'u1'))!.isDirty, isTrue);

        await Future<void>.delayed(const Duration(milliseconds: 80));
        await engine.processQueue();
        expect(engine.queue.isEmpty, isTrue);
        expect(remote.tables['tasks']!['u1']!['title'], 'tx:v2');
        expect((await local.getSyncRecord('tasks', 'u1'))!.isDirty, isFalse);
      },
    );

    test('queued delete removes local tombstone once retry succeeds', () async {
      final (engine, local, remote) = await _setup(
        config: SyncConfig.forTables(
          const ['tasks'],
          retryBaseDelay: const Duration(milliseconds: 50),
          retryMaxDelay: const Duration(milliseconds: 100),
        ),
      );
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'qd1', 'title': 'Delete'});
      await engine.syncAll();

      await local.softDelete('tasks', 'qd1');
      remote.failNextDelete = true;
      await engine.syncAll();
      expect(engine.queue.length, 1);

      await Future<void>.delayed(const Duration(milliseconds: 80));
      await engine.processQueue();
      expect(engine.queue.isEmpty, isTrue);
      expect(remote.tables['tasks']!.containsKey('qd1'), isFalse);
      expect(await local.getById('tasks', 'qd1', includeDeleted: true), isNull);
      expect(await local.getSyncRecord('tasks', 'qd1'), isNull);
    });

    test(
      'microsecond cursors and bool/int equivalence prevent re-downloads',
      () async {
        final (engine, local, remote) = await _setup(
          config: SyncConfig.forTables(const ['tasks']),
        );
        addTearDown(engine.dispose);

        const isoWithMicros = '2026-12-25T12:00:00.123456Z';
        remote.tables.putIfAbsent('tasks', () => {})['b1'] = {
          'id': 'b1',
          'title': 'Bool task',
          'done': true,
          'updated_at': isoWithMicros,
        };

        final first = await engine.syncAll();
        expect(first['tasks']!.downloaded, 1);
        expect(
          engine.tableCursors['tasks']!.toUtc().toIso8601String(),
          isoWithMicros,
        );

        // Simulate SQLite storing bool as 1 while remote holds true.
        await local.applyRemoteRecord('tasks', {
          'id': 'b1',
          'title': 'Bool task',
          'done': 1,
          'updated_at': DateTime.parse(isoWithMicros).millisecondsSinceEpoch,
        });

        final second = await engine.syncAll();
        expect(second['tasks']!.downloaded, 0);
      },
    );

    test(
      'deleteUpdate conflict detected and manual leaves resolved counter at 0',
      () async {
        final (engine, local, remote) = await _setup(
          config: SyncConfig.forTables(
            const ['tasks'],
            tableConfigs: const {
              'tasks': TableSyncConfig(
                conflictResolution: ConflictResolution.manual,
              ),
            },
          ),
        );
        addTearDown(engine.dispose);

        final past = DateTime.now().millisecondsSinceEpoch - 60000;
        remote.putRemote('tasks', {
          'id': 'du1',
          'title': 'Base',
        }, timestampMs: past);
        await engine.syncAll();

        await local.softDelete('tasks', 'du1');
        remote.putRemote('tasks', {'id': 'du1', 'title': 'Remote edit'});
        final events = <SyncEvent>[];
        engine.eventStream.listen(events.add);

        final result = await engine.syncAll();
        expect(result['tasks']!.conflictsDetected, 1);
        expect(result['tasks']!.conflictsResolved, 0);
        final conflict = events
            .firstWhere((e) => e.type == SyncEventType.conflictDetected)
            .conflict!;
        expect(conflict.type, ConflictType.deleteUpdate);

        await engine.resolveConflict(conflict, ConflictResolution.clientWins);
        expect((await local.getSyncRecord('tasks', 'du1'))!.isDeleted, isTrue);
        await engine.pushTable('tasks');
        expect(remote.tables['tasks']!.containsKey('du1'), isFalse);
      },
    );

    test('concurrent syncAll and pullTable serialize without racing', () async {
      final (engine, _, remote) = await _setup(
        config: SyncConfig.forTables(const ['tasks']),
      );
      addTearDown(engine.dispose);

      remote
        ..simulatedLatency = const Duration(milliseconds: 20)
        ..putRemote('tasks', {'id': 'p1', 'title': 'One'});

      final results = await Future.wait([
        engine.syncAll(),
        engine.pullTable('tasks'),
      ]);
      final syncResult = (results[0] as Map<String, SyncTableResult>)['tasks']!;
      final pullResult = results[1] as SyncTableResult;
      expect(syncResult.downloaded + pullResult.downloaded, 1);
    });
  });
}
