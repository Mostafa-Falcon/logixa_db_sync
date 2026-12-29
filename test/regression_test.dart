import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

Future<(SyncEngine, MemoryLocalDatabase, FakeRemoteDatabase)> _setupEngine({
  SyncConfig? config,
  CommandQueue? commandQueue,
}) async {
  final local = MemoryLocalDatabase();
  await local.open();
  await local.createTable('tasks', const ['title TEXT', 'done INTEGER']);
  final remote = FakeRemoteDatabase();
  final resolvedConfig = config ?? SyncConfig.forTables(const ['tasks']);
  final engine = SyncEngine(
    config: resolvedConfig,
    localDb: local,
    remoteDb: remote,
    changeTracker: ChangeTracker(local),
    conflictResolver: DefaultConflictResolver(
      defaultStrategy: resolvedConfig.defaultConflictResolution,
    ),
    queue: SyncQueue(local),
    commandQueue: commandQueue,
  );
  await engine.initialize();
  return (engine, local, remote);
}

void main() {
  group('soft-delete pull cursor', () {
    test(
      'soft delete is not skipped when deleted_at is newer than updated_at',
      () async {
        final (engine, local, remote) = await _setupEngine();
        addTearDown(engine.dispose);

        // The row was last edited at `baseMs`, then soft-deleted later at
        // `tombstoneMs` without bumping `updated_at` (the Supabase trigger
        // only touches `deleted_at`).
        final baseMs = DateTime.now().millisecondsSinceEpoch - 60000;
        final tombstoneMs = DateTime.now().millisecondsSinceEpoch + 60000;
        remote.putRemote('tasks', {
          'id': 'sd1',
          'title': 'Will be deleted',
        }, timestampMs: baseMs);

        final first = await engine.syncAll();
        expect(first['tasks']!.downloaded, 1);
        expect(
          (await local.getById('tasks', 'sd1'))!['title'],
          'Will be deleted',
        );

        remote.putRemote('tasks', {
          'id': 'sd1',
          'title': 'Will be deleted',
          'deleted_at': tombstoneMs,
        }, timestampMs: baseMs);

        final second = await engine.syncAll();
        expect(second['tasks']!.deleted, 1);
        expect(await local.getById('tasks', 'sd1'), isNull);
        // Cursor must advance to the tombstone time, not stay on updated_at.
        expect(
          engine.tableCursors['tasks']!.millisecondsSinceEpoch,
          tombstoneMs,
        );
      },
    );

    test('cursor advances to deleted_at, not the older updated_at', () async {
      final (engine, _, remote) = await _setupEngine();
      addTearDown(engine.dispose);

      final baseMs = DateTime.now().millisecondsSinceEpoch;
      final tombstoneMs = baseMs + 30000;
      remote.putRemote('tasks', {
        'id': 'sd2',
        'title': 'Tombstone',
        'deleted_at': tombstoneMs,
      }, timestampMs: baseMs);

      await engine.syncAll();
      expect(engine.tableCursors['tasks']!.millisecondsSinceEpoch, tombstoneMs);
    });
  });

  group('realtime delete conflict handling', () {
    test('clean local row is removed on a realtime delete', () async {
      final (engine, local, remote) = await _setupEngine();
      addTearDown(engine.dispose);

      remote.putRemote('tasks', {'id': 'rd1', 'title': 'Live'});
      await engine.syncAll();
      expect(await local.getById('tasks', 'rd1'), isNotNull);

      remote.deleteRemote('tasks', 'rd1');
      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.delete,
          recordId: 'rd1',
          timestamp: DateTime.now(),
        ),
      );
      expect(await local.getById('tasks', 'rd1'), isNull);
    });

    test('dirty local row survives a realtime delete as a conflict', () async {
      final (engine, local, remote) = await _setupEngine(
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

      remote.putRemote('tasks', {'id': 'rd2', 'title': 'Base'});
      await engine.syncAll();

      // Local edit is pending upload when the remote delete arrives.
      await local.update('tasks', 'rd2', const {'title': 'Local edit'});
      remote.deleteRemote('tasks', 'rd2');

      final events = <SyncEvent>[];
      engine.eventStream.listen(events.add);
      await engine.applyRemoteChange(
        RemoteChange(
          tableName: 'tasks',
          type: RemoteChangeType.delete,
          recordId: 'rd2',
          timestamp: DateTime.now(),
        ),
      );

      // The user's unsynced edit must not be silently destroyed.
      expect((await local.getById('tasks', 'rd2'))!['title'], 'Local edit');
      final conflict = events
          .firstWhere((e) => e.type == SyncEventType.conflictDetected)
          .conflict!;
      expect(conflict.type, ConflictType.updateDelete);
      expect(conflict.remoteData, isEmpty);
    });
  });

  group('dead letters', () {
    test('exhausted operation retries are recorded and persisted', () async {
      final config = SyncConfig.forTables(
        const ['tasks'],
        retryBaseDelay: const Duration(milliseconds: 1),
        retryMaxDelay: const Duration(milliseconds: 2),
      );
      final (engine, local, remote) = await _setupEngine(config: config);
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'dl1', 'title': 'Never sent'});
      remote.failInsert = true;

      final first = await engine.syncAll();
      expect(first['tasks']!.hasErrors, isTrue);
      expect(engine.queue.length, 1);

      // Exhaust the remaining retries.
      for (var i = 0; i < 6; i++) {
        await Future<void>.delayed(const Duration(milliseconds: 5));
        await engine.processQueue();
      }

      expect(engine.queue.isEmpty, isTrue);
      expect(engine.deadLetters.entries, hasLength(1));
      final entry = engine.deadLetters.entries.single;
      expect(entry.kind, DeadLetterKind.operation);
      expect(entry.tableName, 'tasks');
      expect(entry.localId, 'dl1');
      expect(entry.retryCount, config.maxRetries);
      expect(entry.error, isNotEmpty);

      // The dead-letter entry survives an engine restart.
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
      expect(restarted.deadLetters.entries, hasLength(1));
      expect(restarted.deadLetters.entries.single.id, entry.id);
    });

    test('exhausted command retries are recorded as dead letters', () async {
      final config = SyncConfig.forTables(
        const ['tasks'],
        retryBaseDelay: const Duration(milliseconds: 1),
        retryMaxDelay: const Duration(milliseconds: 2),
      );
      final storage = MemoryStorageAdapter();
      final commands = CommandQueue(storage);
      await commands.load();
      final (engine, local, remote) = await _setupEngine(
        config: config,
        commandQueue: commands,
      );
      addTearDown(engine.dispose);

      // An RPC handler that always throws so the command exhausts retries.
      remote.rpcHandlers['always_fails'] = (_) async {
        throw Exception('rpc down');
      };
      engine.registerCommandHandler('always_fails', (_) async {
        throw Exception('rpc down');
      });
      await engine.enqueueCommand('always_fails', params: const {'x': 1});

      for (var i = 0; i < 8; i++) {
        await Future<void>.delayed(const Duration(milliseconds: 5));
        await engine.processCommands();
      }

      expect(commands.isEmpty, isTrue);
      final entry = engine.deadLetters.entries.single;
      expect(entry.kind, DeadLetterKind.command);
      expect(entry.commandName, 'always_fails');
      expect(entry.retryCount, config.maxRetries);
      expect(entry.params, const {'x': 1});
      expect(local, isNotNull);
    });

    test('dead letters can be inspected, removed and cleared', () async {
      final store = DeadLetterStore(MemoryLocalDatabase());
      final local = MemoryLocalDatabase();
      await local.open();
      await local.createTable('tasks', const ['title TEXT']);
      final scoped = DeadLetterStore(local);
      await scoped.recordOperation(
        SyncOperation(
          id: 'op1',
          tableName: 'tasks',
          type: SyncOperationType.insert,
          data: const {'id': 'op1', 'title': 'X'},
          createdAt: DateTime.now(),
        ),
        const SyncError('boom'),
      );
      expect(scoped.entries, hasLength(1));
      expect(scoped.entries.single.error, 'boom');
      expect(store.entries, isEmpty);

      await scoped.remove('op1');
      expect(scoped.entries, isEmpty);

      await scoped.recordOperation(
        SyncOperation(
          id: 'op2',
          tableName: 'tasks',
          type: SyncOperationType.insert,
          createdAt: DateTime.now(),
        ),
        const SyncError('again'),
      );
      await scoped.clear();
      expect(scoped.entries, isEmpty);
      expect(await local.getMeta(scoped.storageKey), isNull);
    });
  });

  group('batch upload dirty flag', () {
    test('a local edit during an in-flight batch upload is preserved', () async {
      final (engine, local, remote) = await _setupEngine(
        config: SyncConfig.forTables(
          const ['tasks'],
          batchPushEnabled: true,
          resolution: ConflictResolution.clientWins,
        ),
      );
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'b1', 'title': 'v1'});
      await engine.syncAll();
      expect(remote.tables['tasks']!['b1']!['title'], 'v1');

      await local.update('tasks', 'b1', const {'title': 'v2'});
      // Slow the remote so the edit lands while the batch request is in flight.
      remote.simulatedLatency = const Duration(milliseconds: 40);
      final push = engine.pushTable('tasks');
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await local.update('tasks', 'b1', const {'title': 'v3'});
      await push;
      remote.simulatedLatency = Duration.zero;

      final mapping = await local.getSyncRecord('tasks', 'b1');
      expect(mapping!.isDirty, isTrue);
      expect((await local.getById('tasks', 'b1'))!['title'], 'v3');

      // The next push must upload the newer edit rather than treating the row
      // as clean (which would let the next pull overwrite v3 with v2).
      await engine.syncAll();
      expect(remote.tables['tasks']!['b1']!['title'], 'v3');
    });
  });

  group('sync controller reset and status', () {
    test('clearLocalData waits for an in-flight sync to unwind', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await local.createTable('tasks', const ['title TEXT']);
      final remote = FakeRemoteDatabase();
      final connectivity =
          StreamController<List<ConnectivityResult>>.broadcast();
      final controller = SyncController(
        config: SyncConfig.forTables(
          const ['tasks'],
          autoSyncOnConnectivity: false,
          realtimeEnabled: false,
        ),
        localDb: local,
        remoteDb: remote,
        networkMonitor: NetworkMonitor(
          checkConnectivity: () async => [ConnectivityResult.wifi],
          connectivityStream: connectivity.stream,
          failureThreshold: 1,
        ),
      );
      await controller.initialize();
      addTearDown(() async {
        await controller.dispose();
        await connectivity.close();
      });

      remote
        ..simulatedLatency = const Duration(milliseconds: 40)
        ..putRemote('tasks', {'id': 'r1', 'title': 'Remote'});

      final sync = controller.sync();
      final cleared = controller.clearLocalData();
      await Future.wait([sync, cleared]);

      // Nothing pulled during the aborted sync may survive the reset.
      expect(await local.getAll('tasks'), isEmpty);
      expect(controller.engine.tableCursors, isEmpty);
      expect(controller.lastSyncTime, isNull);
      expect(controller.status, SyncStatus.idle);
    });

    test('lastSyncTime is not advanced when a table fails', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await local.createTable('tasks', const ['title TEXT']);
      final remote = FakeRemoteDatabase();
      final connectivity =
          StreamController<List<ConnectivityResult>>.broadcast();
      final controller = SyncController(
        config: SyncConfig.forTables(
          const ['tasks'],
          autoSyncOnConnectivity: false,
          realtimeEnabled: false,
        ),
        localDb: local,
        remoteDb: remote,
        networkMonitor: NetworkMonitor(
          checkConnectivity: () async => [ConnectivityResult.wifi],
          connectivityStream: connectivity.stream,
          failureThreshold: 1,
        ),
      );
      await controller.initialize();
      addTearDown(() async {
        await controller.dispose();
        await connectivity.close();
      });

      remote.failInsert = true;
      await local.insert('tasks', const {'id': 'f1', 'title': 'Fails'});
      await controller.sync();

      expect(controller.status, SyncStatus.error);
      expect(controller.lastSyncTime, isNull);
    });
  });

  group('crypto salt', () {
    test('a random salt is generated per adapter by default', () async {
      final first = AesGcmCryptoAdapter(
        secretKey: 'same-password',
        iterations: 1000,
      );
      final second = AesGcmCryptoAdapter(
        secretKey: 'same-password',
        iterations: 1000,
      );
      expect(first.salt, isNotEmpty);
      expect(second.salt, isNotEmpty);
      expect(first.salt, isNot(second.salt));
      expect(first.salt, isNot(AesGcmCryptoAdapter.legacySalt));

      // A payload sealed by one adapter cannot be opened by the other.
      final sealed = await first.encrypt('secret');
      expect(await first.decrypt(sealed), 'secret');
      await expectLater(second.decrypt(sealed), throwsA(isA<Object>()));
    });

    test('the same explicit salt reproduces the same key', () async {
      final salt = AesGcmCryptoAdapter.generateSalt();
      final a = AesGcmCryptoAdapter(
        secretKey: 'pw',
        salt: salt,
        iterations: 1000,
      );
      final b = AesGcmCryptoAdapter(
        secretKey: 'pw',
        salt: salt,
        iterations: 1000,
      );
      final sealed = await a.encrypt('shared');
      expect(await b.decrypt(sealed), 'shared');
    });

    test('payloads sealed with the legacy fixed salt still decrypt', () async {
      final legacy = AesGcmCryptoAdapter(
        secretKey: 'pw',
        salt: AesGcmCryptoAdapter.legacySalt,
        iterations: 1000,
      );
      final sealed = await legacy.encrypt('old data');

      final fresh = AesGcmCryptoAdapter(secretKey: 'pw', iterations: 1000);
      expect(
        await fresh.decryptWithLegacySalt(
          sealed,
          secretKey: 'pw',
          iterations: 1000,
        ),
        'old data',
      );
    });
  });
}
