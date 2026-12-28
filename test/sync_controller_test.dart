import 'dart:async';
import 'dart:typed_data';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:fake_async/fake_async.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

Future<
  (
    SyncController,
    MemoryLocalDatabase,
    FakeRemoteDatabase,
    StreamController<List<ConnectivityResult>>,
  )
>
_setupController({SyncConfig? config, bool online = true}) async {
  final local = MemoryLocalDatabase();
  await local.open();
  await local.createTable('tasks', const ['title TEXT', 'done INTEGER']);
  final remote = FakeRemoteDatabase();
  final connectivity = StreamController<List<ConnectivityResult>>.broadcast();
  // `failureThreshold: 1` للحفاظ على سلوك الاختبار المتوقع: أول فحص يعيد
  // `none` يُحوِّل الحالة إلى offline فورًا (الافتراضي 2 يتطلب فحصين).
  final monitor = NetworkMonitor(
    checkConnectivity: () async =>
        online ? [ConnectivityResult.wifi] : [ConnectivityResult.none],
    connectivityStream: connectivity.stream,
    failureThreshold: 1,
  );
  final controller = SyncController(
    config:
        config ??
        SyncConfig.forTables(
          const ['tasks'],
          autoSyncOnConnectivity: false,
          realtimeEnabled: false,
        ),
    localDb: local,
    remoteDb: remote,
    networkMonitor: monitor,
  );
  await controller.initialize();
  return (controller, local, remote, connectivity);
}

void main() {
  group('SyncController', () {
    test('initializes, synchronizes and reports statistics', () async {
      final (controller, local, _, connectivity) = await _setupController();
      addTearDown(() async {
        await controller.dispose();
        await connectivity.close();
      });

      await local.insert('tasks', const {'id': 'a', 'title': 'A'});
      await controller.sync();

      expect(controller.status, SyncStatus.success);
      expect(controller.lastSyncTime, isNotNull);
      final stats = await controller.statistics();
      expect(stats.status, SyncStatus.success);
      expect(stats.isOnline, isTrue);
      expect(stats.pendingByTable['tasks'], 0);
      expect(stats.queueLength, 0);
    });

    test('realtime change triggers conflict-aware catch-up pull', () async {
      final (controller, local, remote, connectivity) = await _setupController(
        config: SyncConfig.forTables(
          const ['tasks'],
          autoSyncOnConnectivity: false,
          realtimeThrottle: Duration.zero,
        ),
      );
      addTearDown(() async {
        await controller.dispose();
        await connectivity.close();
      });

      expect(controller.isRealtimeActive, isTrue);
      final events = <SyncEvent>[];
      controller.eventStream.listen(events.add);

      remote.putRemote('tasks', {
        'id': 'live',
        'title': 'From realtime',
      }, emit: true);
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect((await local.getById('tasks', 'live'))!['title'], 'From realtime');
      expect(
        events.any((e) => e.type == SyncEventType.remoteChangeReceived),
        isTrue,
      );
    });

    test(
      'connectivity loss pauses realtime and marks controller offline',
      () async {
        final (controller, _, _, connectivity) = await _setupController(
          config: SyncConfig.forTables(const [
            'tasks',
          ], autoSyncOnConnectivity: false),
        );
        addTearDown(() async {
          await controller.dispose();
          await connectivity.close();
        });

        expect(controller.isRealtimeActive, isTrue);
        connectivity.add([ConnectivityResult.none]);
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(controller.isOnline, isFalse);
        expect(controller.status, SyncStatus.offline);
        expect(controller.isRealtimeActive, isFalse);
      },
    );

    test(
      'resolveConflict applies resolution and clears pending conflict',
      () async {
        final (
          controller,
          local,
          remote,
          connectivity,
        ) = await _setupController(
          config: SyncConfig.forTables(
            const ['tasks'],
            autoSyncOnConnectivity: false,
            realtimeEnabled: false,
            tableConfigs: const {
              'tasks': TableSyncConfig(
                conflictResolution: ConflictResolution.manual,
              ),
            },
          ),
        );
        addTearDown(() async {
          await controller.dispose();
          await connectivity.close();
        });

        final past = DateTime.now().millisecondsSinceEpoch - 60000;
        remote.putRemote('tasks', {
          'id': 'x',
          'title': 'Base',
        }, timestampMs: past);
        await controller.sync();
        await local.update('tasks', 'x', const {'title': 'Local edited'});
        remote.putRemote('tasks', {'id': 'x', 'title': 'Remote edited'});
        await controller.sync();

        expect(controller.pendingConflicts, isNotEmpty);
        final conflict = controller.pendingConflicts.first;
        final resolved = <SyncEvent>[];
        controller.eventStream.listen(resolved.add);

        await controller.resolveConflict(
          conflict,
          ConflictResolution.serverWins,
        );
        await Future<void>.delayed(Duration.zero);
        expect(controller.pendingConflicts, isEmpty);
        expect(
          resolved.any((e) => e.type == SyncEventType.conflictResolved),
          isTrue,
        );
      },
    );

    test('periodic auto-sync remains active after successful passes', () async {
      fakeAsync((async) {
        final local = MemoryLocalDatabase();
        final remote = FakeRemoteDatabase();
        final connectivity =
            StreamController<List<ConnectivityResult>>.broadcast();
        final monitor = NetworkMonitor(
          checkConnectivity: () async => [ConnectivityResult.wifi],
          connectivityStream: connectivity.stream,
        );
        final controller = SyncController(
          config: SyncConfig.forTables(
            const ['tasks'],
            autoSyncInterval: const Duration(milliseconds: 20),
            realtimeEnabled: false,
          ),
          localDb: local,
          remoteDb: remote,
          networkMonitor: monitor,
        );
        var completions = 0;
        controller.eventStream.listen((event) {
          if (event.type == SyncEventType.syncCompleted) completions++;
        });

        controller.initialize();
        async
          ..flushMicrotasks()
          ..elapse(const Duration(milliseconds: 25))
          ..flushMicrotasks();
        final afterFirst = completions;
        expect(afterFirst, greaterThanOrEqualTo(1));

        async
          ..elapse(const Duration(milliseconds: 60))
          ..flushMicrotasks();
        expect(completions, greaterThan(afterFirst));

        controller.dispose();
        async.flushMicrotasks();
        connectivity.close();
      });
    });

    test('manual conflict resolution and background guard', () async {
      final (controller, _, _, connectivity) = await _setupController();
      addTearDown(() async {
        await controller.dispose();
        await connectivity.close();
      });

      expect(controller.runBackgroundSync, throwsA(isA<StateError>()));
    });

    test(
      'persists tableCursors into StorageAdapter and clears via resetCursors',
      () async {
        final local = MemoryLocalDatabase();
        await local.open();
        await local.createTable('tasks', const ['title TEXT']);
        final remote = FakeRemoteDatabase();
        final storage = MemoryStorageAdapter();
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
          ),
          storageAdapter: storage,
        );
        addTearDown(() async {
          await controller.dispose();
          await connectivity.close();
        });

        final ts = DateTime.now().millisecondsSinceEpoch - 5000;
        remote.putRemote('tasks', {'id': 'c1', 'title': 'R'}, timestampMs: ts);
        await controller.initialize();
        await controller.sync();

        final syncStorage = SyncStorageAdapter(storage);
        final saved = await syncStorage.loadTableCursors();
        expect(saved['tasks']?.millisecondsSinceEpoch, ts);

        await controller.resetCursors();
        expect(await syncStorage.loadTableCursors(), isEmpty);
      },
    );

    test(
      'dispose while sync is in flight finishes cleanly without throwing',
      () async {
        final local = MemoryLocalDatabase();
        await local.open();
        await local.createTable('tasks', const ['title TEXT']);
        final remote = FakeRemoteDatabase()
          ..simulatedLatency = const Duration(milliseconds: 40)
          ..putRemote('tasks', {'id': '1', 'title': 'Slow'});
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
          ),
        );
        await controller.initialize();

        final inFlight = controller.sync();
        await controller.dispose();
        await inFlight;
        await connectivity.close();
      },
    );
  });

  group('Storage, crypto and SQL safety', () {
    test(
      'AesGcmCryptoAdapter encrypts with fresh IV and round-trips',
      () async {
        final crypto = await AesGcmCryptoAdapter.create(
          secretKey: 'strong-secret-key',
          iterations: 1000,
        );
        final first = await crypto.encrypt('confidential');
        final second = await crypto.encrypt('confidential');
        expect(first, isNot('confidential'));
        expect(first, isNot(second));
        expect(await crypto.decrypt(first), 'confidential');
        expect(await crypto.decrypt(second), 'confidential');

        final key = await crypto.deriveKey('password', 'salt');
        expect(key, isNotEmpty);

        final raw = AesGcmCryptoAdapter.fromRawKey(
          Uint8List.fromList(List<int>.generate(32, (i) => i)),
        );
        final encrypted = await raw.encrypt('raw-key-secret');
        expect(await raw.decrypt(encrypted), 'raw-key-secret');
      },
    );

    test(
      'EncryptedStorageAdapter hides plaintext from inner storage',
      () async {
        final inner = MemoryStorageAdapter();
        final storage = EncryptedStorageAdapter(
          inner,
          AesGcmCryptoAdapter(secretKey: 'metadata-secret'),
        );
        await storage.saveJson('state', {'cursor': 123});
        expect(await storage.loadJson('state'), {'cursor': 123});
        expect(await inner.loadString('state'), isNot(contains('cursor')));
        expect(await storage.containsKey('state'), isTrue);
        await storage.remove('state');
        expect(await storage.containsKey('state'), isFalse);
      },
    );

    test('SyncStorageAdapter persists status, time and cursors', () async {
      final storage = SyncStorageAdapter(MemoryStorageAdapter());
      final now = DateTime.now();
      await storage.saveLastSyncTime(now);
      await storage.saveSyncStatus(SyncStatus.conflict);
      await storage.saveTableCursors({'tasks': now});
      expect(await storage.loadLastSyncTime(), now);
      expect(await storage.loadSyncStatus(), SyncStatus.conflict);
      expect((await storage.loadTableCursors())['tasks'], now);
      await storage.clear();
      expect(await storage.loadLastSyncTime(), isNull);
    });

    test('SqlIdentifier rejects injection attempts', () {
      expect(SqlIdentifier.validate('tasks'), 'tasks');
      expect(
        () => SqlIdentifier.validate('tasks; DROP TABLE users'),
        throwsA(isA<ArgumentError>()),
      );
      expect(
        () => SqlIdentifier.validateColumnDefinitions(const ['title TEXT; --']),
        throwsA(isA<ArgumentError>()),
      );
    });

    test(
      'MemoryLocalDatabase tracks dirty rows and preserves remote timestamps',
      () async {
        final db = MemoryLocalDatabase();
        await db.open();
        await db.createTable('tasks', const ['title TEXT']);
        await db.insert('tasks', const {'id': '1', 'title': 'One'});
        expect((await db.getSyncRecord('tasks', '1'))!.isDirty, isTrue);

        final appliedAt = DateTime.now().millisecondsSinceEpoch - 10000;
        await db.applyRemoteRecord('tasks', {
          'id': '1',
          'title': 'From server',
          'updated_at': appliedAt,
        });
        final row = await db.getById('tasks', '1');
        expect(row!['updated_at'], appliedAt);
        expect(row['title'], 'From server');
        expect((await db.getSyncRecord('tasks', '1'))!.isDirty, isFalse);
        await db.close();
      },
    );
  });
}
