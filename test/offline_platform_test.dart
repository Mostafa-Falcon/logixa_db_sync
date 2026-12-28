import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter/services.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/core.dart' as core;
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

void main() {
  group('DocumentCache & Pure Dart core', () {
    test(
      'DocumentCache supports TTL expiration and AES-GCM encryption',
      () async {
        final inner = core.MemoryStorageAdapter();
        final crypto = await core.AesGcmCryptoAdapter.create(
          secretKey: 'cache-secret',
          iterations: 1000,
        );
        final encrypted = core.EncryptedStorageAdapter(inner, crypto);
        final cache = core.DocumentCache(encrypted);

        await cache.putJson('customers', const [
          {'id': 'c1', 'name': 'Mostafa'},
        ], ttl: const Duration(seconds: 30));
        final rawStored = await inner.loadString('logixa_doc_cache.customers');
        expect(rawStored, isNotNull);
        expect(rawStored, isNot(contains('Mostafa')));

        final list = await cache.getList('customers');
        expect(list, hasLength(1));
        expect(list.single['name'], 'Mostafa');

        await cache.putJson('ephemeral', const {
          'k': 1,
        }, ttl: const Duration(microseconds: 1));
        await Future<void>.delayed(const Duration(milliseconds: 5));
        expect(await cache.getMap('ephemeral'), isNull);
        expect(await cache.clearExpired(), 0); // Already evicted on read
      },
    );

    test(
      'Keyset pagination handles ties on updated_at without skipping rows',
      () async {
        final local = core.MemoryLocalDatabase();
        await local.open();
        await local.createTable('tasks', const ['title TEXT']);
        final remote = FakeRemoteDatabase();
        final config = core.SyncConfig.forTables(const ['tasks'], batchSize: 2);
        final engine = core.SyncEngine(
          config: config,
          localDb: local,
          remoteDb: remote,
          changeTracker: core.ChangeTracker(local),
          conflictResolver: core.DefaultConflictResolver(),
          queue: core.SyncQueue(local),
        );
        await engine.initialize();
        addTearDown(engine.dispose);

        // 5 rows sharing only two distinct timestamps, pageSize=2 forces keyset tie-breaking.
        final t1 = DateTime.now().millisecondsSinceEpoch - 5000;
        final t2 = DateTime.now().millisecondsSinceEpoch - 1000;
        remote
          ..putRemote('tasks', {'id': 'r1', 'title': '1'}, timestampMs: t1)
          ..putRemote('tasks', {'id': 'r2', 'title': '2'}, timestampMs: t1)
          ..putRemote('tasks', {'id': 'r3', 'title': '3'}, timestampMs: t1)
          ..putRemote('tasks', {'id': 'r4', 'title': '4'}, timestampMs: t2)
          ..putRemote('tasks', {'id': 'r5', 'title': '5'}, timestampMs: t2);

        final result = await engine.syncAll();
        expect(result['tasks']!.downloaded, 5);
        final all = await local.getAll('tasks');
        expect(all.map((r) => r['id']).toSet(), {'r1', 'r2', 'r3', 'r4', 'r5'});
      },
    );

    test('Batch push uploads in batches and falls back cleanly on batch failure', () async {
      final local = core.MemoryLocalDatabase();
      await local.open();
      await local.createTable('tasks', const ['title TEXT']);
      final remote = FakeRemoteDatabase();
      final config = core.SyncConfig.forTables(
        const ['tasks'],
        batchSize: 2,
        batchPushEnabled: true,
      );
      final engine = core.SyncEngine(
        config: config,
        localDb: local,
        remoteDb: remote,
        changeTracker: core.ChangeTracker(local),
        conflictResolver: core.DefaultConflictResolver(),
        queue: core.SyncQueue(local),
      );
      await engine.initialize();
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'b1', 'title': 'One'});
      await local.insert('tasks', const {'id': 'b2', 'title': 'Two'});
      await local.insert('tasks', const {'id': 'b3', 'title': 'Three'});

      final res = await engine.syncAll();
      expect(res['tasks']!.uploaded, 3);
      expect(remote.batchUpsertCalls, 2);
      expect(remote.insertCalls, 0);

      // Simulate batch failure -> fallback uploads per-row and queues failures.
      await local.insert('tasks', const {'id': 'b4', 'title': 'Four'});
      remote
        ..failNextBatch = true
        ..failNextInsert = true;
      final res2 = await engine.syncAll();
      expect(res2['tasks']!.errors, isNotEmpty);
      expect(engine.queue.length, 1);
    });
  });

  group('CommandQueue & SyncController offline RPC workflow', () {
    test('queues RPC commands offline, preserves FIFO order, and replays on reconnect', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await local.createTable('orders', const ['total INTEGER']);
      final remote = FakeRemoteDatabase();
      final connectivity =
          StreamController<List<ConnectivityResult>>.broadcast();
      // `failureThreshold: 1` حتى يُعتبر أول فحص «لا اتصال» انقطاعًا فوريًا
      // كما يتوقع هذا الاختبار (مع الافتراضي 2 يحتاج العتبة فحصين متتاليين).
      final monitor = NetworkMonitor(
        checkConnectivity: () async => [ConnectivityResult.none],
        connectivityStream: connectivity.stream,
        failureThreshold: 1,
      );

      final controller = SyncController(
        config: SyncConfig.forTables(
          const ['orders'],
          autoSyncOnConnectivity: false,
          realtimeEnabled: false,
        ),
        localDb: local,
        remoteDb: remote,
        networkMonitor: monitor,
      );
      addTearDown(() async {
        await controller.dispose();
        await connectivity.close();
      });

      await controller.initialize();
      expect(controller.isOnline, isFalse);

      await controller.enqueueCommand(
        'create_order_transaction',
        params: const {'customer_id': 'c1', 'total': 250},
        idempotencyKey: 'idem_1',
      );
      await controller.enqueueCommand(
        'record_inventory_movement_tx',
        params: const {'sku': 'soap', 'qty': -2},
        idempotencyKey: 'idem_2',
      );

      final statsOffline = await controller.statistics();
      expect(statsOffline.pendingCommands, 2);
      expect(remote.rpcCalls, isEmpty);

      // Reconnect -> SyncController triggers sync + command queue replay in FIFO order.
      connectivity.add([ConnectivityResult.wifi]);
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(remote.rpcCalls.map((c) => c.$1).toList(), [
        'create_order_transaction',
        'record_inventory_movement_tx',
      ]);
      expect((await controller.statistics()).pendingCommands, 0);
    });

    test('stops FIFO replay on network error and retries later', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await local.createTable('orders', const ['total INTEGER']);
      final remote = FakeRemoteDatabase()
        ..rpcHandlers['step_one'] = (_) async {
          throw Exception('SocketException: network unreachable');
        };
      final monitor = NetworkMonitor(
        checkConnectivity: () async => [ConnectivityResult.wifi],
        connectivityStream: const Stream<List<ConnectivityResult>>.empty(),
      );
      final controller = SyncController(
        config: SyncConfig.forTables(
          const ['orders'],
          autoSyncOnConnectivity: false,
          realtimeEnabled: false,
          retryBaseDelay: Duration.zero,
        ),
        localDb: local,
        remoteDb: remote,
        networkMonitor: monitor,
      );
      addTearDown(controller.dispose);
      await controller.initialize();

      await controller.enqueueCommand('step_one', executeImmediately: false);
      await controller.enqueueCommand('step_two', executeImmediately: false);
      await controller.processCommands();

      // step_two must NOT run before step_one succeeds.
      expect(remote.rpcCalls.map((c) => c.$1).toList(), ['step_one']);
      expect(controller.commandQueue.length, 2);
      expect(controller.commandQueue.pendingCommands.first.retryCount, 1);

      remote.rpcHandlers.remove('step_one');
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await controller.processCommands();
      expect(controller.commandQueue.length, 0);
      expect(remote.rpcCalls.map((c) => c.$1).toList(), [
        'step_one',
        'step_one',
        'step_two',
      ]);
    });
  });

  group('Offline local id resolution', () {
    test(
      'resolveLocalId rewrites dependent params and nested values',
      () async {
        final local = MemoryLocalDatabase();
        await local.open();
        await local.createTable('orders', const ['total INTEGER']);
        final remote = FakeRemoteDatabase();
        final monitor = NetworkMonitor(
          checkConnectivity: () async => [ConnectivityResult.wifi],
          connectivityStream: const Stream<List<ConnectivityResult>>.empty(),
        );
        final controller = SyncController(
          config: SyncConfig.forTables(
            const ['orders'],
            autoSyncOnConnectivity: false,
            realtimeEnabled: false,
            retryBaseDelay: Duration.zero,
          ),
          localDb: local,
          remoteDb: remote,
          networkMonitor: monitor,
        );
        addTearDown(controller.dispose);
        await controller.initialize();

        await controller.enqueueCommand(
          'create_order_transaction',
          params: const {
            'p_order_no': 'LC-1',
            'p_services': [
              {'service_id': 'offline_svc_2', 'price': 50},
            ],
          },
          executeImmediately: false,
        );
        await controller.enqueueCommand(
          'update_status',
          params: const {
            'p_order_id': 'offline_svc_2',
            'p_status': 'completed',
          },
          executeImmediately: false,
        );

        final changed = await controller.resolveLocalId(
          localId: 'offline_svc_2',
          remoteId: 'server-uuid-2',
        );
        expect(changed, isTrue);

        final pending = controller.commandQueue.pendingCommands;
        expect(pending, hasLength(2));
        expect(pending[0].params['p_services'], [
          {'service_id': 'server-uuid-2', 'price': 50},
        ]);
        expect(pending[1].params['p_order_id'], 'server-uuid-2');
      },
    );
    test(
      'placeholder offline id is stripped and remapped after create',
      () async {
        final local = MemoryLocalDatabase();
        await local.open();
        await local.createTable('orders', const ['total INTEGER']);
        final remote = FakeRemoteDatabase();
        final monitor = NetworkMonitor(
          checkConnectivity: () async => [ConnectivityResult.wifi],
          connectivityStream: const Stream<List<ConnectivityResult>>.empty(),
        );
        final controller = SyncController(
          config: SyncConfig.forTables(
            const ['orders'],
            autoSyncOnConnectivity: false,
            realtimeEnabled: false,
            retryBaseDelay: Duration.zero,
          ),
          localDb: local,
          remoteDb: remote,
          networkMonitor: monitor,
        );
        addTearDown(controller.dispose);
        await controller.initialize();

        Map<String, dynamic>? seenCreate;
        remote.rpcHandlers['create_order_transaction'] = (params) async {
          seenCreate = params;
          return 'server-order-9';
        };
        Map<String, dynamic>? seenUpdate;
        remote.rpcHandlers['update_status'] = (params) async {
          seenUpdate = params;
        };

        await controller.enqueueCommand(
          'create_order_transaction',
          params: const {
            'p_order_no': 'LC-2',
            'p_offline_id': 'offline_order_77',
          },
          executeImmediately: false,
        );
        await controller.enqueueCommand(
          'update_status',
          params: const {
            'p_order_id': 'offline_order_77',
            'p_status': 'completed',
          },
          executeImmediately: false,
        );

        await controller.processCommands();

        // المعرّف المؤقت يُزال من حمولة الإنشاء قبل الإرسال.
        expect(seenCreate, isNotNull);
        expect(seenCreate!.containsKey('p_offline_id'), isFalse);
        // الأمر التابع يُنفَّذ بالمعرّف السحابي الحقيقي (بعد انتهاء المهلة).
        await Future<void>.delayed(const Duration(milliseconds: 50));
        await controller.processCommands();
        expect(seenUpdate?['p_order_id'], 'server-order-9');
        expect(controller.commandQueue.length, 0);
      },
    );
  });

  group('NetworkMonitor resilience', () {
    test(
      'stream PlatformException is swallowed and probe-only mode keeps status',
      () async {
        // يحاكي فشل connectivity_plus على ويندوز: بث التوصيل يطلق PlatformException
        // بعد أن تُرجع checkConnectivity نتيجة صحيحة.
        final connectivity =
            StreamController<List<ConnectivityResult>>.broadcast();
        final errors = <Object>[];
        var probeResult = true;
        final monitor = NetworkMonitor(
          reachabilityProbe: () async => probeResult,
          checkConnectivity: () async => [ConnectivityResult.wifi],
          connectivityStream: connectivity.stream,
          probeInterval: const Duration(milliseconds: 20),
          onError: errors.add,
        );
        addTearDown(() async {
          await monitor.dispose();
          await connectivity.close();
        });

        final observed = <NetworkStatus>[];
        final sub = monitor.statusStream.listen(observed.add);
        addTearDown(sub.cancel);

        await monitor.start();
        expect(monitor.currentStatus, NetworkStatus.connected);
        expect(monitor.isProbeOnly, isFalse);

        // الخطأ القادم من القناة الأصلية يجب ألا يتحول لاستثناء غير معالج.
        connectivity.addError(
          PlatformException(
            code: '-2147024809',
            message: 'NetworkManager::StartListen',
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));

        expect(errors, hasLength(1));
        expect(monitor.isProbeOnly, isTrue);
        expect(monitor.lastError, isNotNull);

        // بعد سقوط المصدر الأصلي تعتمد الحالة على probe الدوري.
        probeResult = false;
        await Future<void>.delayed(const Duration(milliseconds: 60));
        expect(monitor.currentStatus, NetworkStatus.disconnected);

        probeResult = true;
        await Future<void>.delayed(const Duration(milliseconds: 60));
        expect(monitor.currentStatus, NetworkStatus.connected);
        expect(observed, contains(NetworkStatus.disconnected));
      },
    );

    test('initial checkConnectivity failure falls back to probe', () async {
      final monitor = NetworkMonitor(
        reachabilityProbe: () async => true,
        checkConnectivity: () async => throw StateError('channel unavailable'),
        connectivityStream: const Stream<List<ConnectivityResult>>.empty(),
        probeInterval: Duration.zero,
      );
      addTearDown(monitor.dispose);

      await monitor.start();
      expect(monitor.isProbeOnly, isTrue);
      expect(monitor.currentStatus, NetworkStatus.connected);
    });
  });
}
