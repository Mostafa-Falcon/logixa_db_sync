import 'dart:convert';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

/// [StorageAdapter] double that can delay writes and fail the next save,
/// letting tests interleave concurrent callers deterministically.
class _FlakyStorage extends MemoryStorageAdapter {
  int failNextSaves = 0;
  int saves = 0;
  Duration writeDelay = Duration.zero;

  @override
  Future<void> saveString(String key, String value) async {
    if (failNextSaves > 0) {
      failNextSaves--;
      throw StateError('Simulated storage write failure');
    }
    if (writeDelay > Duration.zero) {
      await Future<void>.delayed(writeDelay);
    }
    saves++;
    await super.saveString(key, value);
  }
}

/// [LocalDatabase] wrapper that fails the next metadata write on demand.
class _FlakyMetaLocalDb extends MemoryLocalDatabase {
  int failNextSetMeta = 0;

  @override
  Future<void> setMeta(String key, String value) async {
    if (failNextSetMeta > 0) {
      failNextSetMeta--;
      throw StateError('Simulated metadata write failure');
    }
    await super.setMeta(key, value);
  }
}

SyncCommand _command(String id, {int createdAt = 0}) => SyncCommand(
  id: id,
  commandName: 'rpc_name',
  params: <String, dynamic>{'id': id},
  createdAt: DateTime(2000).add(Duration(milliseconds: createdAt)),
);

SyncOperation _operation(String id) => SyncOperation(
  id: id,
  tableName: 'tasks',
  type: SyncOperationType.insert,
  data: const <String, dynamic>{'id': 'r1'},
  localId: 'r1',
  createdAt: DateTime(2026),
  idempotencyKey: id,
);

void main() {
  group('CommandQueue durability', () {
    test('a failed enqueue leaves memory and disk in agreement', () async {
      final storage = _FlakyStorage();
      final queue = CommandQueue(storage);

      storage.failNextSaves = 1;
      await expectLater(
        queue.enqueue(_command('c1')),
        throwsA(isA<StateError>()),
      );
      expect(queue.isEmpty, isTrue);
      expect(await storage.loadString(queue.storageKey), isNull);

      await queue.enqueue(_command('c1'));
      expect(queue.length, 1);
      expect(await storage.loadString(queue.storageKey), isNotNull);
    });

    test('a failed remove keeps the command in memory and on disk', () async {
      final storage = _FlakyStorage();
      final queue = CommandQueue(storage);
      await queue.enqueue(_command('c1'));

      storage.failNextSaves = 1;
      await expectLater(queue.remove('c1'), throwsA(isA<StateError>()));
      expect(queue.length, 1);
      expect(await storage.loadString(queue.storageKey), contains('c1'));

      await queue.remove('c1');
      expect(queue.isEmpty, isTrue);
      expect(await storage.loadString(queue.storageKey), '[]');
    });

    test('a corrupt stored list loads as an empty queue instead of '
        'crashing startup', () async {
      final storage = _FlakyStorage();
      await storage.saveString(
        'logixa_db_sync.command_queue',
        '{not valid json',
      );
      final queue = CommandQueue(storage);

      await queue.load();
      expect(queue.isEmpty, isTrue);
    });

    test(
      'malformed entries are skipped and the cleaned list is re-saved',
      () async {
        final storage = _FlakyStorage();
        final valid = _command('c1', createdAt: 5).toJson();
        final missingName = <String, dynamic>{'id': 'bad-1', 'createdAt': 1};
        final missingId = <String, dynamic>{
          'commandName': 'rpc_name',
          'createdAt': 2,
        };
        await storage.saveString(
          'logixa_db_sync.command_queue',
          jsonEncode([valid, missingName, 'garbage', missingId]),
        );
        final queue = CommandQueue(storage);

        await queue.load();
        expect(queue.pendingCommands.map((c) => c.id), ['c1']);
        final cleaned =
            jsonDecode((await storage.loadString(queue.storageKey))!) as List;
        expect(cleaned, hasLength(1));
        expect((cleaned.single as Map)['id'], 'c1');
      },
    );

    test(
      'concurrent enqueues never lose an entry from memory or disk',
      () async {
        final storage = _FlakyStorage()
          ..writeDelay = const Duration(milliseconds: 2);
        final queue = CommandQueue(storage);

        await Future.wait([
          for (var i = 0; i < 10; i++)
            queue.enqueue(_command('c$i', createdAt: i)),
        ]);

        expect(queue.length, 10);
        final persisted =
            jsonDecode((await storage.loadString(queue.storageKey))!) as List;
        expect(persisted, hasLength(10));

        // A fresh queue reading the same storage sees the full set in order.
        final restored = CommandQueue(storage);
        await restored.load();
        expect(restored.pendingCommands.map((c) => c.id).toList(), [
          for (var i = 0; i < 10; i++) 'c$i',
        ]);
      },
    );
  });

  group('DeadLetterStore durability', () {
    test(
      'a failed record leaves memory untouched and can be retried',
      () async {
        final db = _FlakyMetaLocalDb();
        await db.open();
        final store = DeadLetterStore(db);

        db.failNextSetMeta = 1;
        final operation = _operation('op-1');
        await expectLater(
          store.recordOperation(operation, const SyncError('failed')),
          throwsA(isA<StateError>()),
        );
        expect(store.entries, isEmpty);
        expect(await db.getMeta(store.storageKey), isNull);

        await store.recordOperation(operation, const SyncError('failed'));
        expect(store.entries, hasLength(1));
        expect(await db.getMeta(store.storageKey), isNotNull);
      },
    );

    test(
      'concurrent records keep every entry and stay within maxEntries',
      () async {
        final db = _FlakyMetaLocalDb();
        await db.open();
        final store = DeadLetterStore(db, maxEntries: 3);
        await Future.wait([
          for (var i = 0; i < 6; i++)
            store.recordOperation(_operation('op-$i'), SyncError('failed $i')),
        ]);
        expect(store.entries, hasLength(3));

        final restored = DeadLetterStore(db, maxEntries: 3);
        await restored.load();
        expect(restored.entries, hasLength(3));
      },
    );
  });

  group('DocumentCache index integrity', () {
    test('concurrent putJson calls persist every tracked key', () async {
      final storage = _FlakyStorage();
      final cache = DocumentCache(storage);

      await Future.wait([
        for (var i = 0; i < 12; i++) cache.putJson('key$i', {'n': i}),
      ]);

      final index = jsonDecode(
        (await storage.loadString('logixa_doc_cache.__index__'))!,
      ) as List;
      expect(index, hasLength(12));
      expect(index, containsAll([for (var i = 0; i < 12; i++) 'key$i']));
      // Each value is still readable.
      expect(await cache.getJson('key11'), {'n': 11});
    });

    test('a corrupt index does not make reads throw', () async {
      final storage = _FlakyStorage();
      await storage.saveString('logixa_doc_cache.__index__', 'not-json');
      final cache = DocumentCache(storage);

      await cache.putJson('fresh', {'ok': true});
      expect(await cache.getJson('fresh'), {'ok': true});
      expect(await cache.clearExpired(), 0);
    });

    test(
      'remove untracks the key so clearExpired does not revisit it',
      () async {
        final storage = _FlakyStorage();
        final cache = DocumentCache(storage);
        await cache.putJson('a', 1, ttl: const Duration(milliseconds: 1));
        await cache.putJson('b', 2);
        await cache.remove('a');

        final index = jsonDecode(
          (await storage.loadString('logixa_doc_cache.__index__'))!,
        ) as List;
        expect(index, ['b']);
      },
    );

    test(
      'interleaved concurrent putJson and remove keep a consistent index',
      () async {
        final storage = _FlakyStorage()
          ..writeDelay = const Duration(milliseconds: 1);
        final cache = DocumentCache(storage);
        await cache.putJson('old', 0);

        await Future.wait([
          cache.remove('old'),
          for (var i = 0; i < 8; i++) cache.putJson('k$i', i),
        ]);

        final index = jsonDecode(
          (await storage.loadString('logixa_doc_cache.__index__'))!,
        ) as List;
        expect(index, isNot(contains('old')));
        for (var i = 0; i < 8; i++) {
          expect(index, contains('k$i'));
        }
        expect(await cache.getJson('old'), isNull);
        expect(await cache.getJson('k7'), 7);
      },
    );
  });

  group('SyncEngine single-table status and cursor persistence', () {
    test('pullTable and pushTable leave a truthful engine status', () async {
      final local = MemoryLocalDatabase();
      await local.open();
      await local.createTable('tasks', const ['title TEXT']);
      final remote = FakeRemoteDatabase()
        ..putRemote('tasks', {
          'id': 'r1',
          'title': 'Remote',
        }, timestampMs: 5000);

      final engine = SyncEngine(
        config: SyncConfig(tables: const {'tasks'}),
        localDb: local,
        remoteDb: remote,
        changeTracker: ChangeTracker(local),
        conflictResolver: DefaultConflictResolver(),
        queue: SyncQueue(local),
      );
      await engine.initialize();
      addTearDown(engine.dispose);

      final pull = await engine.pullTable('tasks');
      expect(pull.downloaded, 1);
      expect(engine.status, SyncStatus.success);

      remote.failNextInsert = true;
      await local.insert('tasks', {'id': 'l1', 'title': 'Local'});
      await engine.pushTable('tasks');
      expect(engine.status, SyncStatus.error);
    });

    test(
      'pullTable persists the composite cursor after a complete pull',
      () async {
        final local = MemoryLocalDatabase();
        await local.open();
        await local.createTable('tasks', const ['title TEXT']);
        final remote = FakeRemoteDatabase()
          ..putRemote('tasks', {'id': 'a', 'title': 'A'}, timestampMs: 1000)
          ..putRemote('tasks', {'id': 'b', 'title': 'B'}, timestampMs: 2000);

        final engine = SyncEngine(
          config: SyncConfig(tables: const {'tasks'}),
          localDb: local,
          remoteDb: remote,
          changeTracker: ChangeTracker(local),
          conflictResolver: DefaultConflictResolver(),
          queue: SyncQueue(local),
        );
        await engine.initialize();
        addTearDown(engine.dispose);

        await engine.pullTable('tasks');
        final raw = await local.getMeta('logixa_db_sync.cursor.tasks');
        expect(raw, isNotNull);
        final decoded = jsonDecode(raw!) as Map<String, dynamic>;
        expect(decoded['id'], 'b');
      },
    );
  });
}
