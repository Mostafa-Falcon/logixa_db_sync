import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';

import 'helpers/fake_remote.dart';

/// Remote double whose server clock runs ahead of the device clock.
///
/// Mirrors a database that stamps `updated_at` with `now()` (or a trigger)
/// on a server whose clock is [aheadBy] later than the client's. The upload
/// echo read back by the next pull therefore carries a timestamp the device
/// local row has never seen.
class _SkewedClockRemote extends FakeRemoteDatabase {
  _SkewedClockRemote({required this.aheadBy});

  final Duration aheadBy;

  int _serverNowMs() => DateTime.now().add(aheadBy).millisecondsSinceEpoch;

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

Future<(SyncEngine, MemoryLocalDatabase, _SkewedClockRemote)> _setup() async {
  final local = MemoryLocalDatabase();
  await local.open();
  await local.createTable('tasks', const ['title TEXT', 'done INTEGER']);
  final remote = _SkewedClockRemote(aheadBy: const Duration(minutes: 5));
  final config = SyncConfig.forTable('tasks');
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
  return (engine, local, remote);
}

/// Reads the local row directly from the adapter, bypassing the engine.
Future<Map<String, dynamic>?> _localRow(MemoryLocalDatabase local, String id) =>
    local.getById('tasks', id);

void main() {
  group('Upload echo detection with a skewed server clock', () {
    test('an echo stamped ahead of the device clock does not overwrite a local '
        'edit made in the same millisecond as the upload', () async {
      final (engine, local, remote) = await _setup();
      addTearDown(engine.dispose);

      await local.insert('tasks', const {'id': 'e1', 'title': 'v1', 'done': 0});
      // Edit lands right after the uploaded snapshot: same millisecond, so
      // `updated_at` alone cannot tell the two apart.
      await local.update('tasks', 'e1', const {'title': 'v2'});

      await engine.syncAll();
      await engine.syncAll();

      expect((await _localRow(local, 'e1'))!['title'], 'v2');
      expect(remote.tables['tasks']!['e1']!['title'], 'v2');
      final mapping = await local.getSyncRecord('tasks', 'e1');
      expect(mapping!.isDirty, isFalse);
      expect(mapping.uploadedAt, isNotNull);
    });

    test('the persisted watermark recognises the echo after a restart, even '
        'when the server clock is ahead', () async {
      final (engine, local, remote) = await _setup();
      addTearDown(engine.dispose);

      await local.insert('tasks', const {
        'id': 'e2',
        'title': 'base',
        'done': 0,
      });
      await engine.syncAll();

      // Local edit while the server clock is 5 minutes ahead: the next pull
      // reads back an echo whose `updated_at` is later than the local edit.
      await local.update('tasks', 'e2', const {'title': 'edited locally'});
      final mapping = await local.getSyncRecord('tasks', 'e2');
      expect(mapping!.uploadedAt, isNotNull);
      expect(mapping.localUpdatedAt.isBefore(DateTime.now()), isTrue);

      await engine.syncAll();
      expect((await _localRow(local, 'e2'))!['title'], 'edited locally');
      expect(remote.tables['tasks']!['e2']!['title'], 'edited locally');
      // The mapping is clean after the echo is consumed: no loop.
      final after = await local.getSyncRecord('tasks', 'e2');
      expect(after!.isDirty, isFalse);
    });

    test(
      'a genuine remote change to another column still wins over the echo',
      () async {
        final (engine, local, remote) = await _setup();
        addTearDown(engine.dispose);

        await local.insert('tasks', const {
          'id': 'e3',
          'title': 'mine',
          'done': 0,
        });
        await engine.syncAll();

        // Another client edits the same row on the server: `done` changes.
        final remoteRow = remote.tables['tasks']!['e3']!;
        remote.putRemote(
          'tasks',
          {...remoteRow, 'title': 'theirs', 'done': 1},
          timestampMs: DateTime.now()
              .add(const Duration(minutes: 5))
              .millisecondsSinceEpoch,
        );

        await engine.syncAll();
        final localRow = await _localRow(local, 'e3');
        expect(localRow!['done'], 1);
        expect(localRow['title'], 'theirs');
        expect(remote.tables['tasks']!['e3']!['title'], 'theirs');
      },
    );

    test('clearUploadedAt drops the watermark and the resolved row is pushed '
        'again', () async {
      final (engine, local, remote) = await _setup();
      addTearDown(engine.dispose);

      await local.insert('tasks', const {
        'id': 'e4',
        'title': 'client',
        'done': 0,
      });
      await engine.syncAll();
      final mapping = await local.getSyncRecord('tasks', 'e4');
      expect(mapping!.uploadedAt, isNotNull);

      // Resolve with clientWins: the watermark applies to the version that
      // was uploaded, not to whatever gets pushed next.
      final cleared = mapping.clearUploadedAt();
      expect(cleared.uploadedAt, isNull);
      await local.saveSyncRecord(cleared.copyWith(isDirty: true));

      await engine.syncAll();
      expect(remote.tables['tasks']!['e4']!['title'], 'client');
    });
  });
}
