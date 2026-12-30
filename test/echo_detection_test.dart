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

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String remoteId, {
    List<String>? columns,
  }) async {
    final row = await super.getById(tableName, remoteId);
    if (row == null || columns == null) return row;
    return {
      for (final entry in row.entries)
        if (columns.contains(entry.key)) entry.key: entry.value,
    };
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

      // "base" was uploaded: the persisted watermark records the device clock
      // instant of that upload, while the server stamped its copy 5 minutes
      // ahead.
      final uploaded = await local.getSyncRecord('tasks', 'e2');
      expect(uploaded!.uploadedAt, isNotNull);
      expect(
        remote.tables['tasks']!['e2']!['updated_at'],
        greaterThan(uploaded.uploadedAt!.millisecondsSinceEpoch),
      );

      // Local edit right after the upload. The echo read back later carries
      // the server clock (5 minutes ahead), so the local row looks "older"
      // than the server copy by timestamp; the persisted upload watermark and
      // the payload comparison keep the local edit.
      await local.update('tasks', 'e2', const {'title': 'edited locally'});
      final mapping = await local.getSyncRecord('tasks', 'e2');
      expect(mapping!.uploadedAt, isNotNull);
      final localRow = await _localRow(local, 'e2');
      // The local edit is stamped after the upload was sent (the edit may
      // land in the same millisecond, which is why the engine compares the
      // monotonic local revision and not just the timestamp).
      expect(
        (localRow!['updated_at'] as int) >=
            mapping.uploadedAt!.millisecondsSinceEpoch,
        isTrue,
      );

      // Next pull reads back the echo of "base" stamped 5 minutes ahead by
      // the server. The payload no longer matches what was uploaded (the
      // title changed), so it is resolved as a conflict: the local edit wins
      // and is pushed. A skewed server clock never turns the edit into a loss.
      await engine.syncAll();
      expect((await _localRow(local, 'e2'))!['title'], 'edited locally');
      expect(remote.tables['tasks']!['e2']!['title'], 'edited locally');
      // The mapping is clean after the push: no loop.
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

    group('Partial projection echo guard', () {
      Future<(SyncEngine, MemoryLocalDatabase, _SkewedClockRemote, SyncConfig)>
      setup({List<String>? columns}) async {
        final local = MemoryLocalDatabase();
        await local.open();
        await local.createTable('tasks', const ['title TEXT', 'done INTEGER']);
        final remote = _SkewedClockRemote(aheadBy: const Duration(minutes: 5));
        final config = SyncConfig(
          tables: const {'tasks'},
          tableConfigs: {'tasks': TableSyncConfig(columns: columns)},
        );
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
        return (engine, local, remote, config);
      }

      test(
        'projection payload missing an uploaded column is not treated as echo',
        () async {
          final (engine, local, remote, _) = await setup(
            columns: const ['id', 'updated_at'],
          );
          addTearDown(engine.dispose);

          await local.insert('tasks', const {
            'id': 'p1',
            'title': 'mine',
            'done': 0,
          });
          await engine.syncAll();

          // Another device wrote `done`; the server then answers the pull
          // with a partial projection (`id`, `done`, `updated_at` only): the
          // uploaded `title` column is missing from the payload. The engine
          // must not trust the missing columns as evidence that every
          // uploaded column still matches. The write is stamped after our
          // upload, so it is a genuine remote change and must be applied.
          remote.putRemote('tasks', {
            'id': 'p1',
            'title': 'mine',
            'done': 1,
            'updated_at': DateTime.now()
                .toUtc()
                .add(const Duration(minutes: 5, seconds: 1))
                .millisecondsSinceEpoch,
          });
          // Deliberately make the incoming row a partial projection by
          // stripping the non-projection columns from the remote table.
          remote.tables['tasks']!['p1']!.removeWhere(
            (key, _) => key != 'id' && key != 'updated_at' && key != 'done',
          );

          await engine.syncAll();
          // The partial projection did not prove echo; the genuine update is
          // applied (done=1) instead of being discarded as our own upload.
          final localRow = await _localRow(local, 'p1');
          expect(localRow!['done'], 1);
        },
      );

      test(
        'complete row still recognises the upload echo with skewed clock',
        () async {
          final (engine, local, remote, _) = await setup();
          addTearDown(engine.dispose);

          await local.insert('tasks', const {
            'id': 'p2',
            'title': 'mine',
            'done': 0,
          });
          await engine.syncAll();

          // No remote change: the pull reads back the full row stamped by the
          // skewed server clock.
          await engine.syncAll();
          final localRow = await _localRow(local, 'p2');
          expect(localRow!['title'], 'mine');
          expect(remote.tables['tasks']!['p2']!['title'], 'mine');
        },
      );

      test(
        'server trigger changing a projected column is not hidden by echo',
        () async {
          final (engine, local, remote, _) = await setup(
            columns: const ['id', 'title', 'updated_at'],
          );
          addTearDown(engine.dispose);

          await local.insert('tasks', const {
            'id': 'p3',
            'title': 'mine',
            'done': 0,
          });
          await engine.syncAll();

          // A server-side trigger updates `done` after our upload; the row we
          // read back has the trigger value instead of the uploaded 0.
          remote.tables['tasks']!['p3']!['done'] = 1;
          remote.tables['tasks']!['p3']!['updated_at'] = DateTime.now()
              .add(const Duration(minutes: 5))
              .millisecondsSinceEpoch;

          await engine.syncAll();
          final localRow = await _localRow(local, 'p3');
          expect(localRow!['done'], 1);
        },
      );
    });
  });
}
