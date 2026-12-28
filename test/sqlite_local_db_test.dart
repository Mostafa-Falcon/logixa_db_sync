import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite_common_ffi/sqflite_ffi.dart';

void main() {
  setUpAll(sqfliteFfiInit);

  Future<SQLiteLocalDatabase> openDatabase({int schemaVersion = 1}) async {
    final db = SQLiteLocalDatabase(
      databaseName: 'sync_test',
      databaseFactory: databaseFactoryFfi,
      databasePath: ':memory:',
      schemaVersion: schemaVersion,
      onMigrate: schemaVersion > 1
          ? (database, oldVersion, newVersion) async {
              if (oldVersion < 2) {
                await database.execute(
                  'ALTER TABLE tasks ADD COLUMN priority INTEGER',
                );
              }
            }
          : null,
    );
    await db.open();
    await db.createTable('tasks', const ['title TEXT', 'done INTEGER']);
    // When schemaVersion >= 2, ensure priority column exists
    // (for fresh in-memory DBs, onMigrate may not run since no prior version)
    if (schemaVersion >= 2) {
      final cols = await db.query('PRAGMA table_info(tasks)');
      if (!cols.any((c) => c['name'] == 'priority')) {
        await db.execute('ALTER TABLE tasks ADD COLUMN priority INTEGER');
      }
    }
    return db;
  }

  test('opens with FFI factory, creates indexed sync-enabled tables', () async {
    final db = await openDatabase();
    addTearDown(db.close);

    expect(db.isOpen, isTrue);
    final indexes = await db.query('PRAGMA index_list(tasks)');
    expect(indexes.map((e) => e['name']), contains('idx_tasks_updated_at'));
    expect(indexes.map((e) => e['name']), contains('idx_tasks_deleted_at'));

    final id = await db.insert('tasks', const {'title': 'One', 'done': 0});
    expect(id, isNotEmpty);
    expect((await db.getAll('tasks')).single['title'], 'One');
  });

  test('tracks dirty rows, soft deletes and applied remote rows', () async {
    final db = await openDatabase();
    addTearDown(db.close);

    await db.insert('tasks', const {'id': 'a', 'title': 'Local'});
    var mapping = await db.getSyncRecord('tasks', 'a');
    expect(mapping!.isDirty, isTrue);
    expect(mapping.remoteId, isNull);
    expect(
      await db.getChangedSince('tasks', DateTime.fromMillisecondsSinceEpoch(0)),
      hasLength(1),
    );

    final remoteMs = DateTime.now().millisecondsSinceEpoch - 5000;
    await db.applyRemoteRecord('tasks', {
      'id': 'a',
      'title': 'From server',
      'updated_at': remoteMs,
    });
    mapping = await db.getSyncRecord('tasks', 'a');
    expect(mapping!.isDirty, isFalse);
    expect(mapping.remoteId, 'a');
    expect(mapping.localUpdatedAt.millisecondsSinceEpoch, remoteMs);
    expect(
      await db.getChangedSince(
        'tasks',
        DateTime.fromMillisecondsSinceEpoch(remoteMs),
      ),
      isEmpty,
    );

    await db.softDelete('tasks', 'a');
    expect(
      await db.getDeletedSince('tasks', DateTime.fromMillisecondsSinceEpoch(0)),
      hasLength(1),
    );
    expect((await db.getSyncRecord('tasks', 'a'))!.isDeleted, isTrue);
    expect(await db.getById('tasks', 'a'), isNull);
    expect(await db.getById('tasks', 'a', includeDeleted: true), isNotNull);
  });

  test('persists queue operations and metadata in SQLite', () async {
    final db = await openDatabase();
    addTearDown(db.close);

    await db.setMeta('cursor.tasks', '12345');
    expect(await db.getMeta('cursor.tasks'), '12345');
    await db.removeMeta('cursor.tasks');
    expect(await db.getMeta('cursor.tasks'), isNull);

    final operation = SyncOperation(
      id: 'tasks_a_insert',
      tableName: 'tasks',
      type: SyncOperationType.insert,
      data: const {'id': 'a', 'title': 'Queued'},
      localId: 'a',
      createdAt: DateTime.now(),
      idempotencyKey: 'a',
    );
    await db.saveOperation(operation);
    final loaded = await db.loadOperations();
    expect(loaded, hasLength(1));
    expect(loaded.single.idempotencyKey, 'a');
    await db.deleteOperation(operation.id);
    expect(await db.loadOperations(), isEmpty);
  });

  test('runs onMigrate hook when schemaVersion increases on disk', () async {
    final tempDir = await Directory.systemTemp.createTemp('logixa_migrate_');
    addTearDown(() => tempDir.delete(recursive: true));
    final dbPath = p.join(tempDir.path, 'migrate.db');

    final v1 = SQLiteLocalDatabase(
      databaseName: 'migrate_test',
      databaseFactory: databaseFactoryFfi,
      databasePath: dbPath,
    );
    await v1.open();
    await v1.createTable('tasks', const ['title TEXT', 'done INTEGER']);
    await v1.insert('tasks', const {'id': '1', 'title': 'Before'});
    await v1.close();

    var migrated = false;
    final v2 = SQLiteLocalDatabase(
      databaseName: 'migrate_test',
      databaseFactory: databaseFactoryFfi,
      databasePath: dbPath,
      schemaVersion: 2,
      onMigrate: (database, oldVersion, newVersion) async {
        expect(oldVersion, 1);
        expect(newVersion, 2);
        migrated = true;
        await database.execute('ALTER TABLE tasks ADD COLUMN priority INTEGER');
      },
    );
    await v2.open();
    addTearDown(v2.close);

    expect(migrated, isTrue);
    final columns = await v2.query('PRAGMA table_info(tasks)');
    expect(columns.map((e) => e['name']), contains('priority'));
    expect((await v2.getById('tasks', '1'))!['title'], 'Before');
  });

  test('insert with preserveTimestamps records preserved timestamp', () async {
    final db = await openDatabase();
    addTearDown(db.close);

    final customMs = DateTime.now().millisecondsSinceEpoch - 120000;
    await db.insert('tasks', {
      'id': 'pt1',
      'title': 'Preserved',
      'updated_at': customMs,
    }, preserveTimestamps: true);
    final mapping = await db.getSyncRecord('tasks', 'pt1');
    expect(mapping!.localUpdatedAt.millisecondsSinceEpoch, customMs);
  });

  test('update with preserveTimestamps preserves row timestamp without clobbering base sync record', () async {
    final db = await openDatabase();
    addTearDown(db.close);

    await db.insert('tasks', const {'id': 'pt2', 'title': 'Initial'});
    final baseMapping = await db.getSyncRecord('tasks', 'pt2');
    final customMs = DateTime.now().millisecondsSinceEpoch - 90000;
    await db.update('tasks', 'pt2', {
      'title': 'Updated preserved',
      'updated_at': customMs,
    }, preserveTimestamps: true);
    final mapping = await db.getSyncRecord('tasks', 'pt2');
    expect(mapping!.isDirty, isTrue);
    expect(mapping.localUpdatedAt, baseMapping!.localUpdatedAt);
    expect((await db.getById('tasks', 'pt2'))!['updated_at'], customMs);
  });

  test('rejects unsafe table identifiers', () async {
    final db = await openDatabase();
    addTearDown(db.close);

    expect(
      () => db.createTable('tasks; DROP TABLE tasks', const ['title TEXT']),
      throwsA(isA<ArgumentError>()),
    );
  });

  test(
    'createTable adds missing columns to an existing table (schema upgrade)',
    () async {
      final db = await openDatabase();
      addTearDown(db.close);

      // جدول قديم بأعمدة ناقصة (مثل نسخة سابقة من التطبيق)
      await db.execute('DROP TABLE tasks');
      await db.execute(
        'CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT, '
        'updated_at INTEGER NOT NULL, deleted_at INTEGER)',
      );
      await db.execute(
        'INSERT INTO tasks (id, title, updated_at) VALUES (?, ?, ?)',
        ['old-1', 'Legacy', DateTime.now().millisecondsSinceEpoch],
      );

      // إعادة الاستدعاء بالأعمدة الكاملة يجب أن تضيف الأعمدة الناقصة فقط
      await db.createTable('tasks', const [
        'title TEXT',
        'done INTEGER DEFAULT 0',
        'priority INTEGER',
        'notes TEXT',
      ]);
      await db.createTable('tasks', const [
        'title TEXT',
        'done INTEGER DEFAULT 0',
        'priority INTEGER',
        'notes TEXT',
      ]);

      final columns = (await db.query('PRAGMA table_info(tasks)'))
          .map((row) => row['name'])
          .toList();
      expect(columns, containsAll(['title', 'done', 'priority', 'notes']));

      // الصف القديم محفوظ، ويمكن الآن حفظ صف يحتوي على الأعمدة الجديدة
      expect((await db.getById('tasks', 'old-1'))!['title'], 'Legacy');
      await db.insert('tasks', const {
        'id': 'new-1',
        'title': 'New',
        'done': 1,
        'priority': 5,
      });
      final saved = await db.getById('tasks', 'new-1');
      expect(saved!['priority'], 5);
      expect(saved['done'], 1);
    },
  );

  test('classifies SQLite schema errors as SyncErrorCode.schema', () {
    final columnError = SyncError.fromObject(
      Exception('table customers has no column named name'),
      tableName: 'customers',
    );
    expect(columnError.code, SyncErrorCode.schema);

    final tableError = SyncError.fromObject(
      Exception('no such table: customers'),
      tableName: 'customers',
    );
    expect(tableError.code, SyncErrorCode.schema);

    // أخطاء الشبكة تبقى مصنفة كشبكة وليست schema
    final networkError = SyncError.fromObject(
      Exception('SocketException: Failed host lookup'),
    );
    expect(networkError.code, SyncErrorCode.network);
  });
}
