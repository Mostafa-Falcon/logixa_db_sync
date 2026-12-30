import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:logixa_db_sync/src/local/default_path_io.dart'
    if (dart.library.html) 'default_path_web.dart';
import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/local/sql_identifier.dart';
import 'package:logixa_db_sync/src/models/sync_operation.dart';
import 'package:logixa_db_sync/src/models/sync_record.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite/sqflite.dart' as sqflite;

/// SQLite implementation of [LocalDatabase] built on `sqflite`.
///
/// Supports a pluggable `DatabaseFactory` and explicit `databasePath` for desktop and
/// web deployments, schema migrations, indexed change tracking, and durable
/// storage of sync metadata and the retry queue.
class SQLiteLocalDatabase
    implements BulkFetchLocalDatabase, TransactionalSyncLocalDatabase {
  /// Creates a SQLite-backed local database.
  SQLiteLocalDatabase({
    required this.databaseName,
    this.databaseFactory,
    this.databasePath,
    this.schemaVersion = 1,
    this.onMigrate,
  });

  static const String _syncRecordsTable = '_sync_records';
  static const String _syncQueueTable = '_sync_queue';
  static const String _syncMetaTable = '_sync_meta';

  @override
  final String databaseName;

  /// Optional database factory (for example `databaseFactoryFfi`).
  final sqflite.DatabaseFactory? databaseFactory;

  /// Explicit database file path; defaults to the platform app documents dir.
  final String? databasePath;

  /// Schema version passed to `openDatabase`; increment when adding migrations.
  final int schemaVersion;

  /// Hook invoked during `onUpgrade` after internal sync tables are ensured.
  final Future<void> Function(
    sqflite.Database db,
    int oldVersion,
    int newVersion,
  )?
  onMigrate;

  sqflite.Database? _db;

  @override
  bool get isOpen => _db?.isOpen ?? false;

  sqflite.Database get _requireDb {
    final db = _db;
    if (db == null || !db.isOpen) {
      throw StateError(
        'Database "$databaseName" is not open. Call open() first.',
      );
    }
    return db;
  }

  @override
  Future<void> open() async {
    if (isOpen) return;
    final dir = databasePath != null ? null : await defaultDatabaseDirectory();
    final path =
        databasePath ??
        p.join(
          dir!,
          '${SqlIdentifier.validate(databaseName, label: 'databaseName')}.db',
        );
    final factory = databaseFactory ?? sqflite.databaseFactory;
    _db = await factory.openDatabase(
      path,
      options: sqflite.OpenDatabaseOptions(
        version: schemaVersion,
        onConfigure: (db) async {
          await db.execute('PRAGMA foreign_keys = ON');
        },
        onCreate: _onCreate,
        onUpgrade: (db, oldVersion, newVersion) async {
          await _createInternalTables(db);
          if (onMigrate != null) {
            await onMigrate!(db, oldVersion, newVersion);
          }
        },
      ),
    );
  }

  @override
  Future<void> close() async {
    await _db?.close();
    _db = null;
  }

  Future<void> _onCreate(sqflite.Database db, int version) async =>
      _createInternalTables(db);

  Future<void> _createInternalTables(sqflite.Database db) async {
    await db.execute('''
      CREATE TABLE IF NOT EXISTS $_syncRecordsTable (
        table_name TEXT NOT NULL,
        local_id TEXT NOT NULL,
        remote_id TEXT,
        local_updated_at INTEGER NOT NULL,
        remote_updated_at INTEGER,
        is_deleted INTEGER NOT NULL DEFAULT 0,
        is_dirty INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        created_at INTEGER NOT NULL,
        local_revision INTEGER NOT NULL DEFAULT 0,
        uploaded_at INTEGER,
        uploaded_revision INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (table_name, local_id)
      )
    ''');
    // Databases created by releases before 3.5.0 lack the revision column.
    // `CREATE TABLE IF NOT EXISTS` never alters an existing table, so add it
    // here; every read path defaults a missing value to 0 ("not tracked").
    await _ensureColumn(
      db,
      _syncRecordsTable,
      'local_revision',
      'INTEGER NOT NULL DEFAULT 0',
    );
    // Same treatment for the upload watermark added with upload-echo
    // detection: older rows simply have no watermark (null).
    await _ensureColumn(db, _syncRecordsTable, 'uploaded_at', 'INTEGER');
    // Revision of the row at the moment its upload was acknowledged; lets
    // the upload/echo guards survive a restart without comparing clocks.
    await _ensureColumn(
      db,
      _syncRecordsTable,
      'uploaded_revision',
      'INTEGER NOT NULL DEFAULT 0',
    );
    await db.execute('''
      CREATE INDEX IF NOT EXISTS idx_sync_records_remote
      ON $_syncRecordsTable(table_name, remote_id)
    ''');
    await db.execute('''
      CREATE TABLE IF NOT EXISTS $_syncQueueTable (
        id TEXT PRIMARY KEY,
        table_name TEXT NOT NULL,
        type INTEGER NOT NULL,
        local_id TEXT,
        remote_id TEXT,
        payload TEXT,
        retry_count INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        not_before INTEGER,
        idempotency_key TEXT,
        created_at INTEGER NOT NULL
      )
    ''');
    await db.execute('''
      CREATE INDEX IF NOT EXISTS idx_sync_queue_created
      ON $_syncQueueTable(created_at ASC)
    ''');
    await db.execute('''
      CREATE TABLE IF NOT EXISTS $_syncMetaTable (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      )
    ''');
  }

  @override
  Future<void> createTable(
    String tableName,
    List<String> columnDefinitions,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final definitions = SqlIdentifier.validateColumnDefinitions(
      columnDefinitions,
    );
    final columns = definitions.join(', ');
    final db = _requireDb;
    await db.execute('''
      CREATE TABLE IF NOT EXISTS $table (
        id TEXT PRIMARY KEY,
        $columns,
        updated_at INTEGER NOT NULL,
        deleted_at INTEGER
      )
    ''');
    await _ensureMissingColumns(db, table, definitions);
    await db.execute(
      'CREATE INDEX IF NOT EXISTS idx_${table}_updated_at ON $table(updated_at)',
    );
    await db.execute(
      'CREATE INDEX IF NOT EXISTS idx_${table}_deleted_at ON $table(deleted_at)',
    );
  }

  /// Adds [column] to [table] when it is missing, so an existing database
  /// created by an older release keeps working without a manual migration.
  ///
  /// SQLite cannot add a PRIMARY KEY / UNIQUE column via ALTER TABLE, so this
  /// is only used for plain columns with a default value.
  Future<void> _ensureColumn(
    sqflite.Database db,
    String table,
    String column,
    String definition,
  ) async {
    final info = await db.rawQuery('PRAGMA table_info($table)');
    final exists = info.any(
      (row) => row['name']?.toString().toLowerCase() == column.toLowerCase(),
    );
    if (exists) return;
    await db.execute('ALTER TABLE $table ADD COLUMN $column $definition');
  }

  /// Adds any column declared in [definitions] that is missing from an
  /// existing [table] (for example a table created by an older app version).
  ///
  /// `CREATE TABLE IF NOT EXISTS` never alters an existing table, so without
  /// this step a schema change such as a new remote column would make every
  /// insert/update fail with "table X has no column named Y". Columns that are
  /// added to an existing table must be nullable or carry a SQL default.
  Future<void> _ensureMissingColumns(
    sqflite.Database db,
    String table,
    List<String> definitions,
  ) async {
    final info = await db.rawQuery('PRAGMA table_info($table)');
    final existing = info
        .map((row) => row['name']?.toString().toLowerCase())
        .whereType<String>()
        .toSet();
    for (final definition in definitions) {
      final parts = definition.trim().split(RegExp(r'\s+'));
      final column = parts.first;
      if (existing.contains(column.toLowerCase())) continue;
      final hasConstraint = parts
          .skip(1)
          .map((part) => part.toUpperCase())
          .any((part) => part == 'PRIMARY' || part == 'UNIQUE');
      // SQLite cannot add a PRIMARY KEY / UNIQUE column via ALTER TABLE.
      if (hasConstraint) continue;
      await db.execute('ALTER TABLE $table ADD COLUMN $definition');
      existing.add(column.toLowerCase());
    }
  }

  @override
  Future<void> dropTable(String tableName) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final db = _requireDb;
    await db.transaction((tx) async {
      await tx.execute('DROP TABLE IF EXISTS $table');
      await tx.delete(
        _syncRecordsTable,
        where: 'table_name = ?',
        whereArgs: [table],
      );
    });
  }

  @override
  Future<int> execute(String sql, [List<Object?>? arguments]) =>
      _requireDb.rawDelete(sql, arguments);

  @override
  Future<List<Map<String, dynamic>>> query(
    String sql, [
    List<Object?>? arguments,
  ]) => _requireDb.rawQuery(sql, arguments);

  @override
  Future<List<Map<String, dynamic>>> getAll(String tableName) {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    return _requireDb.query(table, where: 'deleted_at IS NULL');
  }

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String id, {
    bool includeDeleted = false,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final rows = await _requireDb.query(
      table,
      where: includeDeleted ? 'id = ?' : 'id = ? AND deleted_at IS NULL',
      whereArgs: [id],
      limit: 1,
    );
    return rows.isEmpty ? null : Map<String, dynamic>.from(rows.first);
  }

  @override
  Future<List<Map<String, dynamic>>> getByIds(
    String tableName,
    List<String> ids, {
    bool includeDeleted = false,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    if (ids.isEmpty) return const <Map<String, dynamic>>[];
    // Chunk the IN list to stay well under SQLite's variable limit (999 in
    // older builds, 32766 in newer ones).
    const chunkSize = 400;
    final results = <Map<String, dynamic>>[];
    final db = _requireDb;
    for (var i = 0; i < ids.length; i += chunkSize) {
      final chunk = ids.sublist(
        i,
        i + chunkSize > ids.length ? ids.length : i + chunkSize,
      );
      final placeholders = List.filled(chunk.length, '?').join(', ');
      final where = includeDeleted
          ? 'id IN ($placeholders)'
          : 'id IN ($placeholders) AND deleted_at IS NULL';
      final rows = await db.query(table, where: where, whereArgs: chunk);
      results.addAll(rows);
    }
    return results;
  }

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final now = DateTime.now().millisecondsSinceEpoch;
    final id = data['id']?.toString() ?? _generateId();
    final row = _sanitizeRow(data);
    row['id'] = id;
    final updatedAtMs = preserveTimestamps && data['updated_at'] != null
        ? _toMs(data['updated_at'])
        : now;
    row['updated_at'] = updatedAtMs;
    row['deleted_at'] = preserveTimestamps
        ? (data['deleted_at'] == null ? null : _toMs(data['deleted_at']))
        : null;

    await _requireDb.transaction((tx) async {
      await tx.insert(
        table,
        row,
        conflictAlgorithm: sqflite.ConflictAlgorithm.replace,
      );
      await _markDirty(
        tx,
        table,
        id,
        updatedAtMs: updatedAtMs,
        isDeleted: row['deleted_at'] != null,
      );
    });
    return id;
  }

  /// Inserts or replaces many rows in a single transaction.
  ///
  /// Far faster than calling [insert] in a loop (one commit instead of N),
  /// and useful for bulk imports, restoring backups, or seeding data. Each
  /// row is marked dirty so the next sync uploads it. Returns the row ids in
  /// input order.
  @override
  Future<List<String>> putAll(
    String tableName,
    List<Map<String, dynamic>> rows,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    if (rows.isEmpty) return const <String>[];
    final ids = <String>[];
    final now = DateTime.now().millisecondsSinceEpoch;
    await _requireDb.transaction((tx) async {
      final batch = tx.batch();
      for (final data in rows) {
        final id = data['id']?.toString() ?? _generateId();
        final updatedAtMs = now;
        final row = _sanitizeRow(data)
          ..['id'] = id
          ..['updated_at'] = updatedAtMs
          ..['deleted_at'] = null;
        batch
          ..insert(
            table,
            row,
            conflictAlgorithm: sqflite.ConflictAlgorithm.replace,
          )
          ..rawInsert(
            '''
          INSERT INTO $_syncRecordsTable (
            table_name, local_id, remote_id, local_updated_at,
            remote_updated_at, is_deleted, is_dirty, last_error, created_at,
            local_revision
          ) VALUES (?, ?, NULL, ?, NULL, 0, 1, NULL, ?, 1)
          ON CONFLICT(table_name, local_id) DO UPDATE SET
            is_deleted = 0,
            is_dirty = 1,
            last_error = NULL,
            local_revision = local_revision + 1
          ''',
            [table, id, updatedAtMs, now],
          );
        ids.add(id);
      }
      await batch.commit(noResult: true);
    });
    return ids;
  }

  @override
  Future<int> update(
    String tableName,
    String id,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final now = DateTime.now().millisecondsSinceEpoch;
    final row = _sanitizeRow(data)
      ..remove('id')
      ..remove('deleted_at');
    final updatedAtMs = preserveTimestamps && data['updated_at'] != null
        ? _toMs(data['updated_at'])
        : now;
    row['updated_at'] = updatedAtMs;
    return _requireDb.transaction((tx) async {
      final count = await tx.update(
        table,
        row,
        where: 'id = ? AND deleted_at IS NULL',
        whereArgs: [id],
      );
      if (count > 0) {
        await _markDirty(tx, table, id, updatedAtMs: updatedAtMs);
      }
      return count;
    });
  }

  @override
  Future<int> softDelete(String tableName, String id) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final now = DateTime.now().millisecondsSinceEpoch;
    return _requireDb.transaction((tx) async {
      final count = await tx.update(
        table,
        {'deleted_at': now, 'updated_at': now},
        where: 'id = ? AND deleted_at IS NULL',
        whereArgs: [id],
      );
      if (count > 0) {
        await _markDirty(tx, table, id, updatedAtMs: now, isDeleted: true);
      }
      return count;
    });
  }

  @override
  Future<int> hardDelete(String tableName, String id) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    return _requireDb.transaction((tx) async {
      final count = await tx.delete(table, where: 'id = ?', whereArgs: [id]);
      await tx.delete(
        _syncRecordsTable,
        where: 'table_name = ? AND local_id = ?',
        whereArgs: [table, id],
      );
      return count;
    });
  }

  @override
  Future<List<Map<String, dynamic>>> getChangedSince(
    String tableName,
    DateTime since,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    return _requireDb.query(
      table,
      where: 'deleted_at IS NULL AND updated_at > ?',
      whereArgs: [since.millisecondsSinceEpoch],
      orderBy: 'updated_at ASC',
    );
  }

  @override
  Future<List<Map<String, dynamic>>> getDeletedSince(
    String tableName,
    DateTime since,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    return _requireDb.query(
      table,
      where: 'deleted_at IS NOT NULL AND deleted_at > ?',
      whereArgs: [since.millisecondsSinceEpoch],
      orderBy: 'deleted_at ASC',
    );
  }

  @override
  Future<SyncRecord?> getSyncRecord(String tableName, String localId) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final rows = await _requireDb.query(
      _syncRecordsTable,
      where: 'table_name = ? AND local_id = ?',
      whereArgs: [table, localId],
      limit: 1,
    );
    return rows.isEmpty ? null : _mapToSyncRecord(rows.first);
  }

  @override
  Future<SyncRecord?> getSyncRecordByRemoteId(
    String tableName,
    String remoteId,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final rows = await _requireDb.query(
      _syncRecordsTable,
      where: 'table_name = ? AND remote_id = ?',
      whereArgs: [table, remoteId],
      limit: 1,
    );
    return rows.isEmpty ? null : _mapToSyncRecord(rows.first);
  }

  @override
  Future<void> saveSyncRecord(SyncRecord record) async {
    await _requireDb.insert(
      _syncRecordsTable,
      _syncRecordToMap(record),
      conflictAlgorithm: sqflite.ConflictAlgorithm.replace,
    );
  }

  @override
  Future<void> deleteSyncRecord(String tableName, String localId) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    await _requireDb.delete(
      _syncRecordsTable,
      where: 'table_name = ? AND local_id = ?',
      whereArgs: [table, localId],
    );
  }

  @override
  Future<List<SyncRecord>> getAllSyncRecords(String tableName) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final rows = await _requireDb.query(
      _syncRecordsTable,
      where: 'table_name = ?',
      whereArgs: [table],
    );
    return rows.map(_mapToSyncRecord).toList();
  }

  @override
  Future<void> applyRemoteRecord(
    String tableName,
    Map<String, dynamic> row, {
    SyncRecord? mapping,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final id = row['id'].toString();
    final now = DateTime.now().millisecondsSinceEpoch;
    final updatedAt = _toMs(row['updated_at'] ?? now);
    final sanitized = _sanitizeRow(row)
      ..['id'] = id
      ..['updated_at'] = updatedAt
      ..['deleted_at'] = row['deleted_at'] == null
          ? null
          : _toMs(row['deleted_at']);

    await _requireDb.transaction((tx) async {
      await tx.insert(
        table,
        sanitized,
        conflictAlgorithm: sqflite.ConflictAlgorithm.replace,
      );
      final record =
          mapping?.copyWith(
            localUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
            remoteUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
            isDirty: false,
            isDeleted: sanitized['deleted_at'] != null,
          ) ??
          SyncRecord(
            tableName: table,
            localId: id,
            remoteId: id,
            localUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
            remoteUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
            isDeleted: sanitized['deleted_at'] != null,
            createdAt: DateTime.fromMillisecondsSinceEpoch(now),
          );
      await tx.insert(
        _syncRecordsTable,
        _syncRecordToMap(record),
        conflictAlgorithm: sqflite.ConflictAlgorithm.replace,
      );
    });
  }

  @override
  Future<int> clearTable(String tableName) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    return _requireDb.transaction((tx) async {
      final count = await tx.delete(table);
      await tx.delete(
        _syncRecordsTable,
        where: 'table_name = ?',
        whereArgs: [table],
      );
      return count;
    });
  }

  @override
  Future<String?> getMeta(String key) async {
    final rows = await _requireDb.query(
      _syncMetaTable,
      where: 'key = ?',
      whereArgs: [key],
      limit: 1,
    );
    return rows.isEmpty ? null : rows.first['value'] as String?;
  }

  @override
  Future<void> setMeta(String key, String value) async {
    await _requireDb.insert(_syncMetaTable, {
      'key': key,
      'value': value,
    }, conflictAlgorithm: sqflite.ConflictAlgorithm.replace);
  }

  @override
  Future<void> removeMeta(String key) async {
    await _requireDb.delete(_syncMetaTable, where: 'key = ?', whereArgs: [key]);
  }

  @override
  Future<List<SyncOperation>> loadOperations() async {
    final rows = await _requireDb.query(
      _syncQueueTable,
      orderBy: 'created_at ASC',
    );
    return rows.map(_mapToOperation).toList();
  }

  @override
  Future<void> saveOperation(SyncOperation operation) async {
    await _requireDb.insert(_syncQueueTable, {
      'id': operation.id,
      'table_name': operation.tableName,
      'type': operation.type.index,
      'local_id': operation.localId,
      'remote_id': operation.remoteId,
      'payload': operation.data == null ? null : jsonEncode(operation.data),
      'retry_count': operation.retryCount,
      'last_error': operation.lastError,
      'not_before': operation.notBefore?.millisecondsSinceEpoch,
      'idempotency_key': operation.idempotencyKey,
      'created_at': operation.createdAt.millisecondsSinceEpoch,
    }, conflictAlgorithm: sqflite.ConflictAlgorithm.replace);
  }

  @override
  Future<void> deleteOperation(String id) async {
    await _requireDb.delete(_syncQueueTable, where: 'id = ?', whereArgs: [id]);
  }

  /// Atomically upserts [mapping] and deletes queued operation [operationId].
  ///
  /// Both statements run inside one SQLite transaction: a crash (or a failing
  /// constraint) rolls the whole commit back, so the mapping and the queue can
  /// never disagree about whether the operation was delivered.
  @override
  Future<void> saveSyncRecordAndDeleteOperation(
    SyncRecord mapping,
    String operationId,
  ) async {
    await _requireDb.transaction((tx) async {
      await tx.insert(
        _syncRecordsTable,
        _syncRecordToMap(mapping),
        conflictAlgorithm: sqflite.ConflictAlgorithm.replace,
      );
      await tx.delete(
        _syncQueueTable,
        where: 'id = ?',
        whereArgs: [operationId],
      );
    });
  }

  Future<void> _markDirty(
    sqflite.DatabaseExecutor tx,
    String table,
    String id, {
    required int updatedAtMs,
    bool isDeleted = false,
  }) async {
    // Single-statement upsert: a local write previously cost a SELECT plus an
    // INSERT/UPDATE. On conflict we only flip the dirty/deleted flags and
    // intentionally keep `local_updated_at` (the last applied remote base
    // timestamp) so genuine remote conflicts are not hidden.
    //
    // `local_revision` is a monotonic counter that only moves on local
    // writes. It is the in-flight edit guard: the engine captures it before
    // an upload and compares it afterwards, so an edit that lands in the same
    // millisecond as the uploaded snapshot is still detected.
    final now = DateTime.now().millisecondsSinceEpoch;
    await tx.rawInsert(
      '''
      INSERT INTO $_syncRecordsTable (
        table_name, local_id, remote_id, local_updated_at, remote_updated_at,
        is_deleted, is_dirty, last_error, created_at, local_revision
      ) VALUES (?, ?, NULL, ?, NULL, ?, 1, NULL, ?, 1)
      ON CONFLICT(table_name, local_id) DO UPDATE SET
        is_deleted = excluded.is_deleted,
        is_dirty = 1,
        last_error = NULL,
        local_revision = local_revision + 1
      ''',
      [table, id, updatedAtMs, if (isDeleted) 1 else 0, now],
    );
  }

  Map<String, dynamic> _syncRecordToMap(SyncRecord record) => {
    'table_name': record.tableName,
    'local_id': record.localId,
    'remote_id': record.remoteId,
    'local_updated_at': record.localUpdatedAt.millisecondsSinceEpoch,
    'remote_updated_at': record.remoteUpdatedAt?.millisecondsSinceEpoch,
    'is_deleted': record.isDeleted ? 1 : 0,
    'is_dirty': record.isDirty ? 1 : 0,
    'last_error': record.lastError,
    'created_at': record.createdAt.millisecondsSinceEpoch,
    'local_revision': record.localRevision,
    'uploaded_at': record.uploadedAt?.millisecondsSinceEpoch,
    'uploaded_revision': record.uploadedRevision,
  };

  SyncRecord _mapToSyncRecord(Map<String, dynamic> row) => SyncRecord(
    tableName: row['table_name'] as String,
    localId: row['local_id'] as String,
    remoteId: row['remote_id'] as String?,
    localUpdatedAt: DateTime.fromMillisecondsSinceEpoch(
      row['local_updated_at'] as int,
    ),
    remoteUpdatedAt: row['remote_updated_at'] == null
        ? null
        : DateTime.fromMillisecondsSinceEpoch(row['remote_updated_at'] as int),
    isDeleted: (row['is_deleted'] as int) == 1,
    isDirty: (row['is_dirty'] as int) == 1,
    lastError: row['last_error'] as String?,
    createdAt: DateTime.fromMillisecondsSinceEpoch(row['created_at'] as int),
    localRevision: (row['local_revision'] as int?) ?? 0,
    uploadedAt: row['uploaded_at'] == null
        ? null
        : DateTime.fromMillisecondsSinceEpoch(row['uploaded_at'] as int),
    uploadedRevision: (row['uploaded_revision'] as int?) ?? 0,
  );

  SyncOperation _mapToOperation(Map<String, dynamic> row) => SyncOperation(
    id: row['id'] as String,
    tableName: row['table_name'] as String,
    type: SyncOperationType.values[row['type'] as int],
    localId: row['local_id'] as String?,
    remoteId: row['remote_id'] as String?,
    data: row['payload'] == null
        ? null
        : Map<String, dynamic>.from(
            jsonDecode(row['payload'] as String) as Map,
          ),
    retryCount: row['retry_count'] as int,
    lastError: row['last_error'] as String?,
    notBefore: row['not_before'] == null
        ? null
        : DateTime.fromMillisecondsSinceEpoch(row['not_before'] as int),
    idempotencyKey: row['idempotency_key'] as String?,
    createdAt: DateTime.fromMillisecondsSinceEpoch(row['created_at'] as int),
  );

  Map<String, dynamic> _sanitizeRow(Map<String, dynamic> data) {
    final clean = <String, dynamic>{};
    for (final entry in data.entries) {
      if (!entry.key.startsWith('_')) {
        clean[entry.key] = _normalizeValue(entry.value);
      }
    }
    return clean;
  }

  Object? _normalizeValue(Object? value) {
    if (value is DateTime) return value.millisecondsSinceEpoch;
    if (value is bool) return value ? 1 : 0;
    if (value is Map || value is List) return jsonEncode(value);
    return value;
  }

  int _toMs(Object? value) {
    if (value is int) return value;
    if (value is num) return value.toInt();
    if (value is DateTime) return value.millisecondsSinceEpoch;
    if (value is String) {
      final asInt = int.tryParse(value);
      if (asInt != null) return asInt;
      return DateTime.parse(value).millisecondsSinceEpoch;
    }
    return DateTime.now().millisecondsSinceEpoch;
  }

  String _generateId() {
    final random = Random.secure();
    final bytes = List<int>.generate(16, (_) => random.nextInt(256));
    final hex = bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
    return '${DateTime.now().microsecondsSinceEpoch.toRadixString(36)}_$hex';
  }
}
