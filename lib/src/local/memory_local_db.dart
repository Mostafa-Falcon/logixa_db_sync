import 'dart:math';

import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/local/sql_identifier.dart';
import 'package:logixa_db_sync/src/models/sync_operation.dart';
import 'package:logixa_db_sync/src/models/sync_record.dart';

/// In-memory [LocalDatabase] for tests, prototypes, and ephemeral caches.
class MemoryLocalDatabase
    implements BulkFetchLocalDatabase, TransactionalSyncLocalDatabase {
  /// Creates an in-memory database with the given name.
  MemoryLocalDatabase({this.databaseName = 'memory_db'});

  @override
  final String databaseName;

  final Map<String, List<Map<String, dynamic>>> _tables = {};
  final Map<String, SyncRecord> _syncRecords = {};
  final Map<String, String> _meta = {};
  final Map<String, SyncOperation> _operations = {};
  bool _open = false;

  @override
  bool get isOpen => _open;

  static String _recordKey(String table, String id) => '$table::$id';

  @override
  Future<void> open() async {
    _open = true;
  }

  @override
  Future<void> close() async {
    _open = false;
  }

  void _ensureOpen() {
    if (!_open) {
      throw StateError(
        'Database "$databaseName" is not open. Call open() first.',
      );
    }
  }

  @override
  Future<int> execute(String sql, [List<Object?>? arguments]) =>
      throw UnsupportedError(
        'Raw SQL is not supported by MemoryLocalDatabase; '
        'use SQLiteLocalDatabase for raw statements.',
      );

  @override
  Future<List<Map<String, dynamic>>> query(
    String sql, [
    List<Object?>? arguments,
  ]) => throw UnsupportedError(
    'Raw SQL is not supported by MemoryLocalDatabase; '
    'use SQLiteLocalDatabase for raw statements.',
  );

  @override
  Future<void> createTable(
    String tableName,
    List<String> columnDefinitions,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    SqlIdentifier.validateColumnDefinitions(columnDefinitions);
    _tables.putIfAbsent(table, () => []);
  }

  @override
  Future<void> dropTable(String tableName) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    _tables.remove(table);
    _syncRecords.removeWhere((key, _) => key.startsWith('$table::'));
  }

  @override
  Future<List<Map<String, dynamic>>> getAll(String tableName) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    return _rows(table).where((r) => r['deleted_at'] == null).toList();
  }

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String id, {
    bool includeDeleted = false,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    for (final row in _rows(table)) {
      if (row['id'].toString() == id &&
          (includeDeleted || row['deleted_at'] == null)) {
        return Map<String, dynamic>.from(row);
      }
    }
    return null;
  }

  @override
  Future<List<Map<String, dynamic>>> getByIds(
    String tableName,
    List<String> ids, {
    bool includeDeleted = false,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    if (ids.isEmpty) return const <Map<String, dynamic>>[];
    final wanted = ids.toSet();
    return _rows(table)
        .where(
          (r) =>
              wanted.contains(r['id'].toString()) &&
              (includeDeleted || r['deleted_at'] == null),
        )
        .map(Map<String, dynamic>.from)
        .toList();
  }

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    _ensureOpen();
    final now = DateTime.now().millisecondsSinceEpoch;
    final id = data['id']?.toString() ?? _generateId();
    final updatedAtMs = preserveTimestamps && data['updated_at'] != null
        ? _toMs(data['updated_at'])
        : now;
    final row = Map<String, dynamic>.from(data)
      ..removeWhere((key, _) => key.startsWith('_'))
      ..['id'] = id
      ..['updated_at'] = updatedAtMs
      ..['deleted_at'] = preserveTimestamps
          ? (data['deleted_at'] == null ? null : _toMs(data['deleted_at']))
          : null;
    _tables.putIfAbsent(table, () => [])
      ..removeWhere((r) => r['id'].toString() == id)
      ..add(row);
    await _markDirty(
      table,
      id,
      updatedAtMs: updatedAtMs,
      isDeleted: row['deleted_at'] != null,
    );
    return id;
  }

  /// Inserts or replaces many rows, marking each one dirty for upload.
  @override
  Future<List<String>> putAll(
    String tableName,
    List<Map<String, dynamic>> rows,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    _ensureOpen();
    if (rows.isEmpty) return const <String>[];
    final now = DateTime.now().millisecondsSinceEpoch;
    final ids = <String>[];
    final target = _tables.putIfAbsent(table, () => []);
    for (final data in rows) {
      final id = data['id']?.toString() ?? _generateId();
      final row = Map<String, dynamic>.from(data)
        ..removeWhere((key, _) => key.startsWith('_'))
        ..['id'] = id
        ..['updated_at'] = now
        ..['deleted_at'] = null;
      target
        ..removeWhere((r) => r['id'].toString() == id)
        ..add(row);
      await _markDirty(table, id, updatedAtMs: now);
      ids.add(id);
    }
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
    final rows = _rows(table);
    for (var i = 0; i < rows.length; i++) {
      if (rows[i]['id'].toString() == id && rows[i]['deleted_at'] == null) {
        final updatedAtMs = preserveTimestamps && data['updated_at'] != null
            ? _toMs(data['updated_at'])
            : now;
        final row = Map<String, dynamic>.from(data)
          ..removeWhere((key, _) => key.startsWith('_'))
          ..remove('id')
          ..remove('deleted_at')
          ..['updated_at'] = updatedAtMs;
        rows[i] = {...rows[i], ...row, 'id': id};
        await _markDirty(table, id, updatedAtMs: updatedAtMs);
        return 1;
      }
    }
    return 0;
  }

  @override
  Future<int> softDelete(String tableName, String id) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final now = DateTime.now().millisecondsSinceEpoch;
    final rows = _rows(table);
    for (var i = 0; i < rows.length; i++) {
      if (rows[i]['id'].toString() == id && rows[i]['deleted_at'] == null) {
        rows[i]['deleted_at'] = now;
        rows[i]['updated_at'] = now;
        await _markDirty(table, id, updatedAtMs: now, isDeleted: true);
        return 1;
      }
    }
    return 0;
  }

  @override
  Future<int> hardDelete(String tableName, String id) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final rows = _rows(table);
    final before = rows.length;
    rows.removeWhere((r) => r['id'].toString() == id);
    _syncRecords.remove(_recordKey(table, id));
    return before - rows.length;
  }

  @override
  Future<List<Map<String, dynamic>>> getChangedSince(
    String tableName,
    DateTime since,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final ms = since.millisecondsSinceEpoch;
    return _rows(table)
        .where((r) => r['deleted_at'] == null && _toMs(r['updated_at']) > ms)
        .toList();
  }

  @override
  Future<List<Map<String, dynamic>>> getDeletedSince(
    String tableName,
    DateTime since,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final ms = since.millisecondsSinceEpoch;
    return _rows(table)
        .where((r) => r['deleted_at'] != null && _toMs(r['deleted_at']) > ms)
        .toList();
  }

  @override
  Future<SyncRecord?> getSyncRecord(String tableName, String localId) async =>
      _syncRecords[_recordKey(
        SqlIdentifier.validate(tableName, label: 'tableName'),
        localId,
      )];

  @override
  Future<SyncRecord?> getSyncRecordByRemoteId(
    String tableName,
    String remoteId,
  ) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    for (final record in _syncRecords.values) {
      if (record.tableName == table && record.remoteId == remoteId) {
        return record;
      }
    }
    return null;
  }

  @override
  Future<void> saveSyncRecord(SyncRecord record) async {
    _syncRecords[_recordKey(record.tableName, record.localId)] = record;
  }

  @override
  Future<void> deleteSyncRecord(String tableName, String localId) async {
    _syncRecords.remove(
      _recordKey(
        SqlIdentifier.validate(tableName, label: 'tableName'),
        localId,
      ),
    );
  }

  @override
  Future<List<SyncRecord>> getAllSyncRecords(String tableName) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    return _syncRecords.values.where((r) => r.tableName == table).toList();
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
    final clean = Map<String, dynamic>.from(row)
      ..removeWhere((key, _) => key.startsWith('_'))
      ..['id'] = id
      ..['updated_at'] = updatedAt
      ..['deleted_at'] = row['deleted_at'] == null
          ? null
          : _toMs(row['deleted_at']);
    _tables.putIfAbsent(table, () => [])
      ..removeWhere((r) => r['id'].toString() == id)
      ..add(clean);
    _syncRecords[_recordKey(table, id)] =
        mapping?.copyWith(
          localUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
          remoteUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
          isDirty: false,
          isDeleted: clean['deleted_at'] != null,
        ) ??
        SyncRecord(
          tableName: table,
          localId: id,
          remoteId: id,
          localUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
          remoteUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAt),
          isDeleted: clean['deleted_at'] != null,
          createdAt: DateTime.fromMillisecondsSinceEpoch(now),
        );
  }

  @override
  Future<int> clearTable(String tableName) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final rows = _rows(table);
    final count = rows.length;
    rows.clear();
    _syncRecords.removeWhere((key, _) => key.startsWith('$table::'));
    return count;
  }

  @override
  Future<String?> getMeta(String key) async => _meta[key];

  @override
  Future<void> setMeta(String key, String value) async {
    _meta[key] = value;
  }

  @override
  Future<void> removeMeta(String key) async {
    _meta.remove(key);
  }

  @override
  Future<List<SyncOperation>> loadOperations() async {
    final ops = _operations.values.toList()
      ..sort((a, b) => a.createdAt.compareTo(b.createdAt));
    return ops;
  }

  @override
  Future<void> saveOperation(SyncOperation operation) async {
    _operations[operation.id] = operation;
  }

  @override
  Future<void> deleteOperation(String id) async {
    _operations.remove(id);
  }

  /// Atomically stores [mapping] and drops queued operation [operationId].
  ///
  /// The in-memory maps are mutated in one synchronous step, so no observer
  /// can see the mapping without the deletion or the other way round.
  @override
  Future<void> saveSyncRecordAndDeleteOperation(
    SyncRecord mapping,
    String operationId,
  ) async {
    final table = SqlIdentifier.validate(mapping.tableName, label: 'tableName');
    _syncRecords[_recordKey(table, mapping.localId)] = mapping;
    _operations.remove(operationId);
  }

  Future<void> _markDirty(
    String table,
    String id, {
    required int updatedAtMs,
    bool isDeleted = false,
  }) async {
    final key = _recordKey(table, id);
    final now = DateTime.now();
    final existing = _syncRecords[key];
    _syncRecords[key] = existing == null
        ? SyncRecord(
            tableName: table,
            localId: id,
            localUpdatedAt: DateTime.fromMillisecondsSinceEpoch(updatedAtMs),
            isDirty: true,
            isDeleted: isDeleted,
            createdAt: now,
            localRevision: 1,
          )
        : existing.copyWith(
            isDirty: true,
            isDeleted: isDeleted,
            // Mirror SQLiteLocalDatabase: every local write bumps the
            // monotonic revision, so the in-flight edit guard sees edits that
            // share the uploaded row's millisecond.
            localRevision: existing.localRevision + 1,
          );
  }

  List<Map<String, dynamic>> _rows(String table) {
    if (!_open) {
      throw StateError(
        'Database "$databaseName" is not open. Call open() first.',
      );
    }
    return _tables.putIfAbsent(table, () => []);
  }

  int _toMs(Object? value) {
    if (value is int) return value;
    if (value is num) return value.toInt();
    if (value is DateTime) return value.millisecondsSinceEpoch;
    if (value is String) {
      final asInt = int.tryParse(value);
      return asInt ?? DateTime.parse(value).millisecondsSinceEpoch;
    }
    return DateTime.now().millisecondsSinceEpoch;
  }

  String _generateId() {
    final random = Random.secure();
    final hex = List<int>.generate(
      16,
      (_) => random.nextInt(256),
    ).map((b) => b.toRadixString(16).padLeft(2, '0')).join();
    return '${DateTime.now().microsecondsSinceEpoch.toRadixString(36)}_$hex';
  }
}
