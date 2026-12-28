import 'package:logixa_db_sync/src/local/local_database.dart';

/// Detects locally modified rows eligible for upload.
///
/// Change detection is based on persisted dirty flags rather than
/// wall-clock timestamps, which avoids missing edits caused by clock skew.
class ChangeTracker {
  /// Creates a tracker backed by the given local database.
  ChangeTracker(this._localDb);

  final LocalDatabase _localDb;

  /// Returns all dirty rows of [tableName] awaiting upload.
  ///
  /// Each returned map includes `_is_deleted` to distinguish soft-deleted rows.
  /// The optional [lastSyncTime] parameter is retained for API compatibility;
  /// dirty flags are authoritative.
  Future<List<Map<String, dynamic>>> getPendingChanges(
    String tableName, [
    DateTime? lastSyncTime,
  ]) async {
    final records = await _localDb.getAllSyncRecords(tableName);
    final dirty = records.where((r) => r.needsSync).toList();
    if (dirty.isEmpty) return <Map<String, dynamic>>[];

    // Bulk path: one (or a few) batched queries instead of N per-row lookups.
    // This turns change enumeration from O(N) round-trips into O(1).
    final db = _localDb;
    final rowsById = <String, Map<String, dynamic>>{};
    if (db is BulkFetchLocalDatabase) {
      final ids = [for (final record in dirty) record.localId];
      final rows = await db.getByIds(tableName, ids, includeDeleted: true);
      for (final row in rows) {
        rowsById[row['id'].toString()] = row;
      }
    }

    final pending = <Map<String, dynamic>>[];
    for (final record in dirty) {
      final row = db is BulkFetchLocalDatabase
          ? rowsById[record.localId]
          : await db.getById(tableName, record.localId, includeDeleted: true);
      if (row == null) {
        if (record.isDeleted) {
          pending.add({
            'id': record.localId,
            '_is_deleted': true,
            'updated_at': record.localUpdatedAt.millisecondsSinceEpoch,
          });
        }
        continue;
      }
      final mapped = Map<String, dynamic>.from(row)
        ..['_is_deleted'] = row['deleted_at'] != null;
      pending.add(mapped);
    }
    return pending;
  }

  /// Whether [tableName] has any rows awaiting upload.
  Future<bool> hasPendingChanges(String tableName) async {
    final records = await _localDb.getAllSyncRecords(tableName);
    return records.any((r) => r.needsSync);
  }

  /// Counts pending changes per table in [tableNames].
  Future<Map<String, int>> countPendingChanges(
    Iterable<String> tableNames,
  ) async {
    final counts = <String, int>{};
    for (final table in tableNames) {
      final records = await _localDb.getAllSyncRecords(table);
      counts[table] = records.where((r) => r.needsSync).length;
    }
    return counts;
  }
}
