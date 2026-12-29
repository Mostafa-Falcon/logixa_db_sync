import 'package:logixa_db_sync/src/models/sync_operation.dart';
import 'package:logixa_db_sync/src/models/sync_record.dart';

/// Storage contract for the local side of synchronization.
///
/// Implementations may use sqflite, Drift, or an in-memory store. All methods
/// that write user rows are responsible for marking the corresponding
/// [SyncRecord] as dirty so the engine can detect pending changes.
abstract interface class LocalDatabase {
  /// Name identifying this database.
  String get databaseName;

  /// Opens the database connection.
  Future<void> open();

  /// Closes the database connection.
  Future<void> close();

  /// Whether the database is currently open.
  bool get isOpen;

  /// Executes a non-SELECT statement and returns the number of affected rows.
  Future<int> execute(String sql, [List<Object?>? arguments]);

  /// Executes a SELECT statement.
  Future<List<Map<String, dynamic>>> query(
    String sql, [
    List<Object?>? arguments,
  ]);

  /// Creates a sync-enabled table with `id`, `updated_at` and `deleted_at`.
  Future<void> createTable(String tableName, List<String> columnDefinitions);

  /// Drops a user table and its sync indexes.
  Future<void> dropTable(String tableName);

  /// Returns all non-deleted rows of [tableName].
  Future<List<Map<String, dynamic>>> getAll(String tableName);

  /// Returns a single row by primary key, optionally including soft-deleted rows.
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String id, {
    bool includeDeleted = false,
  });

  /// Inserts a row and returns its primary key.
  ///
  /// When [preserveTimestamps] is true, `updated_at` and `deleted_at` supplied
  /// in [data] are retained; otherwise `updated_at` is set to now.
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  });

  /// Inserts or replaces many rows of [tableName] efficiently.
  ///
  /// Implementations should batch the work inside a single transaction and
  /// mark every row dirty for upload. Returns the row ids in input order.
  Future<List<String>> putAll(
    String tableName,
    List<Map<String, dynamic>> rows,
  );

  /// Updates a row by primary key and returns the number of affected rows.
  Future<int> update(
    String tableName,
    String id,
    Map<String, dynamic> data, {
    bool preserveTimestamps = false,
  });

  /// Soft-deletes a row by setting `deleted_at` and updating `updated_at`.
  Future<int> softDelete(String tableName, String id);

  /// Permanently deletes a row and its sync mapping.
  Future<int> hardDelete(String tableName, String id);

  /// Returns non-deleted rows updated strictly after [since].
  Future<List<Map<String, dynamic>>> getChangedSince(
    String tableName,
    DateTime since,
  );

  /// Returns soft-deleted rows deleted strictly after [since].
  Future<List<Map<String, dynamic>>> getDeletedSince(
    String tableName,
    DateTime since,
  );

  /// Looks up a sync mapping by local primary key.
  Future<SyncRecord?> getSyncRecord(String tableName, String localId);

  /// Looks up a sync mapping by remote primary key.
  Future<SyncRecord?> getSyncRecordByRemoteId(
    String tableName,
    String remoteId,
  );

  /// Inserts or replaces a sync mapping.
  Future<void> saveSyncRecord(SyncRecord record);

  /// Removes a sync mapping.
  Future<void> deleteSyncRecord(String tableName, String localId);

  /// Returns every sync mapping for [tableName].
  Future<List<SyncRecord>> getAllSyncRecords(String tableName);

  /// Atomically applies a row received from the remote database, preserving
  /// its timestamps and marking the mapping clean.
  Future<void> applyRemoteRecord(
    String tableName,
    Map<String, dynamic> row, {
    SyncRecord? mapping,
  });

  /// Removes all rows and sync mappings from [tableName].
  Future<int> clearTable(String tableName);

  /// Reads a persisted metadata value.
  Future<String?> getMeta(String key);

  /// Writes a persisted metadata value.
  Future<void> setMeta(String key, String value);

  /// Deletes a persisted metadata value.
  Future<void> removeMeta(String key);

  /// Loads all durable queued operations ordered by creation time.
  Future<List<SyncOperation>> loadOperations();

  /// Inserts or replaces a durable queued operation.
  Future<void> saveOperation(SyncOperation operation);

  /// Deletes a durable queued operation by id.
  Future<void> deleteOperation(String id);
}

/// Optional [LocalDatabase] capability for fetching many rows by primary key in
/// a single query, avoiding N+1 per-row lookups during change enumeration.
// Optional capability interface, intentionally focused.
// ignore: one_member_abstracts
abstract interface class BulkFetchLocalDatabase implements LocalDatabase {
  /// Returns every row whose `id` is in [ids], including soft-deleted rows.
  ///
  /// Rows that do not exist are simply absent from the result. Implementations
  /// should fetch in batches (for example `WHERE id IN (?, ?, ...)`) to keep
  /// the number of round-trips independent of the row count.
  Future<List<Map<String, dynamic>>> getByIds(
    String tableName,
    List<String> ids, {
    bool includeDeleted = false,
  });
}

/// Optional [LocalDatabase] capability for committing a sync mapping and the
/// removal of a queued operation in a single atomic unit.
///
/// The engine uses this when a queued operation has been delivered and the
/// local mapping has to be marked clean in the same commit that drops the
/// operation. Without the capability the engine falls back to two writes and
/// compensates if the second one fails; see `SyncQueue.removeOperation`.
///
/// `SQLiteLocalDatabase` and `MemoryLocalDatabase` implement this interface.
// Optional capability interface, intentionally focused.
// ignore: one_member_abstracts
abstract interface class TransactionalSyncLocalDatabase
    implements LocalDatabase {
  /// Atomically upserts [mapping] and deletes the queued operation [operationId]
  /// in a single transaction.
  ///
  /// Either both writes become durable or neither does, so a crash can never
  /// leave an operation that was already applied on the server without its
  /// clean mapping, nor a clean mapping next to an operation that is still
  /// pending.
  Future<void> saveSyncRecordAndDeleteOperation(
    SyncRecord mapping,
    String operationId,
  );
}
