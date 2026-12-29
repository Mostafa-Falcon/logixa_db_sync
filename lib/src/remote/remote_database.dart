import 'package:logixa_db_sync/src/models/conflict.dart';
import 'package:logixa_db_sync/src/models/remote_change.dart';

/// Contract for the remote (cloud) side of synchronization.
abstract interface class RemoteDatabase {
  /// Whether the remote client is currently connected.
  bool get isConnected;

  /// Establishes or validates the remote connection.
  Future<void> connect();

  /// Closes active realtime subscriptions and disconnects.
  Future<void> disconnect();

  /// Fetches a page of rows changed after [since], ordered by
  /// [remoteRowChangeTime] (the later of `updated_at` and `deleted_at`), then
  /// `id`.
  ///
  /// Prefer [KeysetRemoteDatabase.getChangesAfter] when the remote supports
  /// it: offset pagination can skip rows when another client writes while the
  /// pages are being read.
  Future<List<Map<String, dynamic>>> getChangesSince(
    String tableName,
    DateTime since, {
    required int limit,
    int offset = 0,
    List<String>? columns,
  });

  /// Inserts a row and returns its remote primary key.
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  });

  /// Updates a row by its remote primary key and returns affected row count.
  Future<int> update(
    String tableName,
    String remoteId,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  });

  /// Deletes a row by its remote primary key and returns affected row count.
  Future<int> delete(String tableName, String remoteId);

  /// Fetches a single row by remote primary key, or null when absent.
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String remoteId, {
    List<String>? columns,
  });

  /// Detects whether [localData] conflicts with the remote version.
  Future<Conflict?> detectConflict(
    String tableName,
    String localId,
    Map<String, dynamic> localData, {
    DateTime? localUpdatedAt,
    String? remoteId,
  });

  /// Subscribes to row-level realtime changes for [tables].
  Stream<RemoteChange> subscribeToChanges(
    Iterable<String> tables, {
    String? channelName,
  });

  /// Cancels a realtime subscription identified by [channelName].
  Future<void> unsubscribe(String channelName);

  /// Releases all resources owned by this remote adapter.
  Future<void> dispose();
}

/// Effective change timestamp of a sync row: the later of `updated_at` and
/// `deleted_at` (a soft delete can land after the last edit, or a tombstone
/// can be cleared without bumping `updated_at`).
///
/// This is the single ordering key shared by every pull implementation
/// (`SupabaseRemote`, `SyncEngine._rowChangeTime`, and any custom
/// [KeysetRemoteDatabase]), so the keyset cursor and the remote page order can
/// never disagree.
///
/// Accepts epoch milliseconds (`num` or numeric string), ISO-8601 strings and
/// [DateTime] values. Returns `null` when neither column is set.
DateTime? remoteRowChangeTime(Map<String, dynamic> row) {
  final updated = _parseChangeTimestamp(row['updated_at']);
  final deleted = _parseChangeTimestamp(row['deleted_at']);
  if (updated == null) return deleted;
  if (deleted == null) return updated;
  return deleted.isAfter(updated) ? deleted : updated;
}

DateTime? _parseChangeTimestamp(Object? value) {
  if (value == null) return null;
  if (value is DateTime) return value;
  if (value is num) {
    return DateTime.fromMillisecondsSinceEpoch(value.toInt(), isUtc: true);
  }
  final text = value.toString();
  final ms = int.tryParse(text);
  if (ms != null) {
    return DateTime.fromMillisecondsSinceEpoch(ms, isUtc: true);
  }
  return DateTime.tryParse(text)?.toUtc();
}

/// Optional [RemoteDatabase] capability providing deterministic keyset
/// pagination `(change time, id)` instead of offset pagination.
///
/// The change time is [remoteRowChangeTime] (`max(updated_at, deleted_at)`),
/// the same value the engine advances its cursor with.
// Retained as a focused capability mixin/interface.
// ignore: one_member_abstracts
abstract interface class KeysetRemoteDatabase implements RemoteDatabase {
  /// Fetches rows strictly after the keyset position `(since, afterId)`,
  /// ordered by change time (`max(updated_at, deleted_at)`) `ASC`, then
  /// `id ASC`.
  ///
  /// A row is returned when its change time is later than [since], or equal
  /// to [since] and its `id` is greater than [afterId] (when [afterId] is
  /// non-null).
  Future<List<Map<String, dynamic>>> getChangesAfter(
    String tableName,
    DateTime since, {
    required int limit,
    String? afterId,
    List<String>? columns,
  });
}

/// Optional [RemoteDatabase] capability for batch multi-row upserts.
// Retained as a focused capability interface.
// ignore: one_member_abstracts
abstract interface class BatchRemoteDatabase implements RemoteDatabase {
  /// Upserts [rows] into [tableName] and returns the persisted remote IDs
  /// in matching order.
  Future<List<String>> upsertBatch(
    String tableName,
    List<Map<String, dynamic>> rows,
  );
}

/// Optional [RemoteDatabase] capability for executing server-side RPCs.
// Retained as a focused capability interface.
// ignore: one_member_abstracts
abstract interface class RpcRemoteDatabase implements RemoteDatabase {
  /// Executes a remote procedure or server command named [functionName].
  Future<dynamic> executeRpc(
    String functionName, {
    Map<String, dynamic>? params,
  });
}
