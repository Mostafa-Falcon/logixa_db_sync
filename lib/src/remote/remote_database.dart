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

  /// Fetches a page of rows changed after [since], ordered by `updated_at`.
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

/// Optional [RemoteDatabase] capability providing deterministic keyset
/// pagination `(updated_at, id)` instead of offset pagination.
// Retained as a focused capability mixin/interface.
// ignore: one_member_abstracts
abstract interface class KeysetRemoteDatabase implements RemoteDatabase {
  /// Fetches rows strictly after `(since, afterId)` ordered by
  /// `updated_at ASC, id ASC`.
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
