import 'package:logixa_db_sync/src/models/conflict.dart';
import 'package:logixa_db_sync/src/models/remote_change.dart';
import 'package:logixa_db_sync/src/models/sync_error.dart';
import 'package:logixa_db_sync/src/models/sync_table_result.dart';

/// Types of events emitted during synchronization and realtime listening.
enum SyncEventType {
  /// A synchronization pass started.
  syncStarted,

  /// A synchronization pass completed successfully.
  syncCompleted,

  /// A synchronization pass failed.
  syncFailed,

  /// Synchronization was cancelled by the caller.
  syncCancelled,

  /// Synchronization of a single table started.
  tableSyncStarted,

  /// Synchronization of a single table completed.
  tableSyncCompleted,

  /// A conflict was detected.
  conflictDetected,

  /// A conflict was resolved and applied.
  conflictResolved,

  /// The network connectivity status changed.
  connectivityChanged,

  /// An operation was added to the durable queue.
  operationQueued,

  /// A queued operation was processed successfully.
  operationProcessed,

  /// A durable RPC/business command was added to the command queue.
  commandQueued,

  /// A durable RPC/business command completed successfully.
  commandProcessed,

  /// A remote realtime change was received.
  remoteChangeReceived,

  /// Realtime subscriptions became active.
  realtimeStarted,

  /// Realtime subscriptions stopped.
  realtimeStopped,
}

/// An immutable event broadcast by the sync controller and engine.
class SyncEvent {
  /// Creates a sync event.
  const SyncEvent({
    required this.type,
    required this.timestamp,
    this.message,
    this.tableName,
    this.tableResult,
    this.conflict,
    this.remoteChange,
    this.error,
  });

  /// Event category.
  final SyncEventType type;

  /// Optional human-readable description.
  final String? message;

  /// Table associated with this event, when applicable.
  final String? tableName;

  /// Per-table result, when applicable.
  final SyncTableResult? tableResult;

  /// Conflict associated with this event, when applicable.
  final Conflict? conflict;

  /// Realtime remote change associated with this event, when applicable.
  final RemoteChange? remoteChange;

  /// Structured error associated with this event, when applicable.
  final SyncError? error;

  /// Time at which the event occurred.
  final DateTime timestamp;

  /// Converts this event into a structured key-value map suitable for
  /// `logixa_logger` context metadata.
  Map<String, Object?> toStructuredMap() => {
    'eventType': type.name,
    'timestamp': timestamp.toUtc().toIso8601String(),
    if (tableName != null) 'tableName': tableName,
    if (message != null) 'message': message,
    if (tableResult != null) ...{
      'uploaded': tableResult!.uploaded,
      'downloaded': tableResult!.downloaded,
      'deleted': tableResult!.deleted,
      'conflictsDetected': tableResult!.conflictsDetected,
      'conflictsResolved': tableResult!.conflictsResolved,
    },
    if (conflict != null) 'conflictId': conflict!.id,
    if (remoteChange != null) 'remoteChangeId': remoteChange!.recordId,
    if (error != null) ...{
      'errorCode': error!.code.name,
      'errorMessage': error!.message,
    },
  };

  @override
  String toString() =>
      'SyncEvent(type: $type, table: $tableName, message: $message, '
      'time: $timestamp)';
}
