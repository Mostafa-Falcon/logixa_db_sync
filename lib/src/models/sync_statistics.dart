import 'package:logixa_db_sync/src/models/sync_status.dart';

/// Point-in-time diagnostics for a `SyncController` instance.
class SyncStatistics {
  /// Creates a statistics snapshot.
  const SyncStatistics({
    required this.status,
    required this.isOnline,
    required this.isRealtimeActive,
    required this.lastSyncTime,
    required this.pendingByTable,
    required this.queueLength,
    required this.tableCursors,
    required this.pendingConflicts,
    this.pendingCommands = 0,
    this.nextRetryAt,
  });

  /// Current sync status.
  final SyncStatus status;

  /// Whether the network monitor reports connectivity.
  final bool isOnline;

  /// Whether realtime subscriptions are active.
  final bool isRealtimeActive;

  /// Timestamp of the last successful full sync.
  final DateTime? lastSyncTime;

  /// Number of locally dirty rows per table.
  final Map<String, int> pendingByTable;

  /// Number of durable queued operations.
  final int queueLength;

  /// Last applied remote cursor per table.
  final Map<String, DateTime> tableCursors;

  /// Number of conflicts awaiting manual resolution.
  final int pendingConflicts;

  /// Number of queued RPC/business commands awaiting execution.
  final int pendingCommands;

  /// Earliest scheduled retry time for deferred queue entries.
  final DateTime? nextRetryAt;

  @override
  String toString() =>
      'SyncStatistics(status: $status, online: $isOnline, '
      'realtime: $isRealtimeActive, queue: $queueLength, '
      'pending: $pendingByTable)';
}
