import 'package:logixa_db_sync/src/models/sync_error.dart';
import 'package:logixa_db_sync/src/models/sync_statistics.dart';
import 'package:logixa_db_sync/src/models/sync_status.dart';

/// Overall health classification of a synchronization client.
enum SyncHealthLevel {
  /// Everything is in sync and online.
  healthy,

  /// A transient issue exists (offline, pending retries, or queued commands).
  degraded,

  /// Attention is required (conflicts or fatal errors).
  actionRequired,
}

/// Human- and machine-readable summary of the synchronization state.
///
/// Built from a [SyncStatistics] snapshot by [SyncHealthReport.from].
/// Applications can use it to drive a single status widget, a health
/// endpoint, or telemetry without re-deriving rules in every screen.
class SyncHealthReport {
  /// Creates a health report.
  const SyncHealthReport({
    required this.level,
    required this.headline,
    required this.details,
    required this.totalPending,
    required this.hasRecentError,
    this.lastError,
  });

  /// Derives a report from [stats].
  ///
  /// [now] is injectable so callers can test staleness deterministically;
  /// [staleAfter] is the age of the last successful sync after which the
  /// report warns that data may be out of date. Pass [lastError] when the
  /// controller recorded a fatal error (auth, permission, schema) so the
  /// report escalates to [SyncHealthLevel.actionRequired].
  factory SyncHealthReport.from(
    SyncStatistics stats, {
    DateTime? now,
    Duration staleAfter = const Duration(hours: 24),
    SyncError? lastError,
  }) {
    final current = now ?? DateTime.now();
    final totalPending = stats.pendingByTable.values.fold<int>(
      0,
      (sum, count) => sum + count,
    );
    final lastSync = stats.lastSyncTime;
    final isStale =
        lastSync != null && current.difference(lastSync) > staleAfter;
    final isFatal = lastError != null && _fatalCodes.contains(lastError.code);
    final details = <String>[];

    if (!stats.isOnline) {
      details.add('Device is offline');
    }
    if (isFatal) {
      details.add('Last error: ${lastError.message} (${lastError.code.name})');
    }
    if (stats.queueLength > 0) {
      details.add('${stats.queueLength} queued operation(s) awaiting retry');
    }
    if (stats.pendingCommands > 0) {
      details.add('${stats.pendingCommands} queued command(s) awaiting run');
    }
    if (totalPending > 0) {
      details.add('$totalPending local change(s) pending upload');
    }
    if (stats.pendingConflicts > 0) {
      details.add(
        '${stats.pendingConflicts} conflict(s) awaiting manual resolution',
      );
    }
    if (isStale) {
      details.add('Last successful sync is older than ${staleAfter.inHours}h');
    }
    if (stats.nextRetryAt != null) {
      details.add(
        'Next retry scheduled at ${stats.nextRetryAt!.toIso8601String()}',
      );
    }

    final level = _levelFor(stats, totalPending, isFatal, isStale);
    final headline = switch (level) {
      SyncHealthLevel.healthy => 'All data is synchronized',
      SyncHealthLevel.degraded =>
        isStale ? 'Synchronization is behind' : 'Synchronization is degraded',
      SyncHealthLevel.actionRequired =>
        isFatal
            ? 'Synchronization needs attention'
            : 'Conflicts need your attention',
    };

    return SyncHealthReport(
      level: level,
      headline: headline,
      details: List.unmodifiable(details),
      totalPending: totalPending,
      hasRecentError: stats.status == SyncStatus.error,
      lastError: lastError,
    );
  }

  static const Set<SyncErrorCode> _fatalCodes = {
    SyncErrorCode.auth,
    SyncErrorCode.permission,
    SyncErrorCode.schema,
  };

  /// Overall classification.
  final SyncHealthLevel level;

  /// Short user-facing summary for banners or cards.
  final String headline;

  /// Fine-grained explanations of every contributing condition.
  final List<String> details;

  /// Total number of locally dirty rows across all tables.
  final int totalPending;

  /// Whether the last pass ended in an error status.
  final bool hasRecentError;

  /// The most recent fatal error, when known.
  final SyncError? lastError;

  /// Whether the client is healthy.
  bool get isHealthy => level == SyncHealthLevel.healthy;

  /// Whether a manual user action is required.
  bool get needsAction => level == SyncHealthLevel.actionRequired;

  static SyncHealthLevel _levelFor(
    SyncStatistics stats,
    int totalPending,
    bool isFatal,
    bool isStale,
  ) {
    if (stats.pendingConflicts > 0 || isFatal) {
      return SyncHealthLevel.actionRequired;
    }
    if (!stats.isOnline ||
        stats.status == SyncStatus.offline ||
        stats.status == SyncStatus.error ||
        stats.queueLength > 0 ||
        stats.pendingCommands > 0 ||
        totalPending > 0 ||
        isStale) {
      return SyncHealthLevel.degraded;
    }
    return SyncHealthLevel.healthy;
  }

  @override
  String toString() =>
      'SyncHealthReport(${level.name}: $headline, pending: $totalPending)';
}
