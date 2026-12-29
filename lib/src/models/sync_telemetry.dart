import 'package:logixa_db_sync/src/models/sync_error.dart';
import 'package:logixa_db_sync/src/models/sync_event.dart';
import 'package:meta/meta.dart';

/// Kind of lifecycle notification reported by [LxSyncEvent].
enum LxSyncEventKind {
  /// A synchronization pass or table sync started.
  started,

  /// A synchronization pass or table sync completed successfully.
  completed,

  /// A synchronization pass or table sync failed.
  failed,

  /// A synchronization pass was cancelled.
  cancelled,

  /// A conflict was detected or resolved.
  conflict,

  /// Connectivity, queue, command or realtime lifecycle activity.
  lifecycle,
}

/// Immutable telemetry event emitted by `logixa_db_sync`.
///
/// The event carries plain data only — no logging package is imported — so
/// hosts can forward it to `logixa_logger`, analytics, or a crash reporter
/// through [SyncTelemetry.onEvent].
@immutable
class LxSyncEvent {
  /// Creates a sync telemetry event.
  const LxSyncEvent({
    required this.kind,
    required this.name,
    required this.timestamp,
    this.tableName,
    this.error,
    this.context = const <String, Object?>{},
  });

  /// Coarse event category.
  final LxSyncEventKind kind;

  /// Stable event name (for example `LxDBSync.syncCompleted`).
  final String name;

  /// UTC time at which the event was created.
  final DateTime timestamp;

  /// Table associated with this event, when applicable.
  final String? tableName;

  /// Structured error associated with this event, when applicable.
  final SyncError? error;

  /// Structured metadata such as batch size, retry count or conflict id.
  final Map<String, Object?> context;

  /// Converts this event into a structured map suitable for
  /// `logixa_logger` context payloads.
  Map<String, Object?> toStructuredMap() => <String, Object?>{
    'eventType': name,
    'kind': kind.name,
    'timestamp': timestamp.toUtc().toIso8601String(),
    if (tableName != null) 'tableName': tableName,
    if (error != null) ...<String, Object?>{
      'errorCode': error!.code.name,
      'errorMessage': error!.message,
    },
    ...context,
  };

  @override
  String toString() =>
      'LxSyncEvent(kind: ${kind.name}, name: $name, table: $tableName, '
      'time: ${timestamp.toUtc().toIso8601String()})';
}

/// Callback signature used by [SyncTelemetry.onEvent].
typedef LxSyncEventSink = void Function(LxSyncEvent event);

/// Global, opt-in telemetry hook for `logixa_db_sync`.
///
/// When [onEvent] is `null` no events are allocated and the sync engine pays
/// nothing for observability.
abstract final class SyncTelemetry {
  /// Optional sink receiving every emitted [LxSyncEvent].
  ///
  /// A sink that throws is isolated so a broken telemetry adapter can never
  /// interrupt a synchronization pass.
  static LxSyncEventSink? onEvent;

  /// Emits [event] to the active sink, swallowing adapter failures.
  static void emit(LxSyncEvent event) {
    final sink = onEvent;
    if (sink == null) return;
    try {
      sink(event);
    } on Object {
      // Telemetry must never break synchronization.
    }
  }

  /// Maps a raw [SyncEvent] into an [LxSyncEvent] with a stable name.
  static LxSyncEvent fromSyncEvent(SyncEvent event) {
    final name = switch (event.type) {
      SyncEventType.syncStarted => 'LxDBSync.syncStarted',
      SyncEventType.syncCompleted => 'LxDBSync.syncCompleted',
      SyncEventType.syncFailed => 'LxDBSync.syncFailed',
      SyncEventType.syncCancelled => 'LxDBSync.syncCancelled',
      SyncEventType.tableSyncStarted => 'LxDBSync.tableSyncStarted',
      SyncEventType.tableSyncCompleted => 'LxDBSync.tableSyncCompleted',
      SyncEventType.conflictDetected => 'LxDBSync.conflictDetected',
      SyncEventType.conflictResolved => 'LxDBSync.conflictResolved',
      SyncEventType.connectivityChanged => 'LxDBSync.connectivityChanged',
      SyncEventType.operationQueued => 'LxDBSync.operationQueued',
      SyncEventType.operationProcessed => 'LxDBSync.operationProcessed',
      SyncEventType.commandQueued => 'LxDBSync.commandQueued',
      SyncEventType.commandProcessed => 'LxDBSync.commandProcessed',
      SyncEventType.remoteChangeReceived => 'LxDBSync.remoteChangeReceived',
      SyncEventType.realtimeStarted => 'LxDBSync.realtimeStarted',
      SyncEventType.realtimeStopped => 'LxDBSync.realtimeStopped',
    };
    final kind = switch (event.type) {
      SyncEventType.syncStarted ||
      SyncEventType.tableSyncStarted => LxSyncEventKind.started,
      SyncEventType.syncCompleted ||
      SyncEventType.tableSyncCompleted => LxSyncEventKind.completed,
      SyncEventType.syncFailed => LxSyncEventKind.failed,
      SyncEventType.syncCancelled => LxSyncEventKind.cancelled,
      SyncEventType.conflictDetected ||
      SyncEventType.conflictResolved => LxSyncEventKind.conflict,
      _ => LxSyncEventKind.lifecycle,
    };
    return LxSyncEvent(
      kind: kind,
      name: name,
      timestamp: event.timestamp,
      tableName: event.tableName,
      error: event.error,
      // Drop the raw `eventType` key so the flattened payload keeps `name`
      // as the single authoritative event identifier.
      context: event.toStructuredMap()..remove('eventType'),
    );
  }
}
