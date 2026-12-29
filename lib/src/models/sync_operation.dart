import 'package:meta/meta.dart';

/// Type of a queued remote operation.
enum SyncOperationType {
  /// Insert a new row on the remote database.
  insert,

  /// Update an existing row on the remote database.
  update,

  /// Delete a row on the remote database.
  delete,
}

/// A durable, retryable remote operation waiting in the sync queue.
@immutable
class SyncOperation {
  /// Creates a queued operation.
  const SyncOperation({
    required this.id,
    required this.tableName,
    required this.type,
    required this.createdAt,
    this.data,
    this.localId,
    this.remoteId,
    this.retryCount = 0,
    this.lastError,
    this.notBefore,
    this.idempotencyKey,
  });

  /// Unique identifier of the operation.
  final String id;

  /// Target table name.
  final String tableName;

  /// Remote operation type.
  final SyncOperationType type;

  /// Row payload for insert and update operations.
  final Map<String, dynamic>? data;

  /// Local primary key, when available.
  final String? localId;

  /// Remote primary key for update and delete operations.
  final String? remoteId;

  /// Creation timestamp.
  final DateTime createdAt;

  /// Number of failed attempts so far.
  final int retryCount;

  /// Error message from the most recent failed attempt.
  final String? lastError;

  /// Earliest time at which the operation may be retried.
  final DateTime? notBefore;

  /// Stable key used by the remote adapter to make retries idempotent.
  final String? idempotencyKey;

  /// Whether the operation is eligible for retry at [now].
  bool canRetryAt(DateTime now) =>
      notBefore == null || !now.isBefore(notBefore!);

  /// Returns a copy with the given fields replaced.
  ///
  /// Pass [clearNotBefore] to drop the retry window: `notBefore: null` keeps
  /// the previous timestamp (null means "keep"), so clearing it needs an
  /// explicit flag rather than an ambiguous null.
  SyncOperation copyWith({
    String? id,
    String? tableName,
    SyncOperationType? type,
    Map<String, dynamic>? data,
    String? localId,
    String? remoteId,
    DateTime? createdAt,
    int? retryCount,
    String? lastError,
    DateTime? notBefore,
    bool clearNotBefore = false,
    String? idempotencyKey,
  }) {
    return SyncOperation(
      id: id ?? this.id,
      tableName: tableName ?? this.tableName,
      type: type ?? this.type,
      data: data ?? this.data,
      localId: localId ?? this.localId,
      remoteId: remoteId ?? this.remoteId,
      createdAt: createdAt ?? this.createdAt,
      retryCount: retryCount ?? this.retryCount,
      lastError: lastError ?? this.lastError,
      notBefore: clearNotBefore ? null : notBefore ?? this.notBefore,
      idempotencyKey: idempotencyKey ?? this.idempotencyKey,
    );
  }

  @override
  bool operator ==(Object other) =>
      identical(this, other) ||
      other is SyncOperation &&
          runtimeType == other.runtimeType &&
          id == other.id &&
          tableName == other.tableName &&
          type == other.type &&
          retryCount == other.retryCount;

  @override
  int get hashCode => Object.hash(id, tableName, type, retryCount);

  @override
  String toString() =>
      'SyncOperation(id: $id, table: $tableName, type: $type, '
      'retryCount: $retryCount)';
}
