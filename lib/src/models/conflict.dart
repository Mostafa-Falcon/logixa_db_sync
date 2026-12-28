/// Classification of a replication conflict between local and remote data.
enum ConflictType {
  /// The same record was updated on both sides.
  updateUpdate,

  /// The record was updated locally and deleted remotely.
  updateDelete,

  /// The record was updated remotely and deleted locally.
  deleteUpdate,
}

/// Strategy used to resolve a synchronization conflict.
enum ConflictResolution {
  /// Keep the local version and push it to the remote database.
  clientWins,

  /// Discard the local version and apply the remote version.
  serverWins,

  /// Keep the version with the most recent `updated_at` timestamp.
  lastWriteWins,

  /// Merge fields from both versions using `ConflictMerger`.
  merge,

  /// Defer the decision to the application; keep the conflict in
  /// `SyncController.pendingConflicts` until `resolveConflict` is called.
  manual,
}

/// Immutable description of a conflict detected while synchronizing a record.
class Conflict {
  /// Creates a conflict snapshot.
  const Conflict({
    required this.id,
    required this.tableName,
    required this.localId,
    required this.type,
    required this.localData,
    required this.remoteData,
    required this.detectedAt,
    required this.suggestedResolution,
    this.remoteId,
    this.localUpdatedAt,
    this.remoteUpdatedAt,
    this.isResolved = false,
    this.resolution,
  });

  /// Unique identifier for this conflict.
  final String id;

  /// Name of the affected table.
  final String tableName;

  /// Primary key of the record in the local database.
  final String localId;

  /// Primary key of the record in the remote database, when known.
  final String? remoteId;

  /// Kind of conflict.
  final ConflictType type;

  /// Local row data (excluding internal sync columns).
  final Map<String, dynamic> localData;

  /// Remote row data (excluding internal sync columns).
  final Map<String, dynamic> remoteData;

  /// Local `updated_at` timestamp, when available.
  final DateTime? localUpdatedAt;

  /// Remote `updated_at` timestamp, when available.
  final DateTime? remoteUpdatedAt;

  /// Time at which the conflict was detected.
  final DateTime detectedAt;

  /// Whether this conflict has been resolved.
  final bool isResolved;

  /// Resolution that was applied, if resolved.
  final ConflictResolution? resolution;

  /// Resolution suggested by the automatic conflict resolver.
  final ConflictResolution suggestedResolution;

  /// Returns a copy of this conflict with the given fields replaced.
  Conflict copyWith({
    String? id,
    String? tableName,
    String? localId,
    String? remoteId,
    ConflictType? type,
    Map<String, dynamic>? localData,
    Map<String, dynamic>? remoteData,
    DateTime? localUpdatedAt,
    DateTime? remoteUpdatedAt,
    DateTime? detectedAt,
    bool? isResolved,
    ConflictResolution? resolution,
    ConflictResolution? suggestedResolution,
  }) {
    return Conflict(
      id: id ?? this.id,
      tableName: tableName ?? this.tableName,
      localId: localId ?? this.localId,
      remoteId: remoteId ?? this.remoteId,
      type: type ?? this.type,
      localData: localData ?? this.localData,
      remoteData: remoteData ?? this.remoteData,
      localUpdatedAt: localUpdatedAt ?? this.localUpdatedAt,
      remoteUpdatedAt: remoteUpdatedAt ?? this.remoteUpdatedAt,
      detectedAt: detectedAt ?? this.detectedAt,
      isResolved: isResolved ?? this.isResolved,
      resolution: resolution ?? this.resolution,
      suggestedResolution: suggestedResolution ?? this.suggestedResolution,
    );
  }

  @override
  String toString() =>
      'Conflict(id: $id, table: $tableName, type: $type, '
      'resolved: $isResolved, resolution: $resolution)';
}
