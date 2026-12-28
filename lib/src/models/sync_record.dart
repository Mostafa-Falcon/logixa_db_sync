/// Replication mapping for a single local record.
class SyncRecord {
  /// Creates a sync mapping record.
  SyncRecord({
    required this.tableName,
    required this.localId,
    required this.localUpdatedAt,
    required this.createdAt,
    this.remoteId,
    this.remoteUpdatedAt,
    this.isDeleted = false,
    this.isDirty = false,
    this.lastError,
  });

  /// Name of the table owning the record.
  final String tableName;

  /// Primary key of the record in the local database.
  final String localId;

  /// Primary key of the record in the remote database, if uploaded.
  final String? remoteId;

  /// Timestamp of the last locally applied version.
  final DateTime localUpdatedAt;

  /// Timestamp of the last confirmed remote version.
  final DateTime? remoteUpdatedAt;

  /// Whether the local record was soft-deleted.
  final bool isDeleted;

  /// Whether the local row has unuploaded changes.
  final bool isDirty;

  /// Error from the last failed upload of this record, if any.
  final String? lastError;

  /// Creation timestamp of the mapping.
  final DateTime createdAt;

  /// Whether this record still needs to be uploaded.
  bool get needsSync => isDirty || isDeleted || remoteId == null;

  /// Returns a copy with the given fields replaced.
  SyncRecord copyWith({
    String? tableName,
    String? localId,
    String? remoteId,
    DateTime? localUpdatedAt,
    DateTime? remoteUpdatedAt,
    bool? isDeleted,
    bool? isDirty,
    String? lastError,
    DateTime? createdAt,
  }) {
    return SyncRecord(
      tableName: tableName ?? this.tableName,
      localId: localId ?? this.localId,
      remoteId: remoteId ?? this.remoteId,
      localUpdatedAt: localUpdatedAt ?? this.localUpdatedAt,
      remoteUpdatedAt: remoteUpdatedAt ?? this.remoteUpdatedAt,
      isDeleted: isDeleted ?? this.isDeleted,
      isDirty: isDirty ?? this.isDirty,
      lastError: lastError ?? this.lastError,
      createdAt: createdAt ?? this.createdAt,
    );
  }

  @override
  String toString() =>
      'SyncRecord(table: $tableName, localId: $localId, '
      'remoteId: $remoteId, isDirty: $isDirty, isDeleted: $isDeleted)';
}
