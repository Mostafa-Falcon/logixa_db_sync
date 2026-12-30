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
    this.localRevision = 0,
    this.uploadedAt,
    this.uploadedRevision = 0,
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

  /// Monotonic counter of local row edits.
  ///
  /// Every local write (`insert`, `update`, `putAll`, `softDelete`) bumps this
  /// counter by one, independently of the wall clock. The engine reads it
  /// before an upload and compares it afterwards: a row whose revision moved
  /// while the request was in flight was edited again, even when the edit
  /// landed in the same millisecond as the uploaded snapshot and `updated_at`
  /// is identical. Timestamps alone cannot tell those two writes apart, so a
  /// row edited twice within one millisecond used to be marked clean and the
  /// newer edit was lost on the next pull.
  ///
  /// `0` means "not tracked" (a mapping written before the column existed).
  final int localRevision;

  /// Timestamp of the last upload this client performed for the row.
  ///
  /// Compared with the server copy: a remote row whose `updated_at` equals
  /// [uploadedAt] is the echo of this client's own upload (servers either
  /// keep the `updated_at` that was uploaded, as Postgres does when the
  /// column is part of the payload, or overwrite it with their own clock,
  /// which then differs). [localUpdatedAt] cannot serve this purpose: it
  /// moves to the server clock when a remote row is applied, so it no longer
  /// says what this device last sent. Migrated mappings have `null`.
  final DateTime? uploadedAt;

  /// Local revision ([localRevision]) of the row at the instant its last
  /// upload was acknowledged on this device.
  ///
  /// Persisted next to the mapping so the in-flight edit guard survives a
  /// restart: a row whose [localRevision] is higher than
  /// [uploadedRevision] was written again after it was uploaded, even when
  /// both writes share the same millisecond or the wall clock moved back.
  /// `0` means "not tracked" (mapping written before the column existed).
  final int uploadedRevision;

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
    int? localRevision,
    DateTime? uploadedAt,
    int? uploadedRevision,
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
      localRevision: localRevision ?? this.localRevision,
      uploadedAt: uploadedAt ?? this.uploadedAt,
      uploadedRevision: uploadedRevision ?? this.uploadedRevision,
    );
  }

  /// Returns a copy with the upload watermark cleared.
  ///
  /// [copyWith] cannot null a field (`uploadedAt ?? this.uploadedAt`), so
  /// clearing the watermark has its own explicit method: a conflict
  /// resolution or a server-side replacement makes the old watermark
  /// describe a version that is no longer on the server.
  SyncRecord clearUploadedAt() {
    return SyncRecord(
      tableName: tableName,
      localId: localId,
      remoteId: remoteId,
      localUpdatedAt: localUpdatedAt,
      remoteUpdatedAt: remoteUpdatedAt,
      isDeleted: isDeleted,
      isDirty: isDirty,
      lastError: lastError,
      createdAt: createdAt,
      localRevision: localRevision,
    );
  }

  @override
  String toString() =>
      'SyncRecord(table: $tableName, localId: $localId, '
      'remoteId: $remoteId, isDirty: $isDirty, isDeleted: $isDeleted, '
      'localRevision: $localRevision, uploadedAt: $uploadedAt, '
      'uploadedRevision: $uploadedRevision)';
}
