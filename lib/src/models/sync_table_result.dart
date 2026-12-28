/// Counters and diagnostics for the synchronization of a single table.
class SyncTableResult {
  /// Creates an empty result for [tableName].
  SyncTableResult({
    required this.tableName,
    this.uploaded = 0,
    this.downloaded = 0,
    this.deleted = 0,
    this.conflictsDetected = 0,
    this.conflictsResolved = 0,
    List<String>? errors,
  }) : errors = errors ?? <String>[];

  /// Name of the synchronized table.
  final String tableName;

  /// Number of rows pushed to the remote database.
  int uploaded;

  /// Number of rows pulled from the remote database.
  int downloaded;

  /// Number of rows deleted on the remote database.
  int deleted;

  /// Number of conflicts observed.
  int conflictsDetected;

  /// Number of conflicts resolved.
  int conflictsResolved;

  /// Diagnostic messages for failures that occurred on this table.
  final List<String> errors;

  /// Total number of rows processed.
  int get totalProcessed => uploaded + downloaded + deleted + conflictsResolved;

  /// Whether any error was recorded for this table.
  bool get hasErrors => errors.isNotEmpty;

  @override
  String toString() =>
      'SyncTableResult(table: $tableName, uploaded: $uploaded, '
      'downloaded: $downloaded, deleted: $deleted, '
      'conflicts: $conflictsResolved, errors: ${errors.length})';
}
