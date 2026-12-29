import 'dart:async';

/// Machine-readable categories of synchronization failures.
enum SyncErrorCode {
  /// The device or remote endpoint is unreachable.
  network,

  /// Authentication credentials are missing, expired, or invalid.
  auth,

  /// Row-level security or permissions rejected the operation.
  permission,

  /// A remote request exceeded the configured `SyncConfig.syncTimeout`.
  timeout,

  /// A conflict could not be resolved automatically.
  conflict,

  /// Schema, column, or identifier validation failed.
  schema,

  /// The operation was cancelled by the application.
  cancelled,

  /// The remote write succeeded but recording it in the local database
  /// failed. The upload is queued for an idempotent local completion.
  localCommit,

  /// Any other unexpected error.
  unknown,
}

/// Structured exception carrying a [SyncErrorCode] and optional context.
class SyncError implements Exception {
  /// Creates a structured sync error.
  const SyncError(
    this.message, {
    this.code = SyncErrorCode.unknown,
    this.tableName,
    this.cause,
  });

  /// Maps a raw exception to a [SyncErrorCode].
  factory SyncError.fromObject(Object error, {String? tableName}) {
    if (error is SyncError) return error;
    final text = error.toString().toLowerCase();
    // Local/remote schema mismatches (SQLite: "no such column", "no column
    // named"; Postgres: 42703 / 42P01 / PGRST204 / "could not find ... column").
    // Kept ahead of the auth heuristic because messages such as
    // "has no column named ..." must be reported as schema, not auth.
    final isSchemaError =
        text.contains('has no column named') ||
        text.contains('no such column') ||
        text.contains('no such table') ||
        text.contains('duplicate column name') ||
        text.contains('syntax error') ||
        text.contains('42703') ||
        text.contains('42p01') ||
        text.contains('pgrst204') ||
        text.contains('could not find the') ||
        text.contains('schema cache');
    if (isSchemaError) {
      return SyncError(
        error.toString(),
        code: SyncErrorCode.schema,
        tableName: tableName,
        cause: error,
      );
    }
    final code = text.contains('timeout') || error is TimeoutException
        ? SyncErrorCode.timeout
        : text.contains('401') || text.contains('jwt') || text.contains('auth')
        ? SyncErrorCode.auth
        : text.contains('403') ||
              text.contains('42501') ||
              text.contains('permission') ||
              text.contains('rls')
        ? SyncErrorCode.permission
        : text.contains('socket') ||
              text.contains('network') ||
              text.contains('connection') ||
              text.contains('failed to host lookup')
        ? SyncErrorCode.network
        : SyncErrorCode.unknown;
    return SyncError(
      error.toString(),
      code: code,
      tableName: tableName,
      cause: error,
    );
  }

  /// Human-readable error description.
  final String message;

  /// Error category.
  final SyncErrorCode code;

  /// Table involved in the failure, when known.
  final String? tableName;

  /// Original exception or error, when available.
  final Object? cause;

  @override
  String toString() =>
      'SyncError(${code.name}${tableName == null ? '' : ', $tableName'}: '
      '$message)';
}
