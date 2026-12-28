/// Web requires an explicit database factory and database path supplied by
/// the host application (for example via `sqflite_common_ffi_web`).
Future<String> defaultDatabaseDirectory() async {
  throw StateError(
    'Automatic database path resolution is unavailable on Web. '
    'Pass databaseFactory and databasePath to SQLiteLocalDatabase.',
  );
}
