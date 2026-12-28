/// Offline-first, conflict-aware synchronization between a local SQLite
/// database and a remote Supabase database for Flutter applications.
///
/// For pure-Dart workers or custom adapters without Flutter/SQLite/Supabase
/// dependencies, import `package:logixa_db_sync/core.dart`.
library;

export 'core.dart';
export 'sqlite.dart';
export 'src/controllers/sync_controller.dart';
export 'src/network/network_monitor.dart';
export 'supabase.dart';
