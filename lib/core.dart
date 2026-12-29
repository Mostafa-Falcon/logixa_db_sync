/// Pure Dart offline-first synchronization core (zero Flutter, SQLite, or
/// Supabase dependencies).
///
/// Use this entrypoint in Dart CLI workers, servers, background isolates, or
/// tests with custom `LocalDatabase` and `RemoteDatabase` implementations.
library;

export 'src/adapters/crypto_adapter.dart';
export 'src/adapters/document_cache.dart';
export 'src/adapters/storage_adapter.dart';
export 'src/config/sync_config.dart';
export 'src/local/change_tracker.dart';
export 'src/local/local_database.dart';
export 'src/local/memory_local_db.dart';
export 'src/local/sql_identifier.dart';
export 'src/models/conflict.dart';
export 'src/models/remote_change.dart';
export 'src/models/sync_command.dart';
export 'src/models/sync_cursor.dart';
export 'src/models/sync_error.dart';
export 'src/models/sync_event.dart';
export 'src/models/sync_health.dart';
export 'src/models/sync_operation.dart';
export 'src/models/sync_record.dart';
export 'src/models/sync_statistics.dart';
export 'src/models/sync_status.dart';
export 'src/models/sync_table_result.dart';
export 'src/models/sync_telemetry.dart';
export 'src/remote/remote_database.dart';
export 'src/sync/command_queue.dart';
export 'src/sync/conflict_resolver.dart';
export 'src/sync/dead_letter_store.dart';
export 'src/sync/sync_engine.dart';
export 'src/sync/sync_queue.dart';
