# logixa_db_sync

Offline-first, conflict-aware synchronization between a local SQLite database
and a remote Supabase database for Flutter applications.

Built by **Logixa Digital Systems** to be reusable across any Flutter project:
framework-agnostic (no GetX, BLoC, or router dependency), pluggable local and
remote adapters, durable retry queue, per-table cursors, and realtime Postgres
Changes.

## Features

| Feature | Details |
| --- | --- |
| Offline-first | Local reads and writes work without connectivity; uploads resume automatically |
| Supabase integration | Typed `SupabaseRemote` adapter with pagination and explicit column selection |
| Local SQLite | `SQLiteLocalDatabase` with indexes, migrations, and injectable `DatabaseFactory` |
| Dirty-row tracking | Persistent `SyncRecord` mappings instead of fragile clock-only heuristics |
| Per-table cursors | Incremental pulls with persisted cursors; no skipped rows on partial failure |
| Conflict resolution | `clientWins`, `serverWins`, `lastWriteWins`, `merge`, `manual`, plus custom resolvers |
| Manual conflicts | `SyncController.pendingConflicts` and `resolveConflict` for UI-driven decisions |
| Realtime | Supabase Postgres Changes (`INSERT`/`UPDATE`/`DELETE`) with throttled catch-up pulls |
| Durable queue | Persisted retry queue with exponential backoff + jitter and idempotency keys |
| Data transforms | `beforeUpload` and `afterDownload` hooks, global or per table |
| Sync directions | `bidirectional`, `pullOnly`, `pushOnly` per table |
| Encryption | AES-256-GCM `AesGcmCryptoAdapter` and `EncryptedStorageAdapter` for sync state |
| Connectivity | `NetworkMonitor` with optional internet reachability probe |
| Diagnostics | Typed `SyncEvent` stream, `SyncError` codes, `SyncStatistics`, `SyncHealthReport`, optional logger |
| Bulk writes | `LocalDatabase.putAll` batches a full page of rows in one transaction (≈14× faster than an insert loop) |
| Bulk reads | Optional `BulkFetchLocalDatabase.getByIds` removes the N+1 query when uploading pending changes |
| Testability | `MemoryLocalDatabase`, `StorageAdapter`, injectable connectivity and factories |

## Installation

```yaml
dependencies:
  logixa_db_sync: ^3.1.0
  supabase_flutter: ^2.0.0
```

## Quick start

```dart
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:supabase_flutter/supabase_flutter.dart';

await Supabase.initialize(url: supabaseUrl, anonKey: supabaseAnonKey);

final config = SyncConfig.forTables(
  const ['profiles', 'tasks'],
  defaultConflictResolution: ConflictResolution.lastWriteWins,
  autoSyncInterval: const Duration(seconds: 30),
  realtimeEnabled: true,
);

final localDb = SQLiteLocalDatabase(databaseName: 'my_app');
await localDb.open();
await localDb.createTable('tasks', const ['title TEXT', 'done INTEGER']);

final controller = SyncController(
  config: config,
  localDb: localDb,
  remoteDb: SupabaseRemote(Supabase.instance.client),
  networkMonitor: NetworkMonitor(),
);

controller.eventStream.listen((event) {
  debugPrint('${event.type.name}: ${event.message ?? ''}');
});

await controller.initialize();
```

Local writes are automatically marked dirty:

```dart
await localDb.insert('tasks', {'id': 't1', 'title': 'Buy milk', 'done': 0});
await localDb.update('tasks', 't1', {'done': 1});
await localDb.softDelete('tasks', 't1');

await controller.sync(); // or wait for auto-sync / realtime
```

## Realtime

`SupabaseRemote.subscribeToChanges` listens to Supabase `postgres_changes` for
every configured table. Incoming events are coalesced using
`SyncConfig.realtimeThrottle` and trigger a **cursor-based catch-up pull** for
that table, so bursts of changes never miss rows.

Enable Realtime publication for the tables you sync in Supabase:

```sql
alter publication supabase_realtime add table public.tasks;
```

For `updated_at` and `deleted_at` to be maintained on the server, add triggers
or have your backend set them on every write:

```sql
create or replace function set_updated_at() returns trigger as $$
begin
  new.updated_at = now();
  return new;
end;
$$ language plpgsql;

create trigger tasks_updated_at
  before update on public.tasks
  for each row execute function set_updated_at();
```

> **Hard deletes:** a cursor-based incremental pull can only see rows whose
> `updated_at`/`deleted_at` advanced. Physically removed rows are detected by
> Realtime `DELETE` events (enabled by default) or by using
> `SupabaseRemote(..., deleteMode: RemoteDeleteMode.soft)` with server-side
> `deleted_at` tombstones. If you disable realtime, prefer soft deletes.

Disable realtime globally with `realtimeEnabled: false` or per table with
`TableSyncConfig(realtimeEnabled: false)`.

## Conflict resolution

Set a default strategy in `SyncConfig`, override it per table with
`TableSyncConfig.conflictResolution`, or supply a function:

| Strategy | Behavior |
| --- | --- |
| `clientWins` | Keep local row and upload it |
| `serverWins` | Discard local row and apply remote row |
| `lastWriteWins` | Compare `localData.updated_at` and `remoteData.updated_at` |
| `merge` | Field-level merge using `ConflictMerger` and `localPriorityFields` |
| `manual` | Leave the row dirty and expose the conflict in `pendingConflicts` |

```dart
final config = SyncConfig.forTables(
  const ['tasks', 'orders'],
  tableConfigs: const {
    'tasks': TableSyncConfig(
      conflictResolution: ConflictResolution.manual,
      localPriorityFields: {'title'},
    ),
    'orders': TableSyncConfig(
      conflictResolution: ConflictResolution.serverWins,
    ),
  },
  customConflictResolvers: {
    'orders': (conflict) => ConflictResolution.clientWins,
  },
);

// Handle conflicts chosen by the user:
for (final conflict in controller.pendingConflicts) {
  await controller.resolveConflict(conflict, ConflictResolution.merge);
}
```

## Configuration reference

```dart
SyncConfig.forTables(
  const ['tasks'],
  resolution: ConflictResolution.lastWriteWins,
  autoSyncInterval: const Duration(seconds: 30),
  maxRetries: 5,
  syncTimeout: const Duration(seconds: 60),
  batchSize: 200,
  autoSyncOnConnectivity: true,
  backgroundSyncEnabled: false,
  enableLocalEncryption: false,
  realtimeEnabled: true,
  realtimeThrottle: const Duration(milliseconds: 500),
  retryBaseDelay: const Duration(seconds: 1),
  retryMaxDelay: const Duration(seconds: 60),
  logger: (event) => debugPrint(event.toString()),
  tableConfigs: {
    'tasks': const TableSyncConfig(
      direction: SyncDirection.bidirectional,
      columns: ['id', 'title', 'done', 'updated_at', 'deleted_at'],
      localPriorityFields: {'title'},
      beforeUpload: (row) => row,
      afterDownload: (row) => row,
    ),
  },
);
```

- `columns`: pass explicit column names to avoid `select *`.
- `backgroundSyncEnabled`: allows `controller.runBackgroundSync()` from the
  host app's own background worker; OS scheduling remains the app's choice.
- `autoSyncInterval`: periodic timer stays active across successful passes and
  pauses only while offline or disposed.

## Durable retry queue

Failed uploads are persisted in `_sync_queue` with a stable idempotency key,
retry count, error message, and `notBefore` timestamp. Backoff is exponential
with 20% jitter, capped at `retryMaxDelay`. Operations are never lost on
process restart; `controller.processQueue()` drains due entries and a timer
schedules the next retry automatically. Use `controller.clearQueue()` to drop
all queued operations.

## Encryption and custom storage

Sync metadata defaults to persistent SQLite `_sync_meta` storage. Provide a
`StorageAdapter` (SharedPreferences, Hive, etc.) to override it, or enable
AES-256-GCM encryption:

```dart
final controller = SyncController(
  config: SyncConfig.forTables(
    const ['tasks'],
    enableLocalEncryption: true,
  ),
  localDb: localDb,
  remoteDb: remoteDb,
  networkMonitor: NetworkMonitor(),
  storageAdapter: MySecureStorageAdapter(),
  cryptoAdapter: AesGcmCryptoAdapter(secretKey: 'your-secret-passphrase'),
);
```

`AesGcmCryptoAdapter` stretches the key once with PBKDF2-HMAC-SHA256
(100000 iterations) and uses a fresh 12-byte GCM nonce per message.

## Migrations and cross-platform setup

`SQLiteLocalDatabase` supports schema upgrades via `schemaVersion` and
`onMigrate`:

```dart
final localDb = SQLiteLocalDatabase(
  databaseName: 'my_app',
  schemaVersion: 2,
  onMigrate: (db, oldVersion, newVersion) async {
    if (oldVersion < 2) {
      await db.execute('ALTER TABLE tasks ADD COLUMN priority INTEGER');
    }
  },
);
```

On Android, iOS, macOS, Linux and Windows the default database path is resolved
through `path_provider`. For Windows/Linux you must supply a
`DatabaseFactory` (for example `databaseFactoryFfi` from `sqflite_common_ffi`);
for Web supply `databaseFactoryFfiWeb` from `sqflite_common_ffi_web` together
with an explicit `databasePath`:

```dart
final localDb = SQLiteLocalDatabase(
  databaseName: 'my_app',
  databaseFactory: myDatabaseFactory,
  databasePath: myDatabasePath,
);
```

For non-SQLite backends or unit tests, implement `LocalDatabase` or use the
bundled `MemoryLocalDatabase`.

## Network monitoring

```dart
final monitor = NetworkMonitor(
  reachabilityProbe: () async {
    // Return true only when your backend is actually reachable.
    return checkBackendHealth();
  },
  reachabilityTimeout: const Duration(seconds: 3),
);
```

Connectivity loss pauses auto-sync and realtime and sets `status` to
`SyncStatus.offline`; reconnection resumes realtime and performs a catch-up sync.

## Events, errors and statistics

```dart
controller.eventStream.listen((event) {
  switch (event.type) {
    case SyncEventType.conflictDetected:
      showConflictDialog(event.conflict!);
    case SyncEventType.remoteChangeReceived:
      refreshUi(event.remoteChange!.tableName);
    case SyncEventType.syncFailed:
      report(event.error?.code, event.error?.message);
    default:
      break;
  }
});

final stats = await controller.statistics();
print(stats.pendingByTable);
print(stats.queueLength);
print(stats.tableCursors);
```

`SyncError.code` categorizes failures as `network`, `auth`, `permission`,
`timeout`, `conflict`, `schema`, `cancelled`, or `unknown`.

## Health, reset and bulk operations

```dart
// Single call answers "is my sync OK?" for dashboards and settings screens.
final report = await controller.healthReport();
switch (report.level) {
  case SyncHealthLevel.healthy:
    showGreenBadge(report.headline);
  case SyncHealthLevel.degraded:
    showRetryBanner(report.headline, report.details);
  case SyncHealthLevel.actionRequired:
    showConflictOrErrorScreen(report);
}

// Failed errors that need user action (auth / permission / schema) are kept
// on `controller.lastError` and cleared by the next successful sync.
if (controller.lastError != null) {
  print(controller.lastError!.message);
}

// Wipe everything for sign-out: rows, cursors, queued retries, pending
// commands and unresolved conflicts.
final removedRows = await controller.clearLocalData();

// Batch a page of local rows inside one transaction and mark all dirty.
final ids = await localDb.putAll('tasks', rows);

// Raw pending-change access (e.g. for a custom upload worker).
final pending = await controller.changeTracker.getPendingChanges('tasks');
```

### Why it is fast

| Operation | Before 3.1.0 | After 3.1.0 |
| --- | --- | --- |
| 500-row bulk insert (SQLite) | 1 038 ms (`insert` loop) | **72 ms** (`putAll`) — ≈14× faster |
| Enumerating 500 dirty rows | 415 ms (N+1 `getById`) | **21 ms** (`getByIds`) — ≈20× faster |
| Marking a row dirty | `SELECT` + `INSERT/UPDATE` | **1** `INSERT … ON CONFLICT DO UPDATE` |

Run the benchmark yourself with `flutter test tool/benchmark_sqlite_test.dart`.

## Security notes

- Enable Supabase Row Level Security on every synchronized table; the client's
  anon key and authenticated JWT are passed through the `SupabaseClient` you
  supply.
- All SQL table and column identifiers are validated with `SqlIdentifier`
  before interpolation.
- Use `TableSyncConfig.columns` instead of `select *` for sensitive tables.
- `SyncConfig.enableLocalEncryption` protects persisted sync metadata, not
  application table contents; use database-level encryption for full at-rest
  protection.
- Financial data should use ACID transactions and manual conflict review
  (`ConflictResolution.manual`) to avoid silent overwrites.

## Example

See `example/lib/main.dart`. It runs with an in-memory demo remote when no
credentials are supplied, or with Supabase when launched with:

```bash
flutter run --dart-define=SUPABASE_URL=... \
            --dart-define=SUPABASE_ANON_KEY=...
```

## Development checks

```bash
flutter pub get
dart format .
flutter analyze
flutter test
cd example && flutter analyze && cd ..
dart pub publish --dry-run
```

## Like it? Get in touch

If `logixa_db_sync` helps your project, please give the package a **like on pub.dev** — it supports the team and helps other developers find it.

- **Like on pub.dev**: [pub.dev/packages/logixa_db_sync](https://pub.dev/packages/logixa_db_sync)
- **Comments, issues or ideas**: [github.com/Mostafa-Falcon/logixa_db_sync/issues](https://github.com/Mostafa-Falcon/logixa_db_sync/issues)
- **Contact the team**: [logixa-ds.vercel.app](https://logixa-ds.vercel.app/)

Feedback is always welcome — report a bug, request a feature, or tell us how you use the package.

## License

MIT. See [LICENSE](LICENSE).

## Credits

Developed by **Logixa Digital Systems** — Lead Architect: Eng. Mostafa Mousa
(Abu Raheem). Homepage: [logixa-ds.vercel.app](https://logixa-ds.vercel.app/).
