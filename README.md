# logixa_db_sync

<!-- LOGIXA:BADGES -->
[![pub.dev](https://img.shields.io/pub/v/logixa_db_sync.svg)](https://pub.dev/packages/logixa_db_sync)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Dart](https://img.shields.io/badge/Dart-%5E3.13.0-0175C2?logo=dart)](https://dart.dev)
[![Flutter](https://img.shields.io/badge/Flutter-%3E%3D3.24.0-02569B?logo=flutter)](https://flutter.dev)
[![Logixa Digital Systems](https://img.shields.io/badge/Logixa-Digital%20Systems-111827?logo=github)](https://logixa-ds.vercel.app/)
<!-- /LOGIXA:BADGES -->

<!-- LOGIXA:COMPANY -->
Built and maintained by **Logixa Digital Systems** — Lead Architect: Eng. Mostafa Mousa (أبو رحيم / Abu Raheem).

Offline-first, conflict-aware synchronization between a local SQLite database and a remote Supabase database for Flutter applications.

> [logixa-ds.vercel.app](https://logixa-ds.vercel.app/)  ·  MIT licensed  ·  Dart ^3.13.0  ·  Flutter >=3.24.0
<!-- /LOGIXA:COMPANY -->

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
  logixa_db_sync: ^3.6.2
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

> **Pull order:** the pull cursor and the remote keyset query share one
> ordering key, `max(updated_at, deleted_at)`. A soft delete moves a row to
> the end of the order even when `updated_at` is not bumped, and a restore
> whose `updated_at` is newer sorts by that edit. Keep both columns maintained
> on the server (the trigger above) so tombstones stay ordered correctly.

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
  defaultConflictResolution: ConflictResolution.lastWriteWins,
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

> **Two spellings, one behaviour.** `SyncConfig.forTables` accepts both
> `resolution` and `defaultConflictResolution`. They are merged with a single
> rule: if `resolution` is left at its default (`lastWriteWins`), the value of
> `defaultConflictResolution` is used; otherwise `resolution` wins. Prefer
> `defaultConflictResolution` — it is the field name on the resulting
> `SyncConfig` object and matches the `TableSyncConfig.conflictResolution`
> per-table override.

- `columns`: pass explicit column names to avoid `select *`.
- `maxRetries`: default `3`; the value above raises it for flaky networks.
- `batchSize`: default `100` rows per push batch and per pull page. Must be
  greater than zero: `SyncConfig` throws an `ArgumentError` for `0`, negative
  values, or a non-positive `TableSyncConfig.batchSize` override. A chunk size
  of zero would stall the batched upload loop.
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

`SyncQueue` mutations are persistence-first: `enqueue`, `updateOperation`,
`removeOperation` and `clear` write to storage first and update the in-memory
view only after the write succeeded. A failed disk write therefore leaves the
current session with the same queue the next launch will load, instead of a
memory view that disagrees with what is stored. To drop a retry window use
`operation.copyWith(clearNotBefore: true)` — `copyWith(notBefore: null)` keeps
the previous timestamp by design.

### Idempotency is enforced by the server, not by the queue

A queued operation keeps the same `idempotencyKey` across retries, but that
alone does **not** prevent a duplicate business operation. If the server
commits an insert and the connection drops before the client receives the
acknowledgement, the client cannot tell "not executed" from "executed but
unconfirmed" and will retry with the same key.

The safety guarantee therefore has to live on the server. For every table that
creates financial or inventory records:

1. Give the table a unique constraint on the idempotency column (for example
   `CREATE UNIQUE INDEX ... ON invoices (idempotency_key)`), or make the key
   the row's `id`.
2. Perform the write in an RPC / transaction that inserts the row and its
   side effects atomically.
3. Return the previously stored result when the same key arrives again
   (`ON CONFLICT (idempotency_key) DO NOTHING` followed by a select), so a
   retry is a no-op instead of a second invoice.

Without that constraint the retry queue only guarantees delivery, not
exactly-once execution. This is why invoices, ledger entries and balances
should go through server-side commands rather than generic row sync: a
`lastWriteWins` merge on a balance is not a valid accounting rule.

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
(100000 iterations) and uses a fresh 12-byte GCM nonce per message. When no
`salt` is supplied it generates a random 16-byte salt per instance; read it
back from `adapter.salt` and persist it, then pass it to the next instance so
the same key is derived:

```dart
final adapter = AesGcmCryptoAdapter(secretKey: passphrase);
await secureStore.write('sync_salt', adapter.salt);
// later
final restored = AesGcmCryptoAdapter(
  secretKey: passphrase,
  salt: await secureStore.read('sync_salt'),
);
```

Payloads sealed with the legacy fixed salt remain readable through
`decryptWithLegacySalt(...)` so existing installs can migrate without losing
their cached state.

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

### Unified telemetry hook (`SyncTelemetry`)

`SyncConfig.logger` is per-controller. For an app-wide pipeline, hook the
static `SyncTelemetry.onEvent` once at startup. The sync engine and the
controller emit an `LxSyncEvent` for every `SyncEventType`, with a stable
`LxDBSync.<type>` name, a `kind` (`started`, `completed`, `failed`,
`cancelled`, `conflict`, `lifecycle`) and a `toStructuredMap()` payload. The
library never imports `logixa_logger`; a sink that throws is isolated and
cannot interrupt a sync pass.

```dart
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:logixa_logger/logixa_logger.dart';

void installSyncTelemetry(LogixaLogger log) {
  final telemetry = LxTelemetryBridge(log);
  SyncTelemetry.onEvent = (event) {
    telemetry.emit(
      event.name,
      level: event.error != null ? LogLevel.error : LogLevel.info,
      context: event.toStructuredMap(),
      error: event.error,
    );
  };
}
```

With `logixa_ecosystem`, `LxSyncTelemetryAdapter` does the same mapping and
maps `failed` → `error`, `cancelled` / `conflict` → `warn`, `lifecycle` →
`debug`. See the [ecosystem guide](https://github.com/Mostafa-Falcon/logixa_ecosystem#readme)
for the end-to-end wiring.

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

### Multi-tenant / RLS isolation

`logixa_db_sync` is a **row-sync engine, not an authorization layer**. It does
not add a tenant filter to queries: every pull, push, RPC and realtime
subscription runs with the credentials of the Supabase client you pass in.
Isolation is therefore owned by the server and must be verified there:

1. Add a tenant column to every synchronized table (for example
   `tenant_id uuid not null default auth.uid()`), index it together with the
   change-time column (`(tenant_id, updated_at, id)`), and enable RLS with a
   policy such as
   `using (tenant_id = (select tenant_id from public.profiles where id = auth.uid()))`.
2. Authenticate the `SupabaseClient` before calling `controller.initialize()`
   so the JWT carries the tenant claim; on sign-out call
   `controller.clearLocalData()` (it wipes local rows, cursors, queues and
   dead letters so the next account starts from scratch) before switching
   users.
3. Realtime: subscribe only to the tenant's rows. Supabase Realtime honors RLS
   on `postgres_changes` when the channel is authorized with the user JWT; do
   not publish tenant-wide channels from public anon keys.
4. Optional client-side belt-and-braces: if a table is shared in one database,
   stamp the tenant in `TableSyncConfig.beforeUpload` and filter in
   `afterDownload`, and use `ConflictResolution.manual` where cross-tenant
   writes would be unacceptable.

If the server policy is wrong, the library cannot detect it — a mis-scoped
policy will happily sync the wrong rows. Treat RLS policies as part of the
release checklist alongside the app.

## Publishing to pub.dev

Publishing is done by the repository's GitHub Actions workflow
(`.github/workflows/publish.yml`) using pub.dev **trusted publishing** (OIDC).
It runs on a semver tag:

```bash
git tag v3.6.2 && git push origin v3.6.2
```

or manually from the Actions tab (`workflow_dispatch`, choose the ref). The
workflow runs format, analyze, tests, the API snapshot check and a
`dart pub publish --dry-run` before the real publish, and it is bound to the
`flutter-release` GitHub environment — a protected environment with required
reviewers, so the run pauses at the approval gate until a maintainer approves
it. The pub.dev trusted-publisher configuration for this package must list the
repository, workflow file `publish.yml` and environment `flutter-release`.

Do **not** expect `dart pub publish --force` run from a local terminal to go
through unattended: it starts an interactive browser OAuth flow and prints
`Waiting for your authorization...` until you complete it in the browser. A
hanging local publish is therefore an OAuth prompt, not a repository problem;
use the tag workflow instead.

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

<!-- LOGIXA:ECOSYSTEM -->
## Part of the Logixa ecosystem

Every Logixa package is **standalone by default** — adopt only what you
need. They are also designed to compose: no package depends on another,
so you can mix and match freely without version lock-in.

| Package | Use it for |
| :--- | :--- |
| [`logixa_design_system`](https://pub.dev/packages/logixa_design_system) | UI kit, theming and ERP widgets |
| [`logixa_state`](https://pub.dev/packages/logixa_state) | Signals, BLoC, commands and Arabic i18n |
| **`logixa_db_sync`** (this package) | Offline-first SQLite to Supabase sync |
| [`logixa_math`](https://pub.dev/packages/logixa_math) | ERP, payroll, finance and geodesy math |
| [`logixa_logger`](https://pub.dev/packages/logixa_logger) | Structured, privacy-redacting telemetry |
| [`logixa_router`](https://pub.dev/packages/logixa_router) | Typed pure-Dart routing and navigation |
| [`logixa_cli`](https://pub.dev/packages/logixa_cli) | Developer CLI: diagnostics, compatibility and codegen |
| [`logixa_ecosystem`](https://pub.dev/packages/logixa_ecosystem) | Integration guide and verification suite |

Integrations are opt-in and live in the host app, not in the libraries:
bridge `logixa_state` to `logixa_logger` through `LxStateEngine.observer`,
and feed `logixa_db_sync` (`SyncTelemetry.onEvent` / `SyncConfig.logger`),
`logixa_math` (`LxMathTelemetry.onEvent`) and `logixa_router`
(route/guard events) into `logixa_logger` with `LxTelemetryBridge`. See the
[ecosystem guide](https://github.com/Mostafa-Falcon/logixa_ecosystem#readme)
for end-to-end wiring, including the `LogPipeline.minLevel` gotcha that
silently drops `debug` records.

<!-- /LOGIXA:ECOSYSTEM -->

<!-- LOGIXA:FOOTER -->
## License & changelog

MIT — see the [LICENSE](LICENSE) file and the [CHANGELOG](CHANGELOG.md) for release history.

## Credits

Developed by **Logixa Digital Systems** — Lead Architect:
Eng. Mostafa Mousa (أبو رحيم / Abu Raheem).

- **Official showcase**: [logixa-ds.vercel.app](https://logixa-ds.vercel.app/)
- **pub.dev**: [pub.dev/packages/logixa_db_sync](https://pub.dev/packages/logixa_db_sync)
- **Source**: [github.com/Mostafa-Falcon/logixa_db_sync](https://github.com/Mostafa-Falcon/logixa_db_sync)

<!-- /LOGIXA:FOOTER -->
