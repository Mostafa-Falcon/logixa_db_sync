# Changelog

All notable changes to this project are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [3.0.0] - 2026-12-28

### Added
- Engine decoupling entrypoints: `lib/core.dart` (Pure Dart core), `lib/sqlite.dart` (SQLite adapter) and `lib/supabase.dart` (Supabase adapter) so non-Flutter Dart consumers can depend on the sync engine without pulling Flutter, SQLite, or Supabase.
- `KeysetRemoteDatabase`, `BatchRemoteDatabase`, and `RpcRemoteDatabase` contracts implemented by `SupabaseRemote` with keyset `(updated_at, id)` pagination, batched upserts, and idempotent RPC execution.
- Durable `CommandQueue` + `SyncCommand` with idempotency keys and retry backoff for offline business RPCs; `DocumentCache` (TTL-aware, encryption-compatible) replaces ad-hoc JSON caches.
- `LocalMetaStorageAdapter` to persist `DocumentCache`/`CommandQueue` inside SQLite metadata without extra tables.
- Offline platform tests (`offline_platform_test.dart`) covering keyset pagination ties, command replay, and cache TTL.

### Fixed
- `SQLiteLocalDatabase.update` / `insert` with `preserveTimestamps: true` now records the supplied timestamp in `_sync_records` instead of `now`.
- Analyzer: resolved a dangling doc-comment reference in `storage_adapter.dart`.
- `NetworkMonitor.start()` resilience on platforms where the connectivity platform channel fails (e.g. Windows `PlatformException(-2147024809, NetworkManager::StartListen)`): `checkConnectivity()` failures are guarded, the connectivity stream has an `onError` handler recording the first failure in `lastError`, and the monitor falls back to probe-only mode driven by `reachabilityProbe` on a periodic `probeInterval` timer (default 20s), exposing new `isProbeOnly` / `onError` members. `SyncController._handleConnectivityChange` only runs a full sync when coming back from `offline`; periodic probe re-connections drain the command queue instead of forcing a sync every probe tick.

### Verification
- `dart format` clean, `flutter analyze --fatal-infos` clean, **52/52** tests passing (includes 2 new `NetworkMonitor resilience` tests), `dart pub publish --dry-run` 0 warnings.

## [2.0.0] - 2026-12-25

### Added
- Realtime Postgres Changes subscriptions with per-table throttled catch-up pulls.
- `ConflictResolution.manual`, `SyncController.pendingConflicts`, and working
  `resolveConflict` for UI-driven decisions.
- `TableSyncConfig` with per-table conflict strategy, sync direction, explicit
  columns, priority fields, transforms, page size, and realtime override.
- `RemoteChange`, `SyncError` / `SyncErrorCode`, and `SyncStatistics` models.
- `MemoryLocalDatabase` for tests and prototypes.
- `EncryptedStorageAdapter` with AES-256-GCM (`AesGcmCryptoAdapter`).
- Schema migrations (`schemaVersion`, `onMigrate`) and injectable
  `DatabaseFactory` / `databasePath` for desktop and web.
- `SqlIdentifier` validation for identifiers and column definitions.
- Indexed `updated_at` / `deleted_at` columns and durable `_sync_meta`,
  `_sync_queue` tables.
- `NetworkMonitor` reachability probe and injectable connectivity sources.
- `AesGcmCryptoAdapter.create()` (off-main-isolate PBKDF2 via `compute`),
  `AesGcmCryptoAdapter.fromRawKey()`, and configurable salt/iterations.
- `SyncController.resetCursors()` to clear engine and external storage cursors.
- Comprehensive unit tests covering sync, conflicts, queue, realtime,
  encryption, migrations, concurrency, and controller lifecycle.

### Fixed
- `SQLiteLocalDatabase.open()` no longer throws `UnimplementedError`.
- Synchronization watermark is now a persisted per-table cursor captured before
  the pass and advanced only after successful application.
- Removed the recursive `updated_at` trigger that caused infinite sync loops;
  remote timestamps are preserved atomically via `applyRemoteRecord`.
- Dirty tracking now uses persistent `SyncRecord` flags rather than clock-only
  heuristics, and keeps the base version timestamp intact.
- `SyncController.syncTable()` syncs only the requested table.
- `resolveConflict()` applies the chosen strategy and emits `conflictResolved`.
- Periodic auto-sync stays active after successful passes.
- `SyncQueue` is durable, de-duplicated, and retries with exponential backoff
  and jitter without blocking the caller.
- `SupabaseRemote.connect()` no longer hardcodes a `profiles` table;
  `getById()` uses `maybeSingle()` so missing rows are not treated as errors.
- `NetworkMonitor` cancels its connectivity subscription and can restart.
- `SupabaseRemote` now converts epoch-millisecond `updated_at`/`deleted_at`
  columns to UTC ISO-8601 strings and adds an `id` tie-breaker for paginated
  pulls.
- `SyncEngine` serializes `syncAll`, `syncTable`, `pullTable`, `pushTable`,
  `processQueue`, `applyRemoteChange`, and `resolveConflict` to prevent
  realtime/manual sync races.
- `SyncEngine` persists cursors with microsecond precision (ISO-8601 UTC) and
  treats SQLite `0`/`1` integers as equivalent to remote `bool` values to
  prevent unnecessary re-download loops.
- `SyncEngine` restricts idempotent `getById` recovery to `insert` operations
  so failed `update` calls are properly queued for retry; queued retries preserve
  `beforeUpload` transforms, record server-returned IDs, and hard-delete local
  tombstones after queued deletes succeed.
- `SyncEngine` detects `ConflictType.deleteUpdate`, defers pushing rows with
  unresolved `ConflictResolution.manual` conflicts, accurately counts
  `conflictsResolved`, and preserves local deletes on `clientWins`.
- `SyncController` persists `tableCursors` into external `StorageAdapter`,
  guards against `notifyListeners()` after disposal, and awaits in-flight sync
  cancellation before closing `LocalDatabase`.
- `SQLiteLocalDatabase.insert` and `MemoryLocalDatabase.insert` record
  preserved `updated_at` timestamps when `preserveTimestamps: true`.
- `SyncController.dispose()` closes all adapters and stream controllers.
- Example app compiles and runs with zero analyzer issues.

### Changed
- BREAKING: `SyncController` no longer imports `flutter/material.dart` and
  uses `package:flutter/foundation.dart`.
- BREAKING: `LocalDatabase` and `RemoteDatabase` interfaces added methods for
  durable state, atomic remote application, and paginated reads.
- BREAKING: `SimpleCryptoAdapter` (XOR) replaced by `AesGcmCryptoAdapter`.
- Updated `connectivity_plus` to `^7.3.2`.
- README and API documentation rewritten in English for pub.dev.

## [1.0.0] - 2026-12-25

### Added
- Initial scaffold of local/remote abstractions, models, sync engine, queue,
  conflict resolver, and example application.
