# Changelog

## 3.6.2

- **A delivered write is no longer uploaded twice when the clock ties.** Upload
  timestamps are stored at microsecond precision while the remote `updated_at`
  column is millisecond-floored. When the device clock and the remote clock
  landed in the same millisecond as the local edit, the pull-side echo check
  compared the floored remote stamp against the finer local stamp, decided the
  remote row was not newer, and returned before the echo could be recognised.
  The mapping stayed dirty and the next push sent the same update again. The
  pull path now settles a confirmed echo before the timestamp comparison (and
  only for a dirty mapping, so a clean mapping keeps its `uploadedAt`
  watermark), the conflict path treats a live upload of the current revision
  as already confirmed, and the push path re-checks the server for the
  confirmed payload when the keyset cursor has already moved past the row's
  own change time. The confirmation keeps `uploadedAt` / `uploadedRevision`
  instead of clearing them.
- **Tests.** `test/recovery_concurrency_test.dart` adds a regression that forces
  the remote clock to tie the local edit, fails the queue write on the
  committed path, and asserts the delivered row is settled clean with no
  second remote update on the following pass.
- **Release workflow authenticates through OIDC again.** `subosito/flutter-action`
  installs the Flutter SDK but does not exchange the GitHub OIDC token for a
  pub.dev credential, so `dart pub publish` fell back to the interactive
  browser login and waited for hours. The publish job now runs
  `dart-lang/setup-dart@v1` first, which requests the ID token with the
  `https://pub.dev` audience, exports `PUB_TOKEN`, and registers it with the
  pub client. The job also has a 20-minute timeout so a credential problem
  fails fast instead of hanging.

## 3.6.1

- **Upload echo detection: a server clock can no longer discard a local
  edit.** A pull that reads back a row this client just uploaded can carry a
  server-stamped `updated_at` later than the device's clock (clock skew, or a
  server-side `now()` trigger). Conflict detection then saw the echo as a
  newer remote write and resolved it as `serverWins`, overwriting a local
  edit (including an edit made in the same millisecond as the upload) that
  the server had never seen. `SyncEngine` now records the payload it sent per
  row and recognises an echo when every uploaded column still matches on the
  server, with a 10-second clock-skew tolerance on `updated_at`/`deleted_at`.
  A real change to any other column, or a remote timestamp outside the
  tolerance window, still resolves as a genuine remote write. The payload
  comparison ignores keys the remote row does not carry, so realtime payloads
  narrowed by RLS projections still match.
- **Persisted upload watermark (`SyncRecord.uploadedAt`).** The upload time is
  stored on the mapping so an echo is still recognised after a restart
  between the upload and the next pull. Conflict detection treats the echo of
  our own upload as `clientWins` when `remoteUpdatedAt` equals the watermark
  (and, for a local edit made after the upload, when the row's `updated_at`
  is newer than the watermark). `SyncRecord.clearUploadedAt()` drops the
  watermark when a conflict resolution or a server-side replacement changes
  which row version the server holds.
- **`lastWriteWins` ordering for concurrent edits.** A local edit that landed
  after this client's upload of the same row (while the request was in
  flight, or after the ack) is treated as newer than the remote row even when
  the server clock is ahead, and an echo of our own upload never wins.
- **Conflict `localUpdatedAt` fallback.** When the local row is gone, the
  conflict now reports the mapping's `localUpdatedAt` instead of `null`, and
  the local data's own `updated_at` is preferred over the last applied remote
  timestamp so a queued local write is compared against when the edit
  actually happened.
- **Tests.** `test/echo_detection_test.dart` covers an echo stamped 5 minutes
  ahead of the device clock, a same-millisecond local edit surviving the
  echo, a genuine remote change to another column still winning, and the
  watermark being dropped after a conflict resolution. The existing
  `recovery_e2e_test.dart` and `server_idempotency_test.dart` cover lost
  acks, edits during an in-flight upload, queued deletes, and idempotent
  re-uploads.

## 3.6.0

- **Offline queues are now truly concurrency-safe (P0).** `CommandQueue` and
  `DeadLetterStore` serialize the whole read-modify-persist-commit sequence on
  a mutation lock, so two concurrent `enqueue` / `recordOperation` calls can
  no longer both start from the same in-memory snapshot and drop one another
  (the previous implementation only chained the storage write, not the
  snapshot it wrote). Both are persistence-first: a failed write leaves the
  in-memory list untouched, so the session keeps matching what the next launch
  will load.
- **`CommandQueue.load()` survives corruption.** A truncated or non-JSON
  record no longer throws on startup; malformed entries (missing id /
  commandName / numeric createdAt) are skipped, the remaining commands are
  re-saved in `createdAt` order, and the queue still sorts on `enqueue`.
- **`DeadLetterStore` bounds by newest failure.** Entries are ordered by
  `failedAt` before trimming to `maxEntries`, so one late-arriving record can
  no longer evict a newer failure the host has not seen yet.
- **`DocumentCache` index I/O and race fix.** The tracked-key list is loaded
  once and cached; concurrent `putJson` / `remove` calls coalesce their index
  writes on a single serialized chain instead of re-reading and re-writing the
  index on every call (which lost entries under concurrency). A corrupt index
  is treated as empty instead of making every cache access throw.
- **Truthful engine status and events for single-table calls.** `pullTable`,
  `pushTable` and `syncTable` now update `SyncEngine.status` from the result
  of their pass (previously the status left over from an earlier pass could
  be read after them), and every pass emits `SyncEventType.syncStarted` so
  `SyncController` reports `SyncStatus.syncing` while a pass runs. A pull is
  only allowed to advance the persisted cursor when it completed; a cancelled
  pull keeps its in-memory position but no longer persists a cursor past rows
  that never reached the local database.
- **Config and backoff validation.** `SyncConfig` rejects a non-positive
  `autoSyncInterval`, negative `retryBaseDelay` / `retryMaxDelay` /
  `realtimeThrottle`, and a `retryMaxDelay` smaller than `retryBaseDelay`.
  `_backoff` treats attempt 0 as attempt 1 (it used to truncate `pow(2, -1)`
  to zero and schedule an instant retry storm) and clamps the exponent so a
  long-lived queue cannot overflow the integer arithmetic.
- **README: publishing and multi-tenant guidance.** Documented how the
  GitHub Actions trusted-publishing workflow publishes to pub.dev (tag +
  `flutter-release` environment approval, not the interactive local
  `dart pub publish` OAuth prompt) and the server-side isolation this library
  expects (RLS / tenant column; it is a row-sync engine, not an auth layer).
- Added `test/durability_test.dart` (13 tests) covering persistence-first
  queue/dead-letter writes, concurrent enqueue and record bursts, corrupt
  storage recovery, document-cache index integrity, and single-table cursor
  persistence; `test/queue_persistence_test.dart` gained config-validation
  cases (140 tests total).

## 3.5.0

- **Persisted composite pull cursor (`SyncCursor`, `(changeTime, recordId)`).**
  The pull position is now the full keyset of the last consumed row — the
  change time (`max(updated_at, deleted_at)`) plus the row id — persisted as
  JSON in `_sync_meta` under the existing `logixa_db_sync.cursor.<table>` key.
  A page break inside a group of rows that share one timestamp now resumes at
  the exact next row instead of re-reading or skipping the group.
  - `SyncCursor` is exported from `core.dart`; `SyncEngine.tableCursorPositions`
    exposes the full keyset per table, while `tableCursors` keeps its
    `Map<String, DateTime>` shape for existing callers.
  - Legacy cursor values written by releases before 3.5.0 (epoch milliseconds
    or ISO-8601, no id) are still parsed. Such a position has no tie-break, so
    the next pull re-reads the rows at that timestamp (re-applying an
    unchanged row is a no-op) and then stores the id again.
  - `restoreCursors` never rolls back a newer keyset position, and
    `resetCursors` clears both halves. Realtime echoes cannot move the cursor
    backwards, and a remote that keeps returning the same page ends the pull
    instead of spinning.
- **Monotonic `local_revision` per row (in-flight edit guard).** Every local
  write (`insert`, `update`, `putAll`, `softDelete`) bumps a per-row counter,
  stored in `_sync_records.local_revision` (SQLite adds the column on open for
  databases created by older releases) and on `SyncRecord.localRevision`.
  - The engine captures the revision before an upload and compares it after
    the request returns, so an edit that lands while the request is in flight
    — even in the same millisecond as the uploaded snapshot — keeps the
    mapping dirty and is uploaded on the next pass instead of being overwritten
    by the next pull.
  - Queued operations carry the internal `_local_revision` marker in their
    payload (never sent to the remote database: every remote call strips
    `_`-prefixed keys), and completion uses it to keep a newer local edit
    dirty. Reconciliation on `initialize` also discards an operation that was
    superseded by a newer revision.
- Added `test/cursor_and_revision_test.dart` (19 tests): `SyncCursor` ordering
  and equality, page break inside equal timestamps, restart from the persisted
  JSON cursor, legacy cursor formats, `restoreCursors` no-rollback,
  `resetCursors`, stalled-remote guard, realtime echo ordering, revision bumps
  on both local adapters, SQLite migration of a pre-3.5.0 database, and
  same-millisecond edits during single and batched uploads plus queued
  operation completion/reconciliation.

## 3.4.0

- **Batch and retry configuration validation (P0).** `SyncConfig` now throws
  an `ArgumentError` when `batchSize` is zero or negative, when `maxRetries`
  is negative, when `syncTimeout` is not positive, or when any
  `TableSyncConfig.batchSize` override is zero or negative. A chunk size of
  zero used to stall the batched upload loop (`i += chunkSize` never
  advances) and produce broken pull pagination. `TableSyncConfig` stays a
  `const` constructor; the override is validated by `SyncConfig`.
- **`SyncQueue` is persistence-first.** `enqueue`, `updateOperation`,
  `removeOperation` and `clear` now write to storage before touching the
  in-memory list, and only update memory after the write succeeded. A failed
  disk write previously left memory ahead of disk, so the running session and
  the next launch disagreed about what was queued. `_clearRetryWindow` also
  persists the due copy before updating memory.
- **`SyncOperation.copyWith(clearNotBefore: true)`.** `notBefore: null`
  keeps the previous timestamp by design; the new flag clears the retry
  window explicitly. The durable-queue restart test now uses it instead of a
  no-op `copyWith()` that left `notBefore` set and failed CI.
- Added `test/queue_persistence_test.dart`: batch validation (global, per
  table, retries, timeout), `clearNotBefore`, queue persistence-first on
  failed save/delete/clear, and chunked batch push with `batchSize: 2`.

## 3.3.0

- **Crash-consistent local commit (P0).** Completing a queued operation used
  to delete the queue entry and then mark the mapping clean as two separate
  writes; a crash between them could lose the acknowledgement or re-apply the
  operation on the next launch. The engine now commits both in one step.
  - New capability interface `TransactionalSyncLocalDatabase` (extends
    `LocalDatabase`) with `saveSyncRecordAndDeleteOperation(mapping,
    operationId)`. `SQLiteLocalDatabase` runs both writes in a single
    `sqflite` transaction; `MemoryLocalDatabase` applies them together.
  - `SyncQueue.removeOperation` gained optional `withMapping`,
    `previousMapping` and `clearRetryWindow` parameters. When the database
    supports the capability the mapping upsert and the queue delete are
    atomic. For plain `LocalDatabase` implementations the mapping is saved
    first and rolled back to `previousMapping` if the delete fails, and a
    failed commit clears the retry window so the next pass retries at once.
  - `SyncEngine._completeOperationAtomically` replaces
    `_markMappingCleanIfUnchanged`: the clean mapping and the queue removal
    are committed together, while a row edited again while in flight keeps
    its dirty flag.
  - Deletes commit in the safe order: local hard delete first, then the queue
    entry, so a crash in between leaves an orphan that `initialize()`
    discards.
- **Orphaned queue entries are reconciled on `initialize()`.** Entries left
  behind after a completed commit (clean mapping, or a delete whose row and
  mapping are already gone) are discarded instead of being replayed; genuine
  pending operations are untouched.
- **Delivered uploads that fail to record locally are queued.** If the remote
  write succeeds but the local bookkeeping throws, the engine enqueues an
  idempotent operation (new `SyncErrorCode.localCommit`) instead of
  re-uploading blindly on the next pass.
- **Queued inserts are idempotent.** `_executeOperation` now probes the
  remote row by id when an insert fails, so a retry after a lost
  acknowledgement adopts the stored row instead of failing or duplicating it.
- Added `test/crash_recovery_test.dart` (9 tests): lost acknowledgements for
  insert/update/delete, rollback between mapping write and queue delete, a
  delivered upload that fails to commit locally, orphan reconciliation,
  atomic SQLite commit with rollback on failure, and an end-to-end SQLite
  restart. Total suite: 96/96 passing, `flutter analyze --fatal-infos` clean.

## 3.2.1

- **Server-side idempotency requirement documented (P0).** The README now
  states explicitly that a stable `idempotencyKey` on the retry queue only
  guarantees delivery, not exactly-once execution: the server must enforce a
  unique constraint on the idempotency column (or use the key as the row id)
  inside the same transaction as the business write, so a retry after a lost
  acknowledgement is a no-op. Invoices, ledger entries and balances are called
  out as server-command territory, not generic `lastWriteWins` row sync.
- Added an engine regression test for the lost-acknowledgement window: an
  insert that fails locally while the server already stored the row under the
  idempotency key is adopted on retry (`remoteId` set, mapping clean, queue
  drained, exactly one remote row).
- Total suite: 88/88 passing, `flutter analyze --fatal-infos` clean.

## 3.2.0

- **Keyset pagination now uses one shared change key: `max(updated_at,
  deleted_at)`.** `SupabaseRemote.getChangesAfter` used to order and filter
  pages by `deleted_at` alone while the engine advanced its cursor from
  `deleted_at ?? updated_at`, so live rows (whose `deleted_at` is `NULL`)
  sorted after every tombstone and were skipped on the next page once the
  cursor had moved past their `updated_at`. The new `remoteRowChangeTime`
  helper is the single ordering key used by the remote query, the engine
  cursor, realtime catch-up and `FakeRemoteDatabase`, so the page order and
  the cursor can no longer disagree.
  - `SupabaseRemote.getChangesAfter` fetches the two disjoint cases — live
    rows ordered by `updated_at`, soft-deleted rows ordered by `deleted_at` —
    each filtered by the same `(since, afterId)` keyset position, then merges
    and sorts them by the effective change time before truncating to `limit`.
  - `KeysetRemoteDatabase.getChangesAfter` is documented in terms of the
    effective change time; the `(updated_at, id)` wording is gone.
  - `SupabaseRemote.delete` in soft mode bumps both `deleted_at` and
    `updated_at`, so a tombstone sorts by its delete time even without a
    database trigger.
- **Added multi-page regression tests** for live rows, tombstones, equal
  timestamps, concurrent edits during pagination, a connection loss mid-pull
  and a restart resuming from the persisted cursor.
- **Fixed the README install snippet** (now `^3.2.0`).

## 3.1.2

> **Note on 3.1.1.** Version 3.1.1 was published to pub.dev before this work
> was committed, so it contains none of the fixes below. They ship in 3.1.2.

- **Fixed the `SyncConfig.forTables` parameter name in the README.** The
  configuration reference used `resolution` while the quick start used
  `defaultConflictResolution`. Both spellings exist on the API, so the
  reference now uses `defaultConflictResolution` consistently and the
  merge rule between the two is documented.
- **Documented the real defaults.** `maxRetries` (3) and `batchSize` (100)
  are now stated next to the example values that override them.
- **Added the standard Logixa badge header, ecosystem table, License and
  Credits footer**, matching the other packages in the ecosystem.
- **Removed the accidental `material_ui` dependency from the example.**
  `example/pubspec.yaml` and `example/lib/main.dart` pulled in an unrelated
  pub.dev package through a wrong auto-import; both now use
  `package:flutter/material.dart`.
- **Soft deletes are no longer skipped by the pull cursor.**
  `getChangesSince` / `getChangesAfter` now order by `deleted_at`
  (`deleted_at.asc, id.asc`) and the keyset filter compares against
  `deleted_at`, matching the engine's cursor (`_rowChangeTime` takes
  `deleted_at` first, `updated_at` as fallback). Previously a tombstone
  whose `deleted_at` was newer than its `updated_at` looked older than the
  cursor and vanished on the next page.
- **Realtime deletes go through conflict resolution.** A delete event for a
  row with pending local edits no longer hard-deletes it; it becomes an
  `updateDelete` conflict and follows the table's strategy, so a realtime
  event cannot silently discard unsynced work.
- **Concurrent edits during an upload are preserved.** The mapping is only
  marked clean when the row's `updated_at` still matches what was sent; an
  edit made while the request was in flight keeps the dirty flag and is
  pushed on the next pass. Applied to both the batch and single-row paths.
- **A failed push now marks the pass as failed.** Per-row upload errors
  recorded on `SyncTableResult` now set `hadErrors`, so `SyncStatus` is
  `error` instead of `success` and `lastSyncTime` is not advanced.
- **Added a durable dead-letter store.** `DeadLetter` / `DeadLetterKind` /
  `DeadLetterStore` (exported from `package:logixa_db_sync/core.dart`)
  persist operations and commands that exhausted their retries instead of
  deleting them, bounded to 200 entries and surviving restarts.
  `SyncController.clearLocalData()` clears it together with the queues.
- **`clearLocalData()` waits for an in-flight sync.** It cancels the running
  pass and awaits it before wiping tables, so the engine can no longer write
  pulled rows back into the cleared database or re-persist cursors.
- **PBKDF2 salt is random per install.** `AesGcmCryptoAdapter` generates a
  16-byte salt when none is supplied and exposes it via `salt` /
  `generateSalt()`; `decryptWithLegacySalt()` keeps payloads sealed with the
  old fixed salt readable for migration.
- **Tests: 77 passing** (13 new regression tests covering the items above).
- `dart pub publish --dry-run` reports 0 warnings.


All notable changes to this project are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [3.1.0] - 2026-12-30

### Added
- `SyncHealthReport` / `SyncHealthLevel` (`healthy` / `degraded` / `actionRequired`) with `SyncController.healthReport()`, `SyncController.lastError`, and `controller.changeTracker`. Fatal codes (`auth`, `permission`, `schema`) are surfaced as `lastError`; transient network/timeouts are cleared by the next successful sync.
- `SyncController.clearLocalData()` to wipe rows, cursors, retry queue, pending commands and conflicts on sign-out/reset.
- `LocalDatabase.putAll(table, rows)`: inserts a page of rows in one transaction and marks them dirty (single `INSERT … ON CONFLICT DO UPDATE`, avoiding a `SELECT` per row).
- Optional `BulkFetchLocalDatabase.getByIds(table, ids, {includeDeleted})` with chunked `WHERE id IN (…)`; `ChangeTracker.getPendingChanges` uses it to remove the N+1 query (415 ms → 21 ms for 500 dirty rows).
- `tool/benchmark_sqlite_test.dart` micro-benchmark (insert loop vs `putAll`, pending-change enumeration).

### Performance
- 500-row bulk insert: 1 038 ms → 72 ms (≈14× faster) on SQLite FFI.
- Pending-change enumeration for 500 dirty rows: 415 ms → 21 ms (≈20× faster).

### Verification
- `dart format` clean, `flutter analyze` clean, **63/63** tests passing, `dart pub publish --dry-run` clean.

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
