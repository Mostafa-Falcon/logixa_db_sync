# logixa_db_sync Evaluation Report (v2.0.0)

## Executive Summary

`logixa_db_sync` v2.0.0 is a production-oriented, framework-agnostic offline-first synchronization package for Flutter (`SQLiteLocalDatabase` + `SupabaseRemote` + pluggable `LocalDatabase` / `RemoteDatabase` / `StorageAdapter` / `CryptoAdapter`).

During the comprehensive code audit and verification pass, the package passed initial static analysis and unit tests, and **9 real correctness, concurrency, Supabase compatibility, and lifecycle gaps** were identified and fixed with regression tests.

---

## 1. Quality & Readiness Scorecard

| Metric | Status | Notes |
| --- | --- | --- |
| **Static Analysis (`flutter analyze`)** | ✅ 0 issues | `very_good_analysis` + strict casts/inference/raw-types |
| **Example App Analysis** | ✅ 0 issues | Verified in `example/` |
| **Formatting (`dart format`)** | ✅ 100% formatted | All 32 Dart files compliant |
| **Dartdoc (`dart doc --dry-run`)** | ✅ 0 warnings, 0 errors | Full public API documented |
| **Publish Dry-Run (`dart pub publish --dry-run`)** | ✅ 0 warnings | 47 KB archive, valid `pubspec.yaml` & `LICENSE` & `CHANGELOG.md` |
| **Dependencies** | ✅ All direct deps up to date | Verified via `dart pub outdated` |
| **Automated Tests** | ✅ All passing | Covers SQLite FFI, SyncEngine, SyncController, crypto, concurrency, migrations |

---

## 2. Architecture Strengths

- **Clean layered contracts**: `LocalDatabase`, `RemoteDatabase`, `StorageAdapter`, and `CryptoAdapter` are cleanly decoupled from Flutter UI frameworks (`foundation.dart` only).
- **Durable offline queue**: `_sync_queue` in SQLite persists operations with idempotency keys, `not_before` timestamps, and exponential backoff + jitter.
- **Dirty-row tracking via `_sync_records`**: Avoids wall-clock skew bugs while preserving base `local_updated_at` timestamps for accurate conflict detection.
- **Per-table configuration & realtime**: `TableSyncConfig` supports `bidirectional`, `pullOnly`, `pushOnly`, column selection, transforms, and throttled Postgres Changes catch-up pulls.
- **SQL injection hardening**: `SqlIdentifier` validates table names, column names, and column definitions before SQL interpolation.
- **Metadata encryption**: `AesGcmCryptoAdapter` (PBKDF2-HMAC-SHA256 + AES-256-GCM with fresh 12-byte nonces) + `EncryptedStorageAdapter`.

---

## 3. Gaps Identified & Implemented Fixes

### 3.1 Supabase Timestamp Compatibility & Deterministic Pagination
- **Gap**: `SQLiteLocalDatabase` stores `updated_at` and `deleted_at` as epoch-millisecond integers, while `SupabaseRemote._sanitize` forwarded integers unchanged to Postgres `timestamptz` columns. `getChangesSince` also ordered only by `updated_at` without an `id` tie-breaker.
- **Fix**: `SupabaseRemote._sanitize` now converts integer `updated_at`/`deleted_at` values to UTC ISO-8601 strings, and `getChangesSince` adds `.order('id', ascending: true)`.

### 3.2 Microsecond Cursor Precision & SQLite Bool Comparison
- **Gap**: Persisting cursors in milliseconds truncated Postgres `timestamptz` microseconds, causing repeated re-downloads of the latest row; `_rowsDiffer` also treated SQLite `0`/`1` integers as different from Postgres `bool` values.
- **Fix**: `SyncEngine` now persists cursors as UTC ISO-8601 strings (microsecond precision, backwards-compatible with legacy millisecond integers) and `_rowsDiffer` compares `bool` vs `0`/`1` accurately.

### 3.3 Update Failure Swallowing & Retry Queue Integrity
- **Gap**: `_uploadRow` ran idempotent `getById` recovery on `update` failures as well as `insert` failures, silently swallowing failed updates when the remote row already existed. Failed retries also dropped `beforeUpload` transforms, ignored server-returned IDs on queued inserts, and left local tombstones behind after queued deletes.
- **Fix**: Scoped idempotent recovery strictly to `insert`, preserved `beforeUpload` payloads in `_enqueueFailedUpload`, recorded resolved `remoteId`s on queued inserts, and called `hardDelete` after queued deletes succeed.

### 3.4 Concurrency Serialization & Manual Conflict Protection
- **Gap**: `pullTable`, `pushTable`, `processQueue`, and `applyRemoteChange` bypassed `_activeSync`, allowing concurrent realtime catch-up pulls to race with `syncAll()`. Additionally, `ConflictResolution.manual` rows were still pushed during the same pass's push phase, overwriting remote changes before user resolution.
- **Fix**: Serialized all engine operations through an async FIFO gate (`_serialized`), added `_deferredConflictKeys` to hold `manual` conflicts out of `_pushTable` until `resolveConflict` is called, fixed `ConflictType.deleteUpdate` detection, and stopped counting unresolved `manual` conflicts in `conflictsResolved`.

### 3.5 Controller Lifecycle & External Storage Cursors
- **Gap**: `SyncController` loaded `tableCursors` from `StorageAdapter` on startup without ever persisting them back, could call `notifyListeners()` or close `_localDb` while a sync was still in flight during `dispose()`, and lacked `resetCursors()`.
- **Fix**: Persisted `tableCursors` via `SyncStorageAdapter`, added `SyncController.resetCursors()`, guarded `notifyListeners()` with `_disposed`, and awaited in-flight sync cancellation before closing `_localDb` in `dispose()`.

### 3.6 Non-Blocking Key Derivation & Real Migration Verification
- **Gap**: `AesGcmCryptoAdapter` ran 100,000 PBKDF2 iterations synchronously on construction (blocking the UI isolate), and the `onMigrate` test didn't exercise an actual `v1 -> v2` disk upgrade.
- **Fix**: Added `AesGcmCryptoAdapter.create()` (using `compute`) and `AesGcmCryptoAdapter.fromRawKey()`, fixed `preserveTimestamps` dirty tracking in `insert`, and added a real `v1 -> v2` file upgrade test.

---

## 4. Remaining Optional Future Enhancements

- **Custom Type Converters**: Built-in serialization helpers for nested JSON/List columns in SQLite tables.
- **Batch Remote Upserts**: Optional multi-row upsert endpoint on `RemoteDatabase` for very large initial uploads.
- **Full At-Rest DB Encryption**: Integration example with SQLCipher (`sqflite_sqlcipher`) for apps requiring encrypted application tables in addition to encrypted sync metadata.

---
*Evaluation & fixes completed on: 2026-12-25 — Package version: 2.0.0*
