# logixa_db_sync Development Roadmap (v2.0.0 -> v3.0.0)

> Baseline: `2.0.0` passes `flutter analyze --fatal-infos`, `dart format`, `dart doc --dry-run`, `dart pub publish --dry-run`, and 37 unit/FFI tests. See [evaluation_report.md](evaluation_report.md) for the v2.0.0 audit record.

## Phase 1: Infrastructure & Quality Hardening (Current)

- [x] Standardize `.github/workflows/ci.yml` with formatting, `--fatal-infos` analysis (package + example), tests, and `dart pub publish --dry-run`.
- [x] Exclude generated `doc/` output from the published archive in `.pubignore`.
- [ ] Enable `public_member_api_docs: true` in `analysis_options.yaml` and remove `deprecated_member_use: ignore`.
- [ ] Add `SupabaseRemote` contract/HTTP-mocked unit & integration tests (currently untested against real PostgREST/Realtime payloads).

## Phase 2: Offline Sync Audit & Engine Decoupling (Target: `3.0.0`)

Real-world usage in `location_erp_system` and `location_erp_mobile_app` currently bypasses `SyncEngine` with custom `erp_pending_rpc` / `mobile_queue` / `erp_json_cache` tables because the engine only models 1-to-1 row CRUD and pulls in Flutter, SQLite, and Supabase unconditionally.

### 2.1 Engine & Package Decoupling
- Split into layered packages (or clean entrypoints):
  - `logixa_db_sync_core` (Pure Dart: `SyncEngine`, `SyncQueue`, `CommandQueue`, `ConflictResolver`, `ChangeTracker`, `MemoryLocalDatabase`; replace `flutter/foundation.dart` `compute()` with `Isolate.run`, and decouple `SyncController` from Flutter `ChangeNotifier`).
  - `logixa_db_sync_sqlite` (`SQLiteLocalDatabase`).
  - `logixa_db_sync_supabase` (`SupabaseRemote` with `.rpc()` and batch `.upsert()`).
  - `logixa_db_sync` (Flutter integration wrapper + `NetworkMonitor`).

### 2.2 Production Capabilities Needed by Consumers
- **Durable Command / RPC Queue:** Support queued transactional RPCs (e.g. `create_order_transaction`, `record_inventory_movement_tx`) with FIFO ordering, idempotency keys, and exponential backoff.
- **Document / Snapshot Cache:** First-class schema-less JSON cache with TTL and optional AES-GCM encryption.
- **Keyset Pagination:** Replace `offset`-based `_pullTable` pagination with `(updated_at, id)` keyset cursors to prevent skipped/duplicated rows under concurrent writes.
- **Batch Remote Upserts:** Reduce N+1 network round-trips during large upload passes.

## Phase 3: Observability Integration

- Replace ad-hoc `SyncLogCallback` / `debugPrint` calls with the unified `logixa_logger` structured logging sink (with automatic sensitive-field redaction).
