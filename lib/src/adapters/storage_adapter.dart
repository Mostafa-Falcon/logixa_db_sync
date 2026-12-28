import 'dart:convert';

import 'package:logixa_db_sync/src/adapters/crypto_adapter.dart';
import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/models/sync_status.dart';

/// Generic key-value storage contract for sync state and settings.
abstract interface class StorageAdapter {
  /// Stores a string value under [key].
  Future<void> saveString(String key, String value);

  /// Loads a string value stored under [key], or null when absent.
  Future<String?> loadString(String key);

  /// Stores a JSON object under [key].
  Future<void> saveJson(String key, Map<String, dynamic> value);

  /// Loads a JSON object stored under [key], or null when absent.
  Future<Map<String, dynamic>?> loadJson(String key);

  /// Removes [key] from storage.
  Future<void> remove(String key);

  /// Whether [key] exists in storage.
  Future<bool> containsKey(String key);
}

/// In-memory [StorageAdapter] intended for tests and ephemeral prototypes.
class MemoryStorageAdapter implements StorageAdapter {
  final Map<String, String> _store = {};

  @override
  Future<void> saveString(String key, String value) async {
    _store[key] = value;
  }

  @override
  Future<String?> loadString(String key) async => _store[key];

  @override
  Future<void> saveJson(String key, Map<String, dynamic> value) async {
    _store[key] = jsonEncode(value);
  }

  @override
  Future<Map<String, dynamic>?> loadJson(String key) async {
    final raw = _store[key];
    if (raw == null) return null;
    final decoded = jsonDecode(raw);
    return decoded is Map<String, dynamic> ? decoded : null;
  }

  @override
  Future<void> remove(String key) async {
    _store.remove(key);
  }

  @override
  Future<bool> containsKey(String key) async => _store.containsKey(key);
}

/// Wraps a [StorageAdapter] with [CryptoAdapter] encryption at rest.
class EncryptedStorageAdapter implements StorageAdapter {
  /// Creates an encrypted storage decorator.
  EncryptedStorageAdapter(this._inner, this._crypto);

  final StorageAdapter _inner;
  final CryptoAdapter _crypto;

  @override
  Future<void> saveString(String key, String value) async =>
      _inner.saveString(key, await _crypto.encrypt(value));

  @override
  Future<String?> loadString(String key) async {
    final raw = await _inner.loadString(key);
    if (raw == null) return null;
    return _crypto.decrypt(raw);
  }

  @override
  Future<void> saveJson(String key, Map<String, dynamic> value) =>
      saveString(key, jsonEncode(value));

  @override
  Future<Map<String, dynamic>?> loadJson(String key) async {
    final raw = await loadString(key);
    if (raw == null) return null;
    final decoded = jsonDecode(raw);
    return decoded is Map<String, dynamic> ? decoded : null;
  }

  @override
  Future<void> remove(String key) => _inner.remove(key);

  @override
  Future<bool> containsKey(String key) => _inner.containsKey(key);
}

/// Typed persistence of sync controller state on top of [StorageAdapter].
class SyncStorageAdapter {
  /// Creates a typed sync state store backed by [storage].
  SyncStorageAdapter(this.storage);

  /// Underlying key-value storage.
  final StorageAdapter storage;

  static const String _lastSyncKey = 'logixa_db_sync.last_sync_time';
  static const String _statusKey = 'logixa_db_sync.status';
  static const String _cursorsKey = 'logixa_db_sync.table_cursors';

  /// Loads the timestamp of the last successful full synchronization.
  Future<DateTime?> loadLastSyncTime() async {
    final raw = await storage.loadString(_lastSyncKey);
    if (raw == null) return null;
    final us = int.tryParse(raw);
    return us == null ? null : DateTime.fromMicrosecondsSinceEpoch(us);
  }

  /// Persists the timestamp of the last successful full synchronization.
  Future<void> saveLastSyncTime(DateTime time) =>
      storage.saveString(_lastSyncKey, time.microsecondsSinceEpoch.toString());

  /// Loads the last known [SyncStatus].
  Future<SyncStatus?> loadSyncStatus() async {
    final raw = await storage.loadString(_statusKey);
    if (raw == null) return null;
    final index = int.tryParse(raw);
    if (index == null || index < 0 || index >= SyncStatus.values.length) {
      return null;
    }
    return SyncStatus.values[index];
  }

  /// Persists [status].
  Future<void> saveSyncStatus(SyncStatus status) =>
      storage.saveString(_statusKey, status.index.toString());

  /// Loads per-table remote cursors keyed by table name.
  Future<Map<String, DateTime>> loadTableCursors() async {
    final json = await storage.loadJson(_cursorsKey);
    if (json == null) return {};
    return json.map(
      (key, value) => MapEntry(
        key,
        DateTime.fromMicrosecondsSinceEpoch((value as num).toInt()),
      ),
    );
  }

  /// Persists per-table remote cursors keyed by table name.
  Future<void> saveTableCursors(Map<String, DateTime> cursors) =>
      storage.saveJson(
        _cursorsKey,
        cursors.map(
          (key, value) => MapEntry(key, value.microsecondsSinceEpoch),
        ),
      );

  /// Clears all persisted sync state.
  Future<void> clear() async {
    await storage.remove(_lastSyncKey);
    await storage.remove(_statusKey);
    await storage.remove(_cursorsKey);
  }
}

/// [SyncStorageAdapter] backed by an in-memory map.
class MemorySyncStorageAdapter extends SyncStorageAdapter {
  /// Creates an in-memory sync state store.
  MemorySyncStorageAdapter() : super(MemoryStorageAdapter());
}

/// Adapts [LocalDatabase] metadata key-value storage (`getMeta`/`setMeta`) to
/// the [StorageAdapter] contract, allowing `DocumentCache` and `CommandQueue`
/// to persist durably inside SQLite without extra tables.
class LocalMetaStorageAdapter implements StorageAdapter {
  /// Creates a metadata-backed storage adapter over [localDb].
  const LocalMetaStorageAdapter(this.localDb);

  /// Underlying local database.
  final LocalDatabase localDb;

  @override
  Future<void> saveString(String key, String value) =>
      localDb.setMeta(key, value);

  @override
  Future<String?> loadString(String key) => localDb.getMeta(key);

  @override
  Future<void> saveJson(String key, Map<String, dynamic> value) =>
      localDb.setMeta(key, jsonEncode(value));

  @override
  Future<Map<String, dynamic>?> loadJson(String key) async {
    final raw = await localDb.getMeta(key);
    if (raw == null) return null;
    final decoded = jsonDecode(raw);
    return decoded is Map<String, dynamic> ? decoded : null;
  }

  @override
  Future<void> remove(String key) => localDb.removeMeta(key);

  @override
  Future<bool> containsKey(String key) async =>
      await localDb.getMeta(key) != null;
}
