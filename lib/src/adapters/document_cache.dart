import 'dart:convert';

import 'package:logixa_db_sync/src/adapters/storage_adapter.dart';

/// TTL-aware, schema-less JSON document cache backed by [StorageAdapter].
///
/// Replaces ad-hoc SQLite JSON cache tables in offline-first apps and supports
/// optional encryption transparently when paired with [EncryptedStorageAdapter].
class DocumentCache {
  /// Creates a document cache backed by [storage].
  DocumentCache(this.storage, {this.namespace = 'logixa_doc_cache.'});

  /// Underlying storage adapter.
  final StorageAdapter storage;

  /// Key prefix applied to every cached document.
  final String namespace;

  static const String _indexKey = '__index__';

  String _fullKey(String key) => '$namespace$key';

  /// Stores any JSON-encodable [value] under [key] with an optional [ttl].
  Future<void> putJson(String key, Object? value, {Duration? ttl}) async {
    final nowUs = DateTime.now().toUtc().microsecondsSinceEpoch;
    final expiresAtUs = ttl == null ? null : nowUs + ttl.inMicroseconds;
    await storage.saveJson(_fullKey(key), {
      'v': value,
      'updatedAt': nowUs,
      if (expiresAtUs != null) 'expiresAt': expiresAtUs,
    });
    await _trackKey(key);
  }

  /// Reads a cached JSON value under [key], returning null when missing or expired.
  Future<Object?> getJson(String key) async {
    final envelope = await storage.loadJson(_fullKey(key));
    if (envelope == null) return null;
    final expiresAt = (envelope['expiresAt'] as num?)?.toInt();
    if (expiresAt != null &&
        DateTime.now().toUtc().microsecondsSinceEpoch > expiresAt) {
      await remove(key);
      return null;
    }
    return envelope['v'];
  }

  /// Reads a cached JSON object map under [key], or null if missing/expired/wrong type.
  Future<Map<String, dynamic>?> getMap(String key) async {
    final value = await getJson(key);
    return value is Map ? Map<String, dynamic>.from(value) : null;
  }

  /// Reads a cached JSON list of maps under [key], returning an empty list when absent.
  Future<List<Map<String, dynamic>>> getList(String key) async {
    final value = await getJson(key);
    if (value is! List) return const [];
    return value
        .whereType<Map<Object?, Object?>>()
        .map(Map<String, dynamic>.from)
        .toList();
  }

  /// Removes a single cached document by [key].
  Future<void> remove(String key) async {
    await storage.remove(_fullKey(key));
    await _untrackKey(key);
  }

  /// Removes every expired document tracked by this cache and returns the count.
  Future<int> clearExpired() async {
    final keys = await _loadIndex();
    var removed = 0;
    final nowUs = DateTime.now().toUtc().microsecondsSinceEpoch;
    for (final key in keys.toList()) {
      final envelope = await storage.loadJson(_fullKey(key));
      if (envelope == null) {
        await _untrackKey(key);
        continue;
      }
      final expiresAt = (envelope['expiresAt'] as num?)?.toInt();
      if (expiresAt != null && nowUs > expiresAt) {
        await remove(key);
        removed++;
      }
    }
    return removed;
  }

  /// Removes all tracked documents in this namespace.
  Future<void> clearAll() async {
    final keys = await _loadIndex();
    for (final key in keys) {
      await storage.remove(_fullKey(key));
    }
    await storage.remove(_fullKey(_indexKey));
  }

  Future<List<String>> _loadIndex() async {
    final raw = await storage.loadString(_fullKey(_indexKey));
    if (raw == null || raw.isEmpty) return [];
    final decoded = jsonDecode(raw);
    return decoded is List ? decoded.map((e) => e.toString()).toList() : [];
  }

  Future<void> _trackKey(String key) async {
    final keys = await _loadIndex();
    if (!keys.contains(key)) {
      keys.add(key);
      await storage.saveString(_fullKey(_indexKey), jsonEncode(keys));
    }
  }

  Future<void> _untrackKey(String key) async {
    final keys = await _loadIndex();
    if (keys.remove(key)) {
      await storage.saveString(_fullKey(_indexKey), jsonEncode(keys));
    }
  }
}
