import 'dart:async';
import 'dart:convert';

import 'package:logixa_db_sync/src/adapters/storage_adapter.dart';

/// TTL-aware, schema-less JSON document cache backed by [StorageAdapter].
///
/// Replaces ad-hoc SQLite JSON cache tables in offline-first apps and supports
/// optional encryption transparently when paired with [EncryptedStorageAdapter].
///
/// The cache keeps an in-memory index of tracked keys once the first
/// operation has loaded it, and every index update is serialized and
/// coalesced: a burst of concurrent writes costs one index read and one index
/// write instead of one pair per key. Concurrent [`putJson`] calls for the
/// same key therefore can never lose each other's index entry.
class DocumentCache {
  /// Creates a document cache backed by [storage].
  DocumentCache(this.storage, {this.namespace = 'logixa_doc_cache.'});

  /// Underlying storage adapter.
  final StorageAdapter storage;

  /// Key prefix applied to every cached document.
  final String namespace;

  static const String _indexKey = '__index__';

  List<String>? _index;
  Future<List<String>>? _loading;
  Future<void> _indexWrites = Future<void>.value();
  bool _indexDirty = false;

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
    final keys = (await _loadIndex()).toList();
    var removed = 0;
    final nowUs = DateTime.now().toUtc().microsecondsSinceEpoch;
    for (final key in keys) {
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
    final keys = (await _loadIndex()).toList();
    for (final key in keys) {
      await storage.remove(_fullKey(key));
    }
    await storage.remove(_fullKey(_indexKey));
    _index = <String>[];
  }

  /// Loads the tracked key list once and keeps it in memory afterwards.
  ///
  /// Concurrent callers share the same load; a corrupt index is treated as
  /// empty instead of making every cache read throw.
  Future<List<String>> _loadIndex() {
    final cached = _index;
    if (cached != null) return Future<List<String>>.value(cached);
    return _loading ??= _readIndex().whenComplete(() {
      _loading = null;
    });
  }

  Future<List<String>> _readIndex() async {
    final raw = await storage.loadString(_fullKey(_indexKey));
    var keys = <String>[];
    if (raw != null && raw.isNotEmpty) {
      try {
        final decoded = jsonDecode(raw);
        if (decoded is List) {
          keys = decoded.map((e) => e.toString()).toList();
        }
      } on FormatException {
        keys = <String>[];
      }
    }
    _index = keys;
    return keys;
  }

  Future<void> _trackKey(String key) async {
    final index = await _loadIndex();
    if (!index.contains(key)) {
      index.add(key);
      _indexDirty = true;
      await _flushIndex();
    }
  }

  Future<void> _untrackKey(String key) async {
    final index = await _loadIndex();
    if (index.remove(key)) {
      _indexDirty = true;
      await _flushIndex();
    }
  }

  /// Writes the current index to storage.
  ///
  /// Writes are serialized on [_indexWrites]. When several keys are tracked
  /// while a write is still in flight, the waiting callers await that write
  /// and then the next one persists the latest list, so a burst of concurrent
  /// `putJson` calls performs far fewer index writes than keys and never
  /// loses an entry.
  Future<void> _flushIndex() {
    final write = _indexWrites.catchError((Object _) {}).then((_) async {
      if (!_indexDirty) return;
      _indexDirty = false;
      await storage.saveString(_fullKey(_indexKey), jsonEncode(_index));
    });
    _indexWrites = write;
    return write;
  }
}
