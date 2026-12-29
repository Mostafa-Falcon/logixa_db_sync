import 'dart:async';

import 'package:logixa_db_sync/logixa_db_sync.dart';

/// In-memory [RemoteDatabase] double with failure injection and realtime events.
class FakeRemoteDatabase
    implements KeysetRemoteDatabase, BatchRemoteDatabase, RpcRemoteDatabase {
  FakeRemoteDatabase();

  final Map<String, Map<String, Map<String, dynamic>>> tables = {};
  final StreamController<RemoteChange> _changes =
      StreamController<RemoteChange>.broadcast();
  final Map<String, StreamSubscription<RemoteChange>> _subscriptions = {};
  final List<(String functionName, Map<String, dynamic>? params)> rpcCalls = [];
  final Map<String, Future<dynamic> Function(Map<String, dynamic>? params)>
  rpcHandlers = {};

  @override
  bool isConnected = true;
  bool failInsert = false;
  bool failNextInsert = false;
  bool failNextUpdate = false;
  bool failNextDelete = false;
  bool failNextBatch = false;
  Duration simulatedLatency = Duration.zero;
  int insertCalls = 0;
  int updateCalls = 0;
  int deleteCalls = 0;
  int batchUpsertCalls = 0;
  int getChangesAfterCalls = 0;
  DateTime? lastSince;
  String? lastChannel;

  /// Optional hook invoked before each `getChangesAfter` page is served; used
  /// by tests to simulate a connection loss or a concurrent remote write in a
  /// deterministic way.
  void Function(String tableName, DateTime since, String? afterId)?
  onGetChangesAfter;

  @override
  Future<void> connect() async {}

  @override
  Future<void> disconnect() async {}

  @override
  Future<List<Map<String, dynamic>>> getChangesSince(
    String tableName,
    DateTime since, {
    required int limit,
    int offset = 0,
    List<String>? columns,
  }) async {
    lastSince = since;
    await _latency();
    final sinceUs = since.microsecondsSinceEpoch;
    final rows = tables[tableName]?.values.where((row) {
      return _changeTimeUs(row) > sinceUs;
    }).toList();
    if (rows == null) return [];
    rows.sort(_byChangeOrder);
    return rows
        .skip(offset)
        .take(limit)
        .map(Map<String, dynamic>.from)
        .toList();
  }

  @override
  Future<List<Map<String, dynamic>>> getChangesAfter(
    String tableName,
    DateTime since, {
    required int limit,
    String? afterId,
    List<String>? columns,
  }) async {
    lastSince = since;
    getChangesAfterCalls++;
    onGetChangesAfter?.call(tableName, since, afterId);
    await _latency();
    final sinceUs = since.microsecondsSinceEpoch;
    final rows = tables[tableName]?.values.where((row) {
      final change = _changeTimeUs(row);
      // Rows strictly after the cursor timestamp are included. Rows sharing
      // the cursor timestamp are included when no id tie-break is supplied
      // (the cursor has not consumed any row at that instant yet, so the
      // tie group is re-read) or when their id sorts after the tie-break.
      if (change > sinceUs) return true;
      if (change == sinceUs) {
        return afterId == null || row['id'].toString().compareTo(afterId) > 0;
      }
      return false;
    }).toList();
    if (rows == null) return [];
    rows.sort(_byChangeOrder);
    return rows.take(limit).map(Map<String, dynamic>.from).toList();
  }

  /// Effective change timestamp: `max(updated_at, deleted_at)`, matching
  /// [remoteRowChangeTime] and the keyset order the engine pages by.
  static int _changeTimeUs(Map<String, dynamic> row) {
    final updated = _toUs(row['updated_at']);
    final deleted = _toUs(row['deleted_at']);
    return updated >= deleted ? updated : deleted;
  }

  static int _byChangeOrder(Map<String, dynamic> a, Map<String, dynamic> b) {
    final byTime = _changeTimeUs(a).compareTo(_changeTimeUs(b));
    if (byTime != 0) return byTime;
    return a['id'].toString().compareTo(b['id'].toString());
  }

  @override
  Future<List<String>> upsertBatch(
    String tableName,
    List<Map<String, dynamic>> rows,
  ) async {
    batchUpsertCalls++;
    await _latency();
    if (failNextBatch) {
      failNextBatch = false;
      throw Exception('Remote batch upsert failed');
    }
    final ids = <String>[];
    final now = DateTime.now().millisecondsSinceEpoch;
    for (final data in rows) {
      final id = (data['id'] ?? 'remote_batch_${ids.length}').toString();
      tables.putIfAbsent(tableName, () => {})[id] = {
        ...data,
        'id': id,
        'updated_at': now,
      };
      ids.add(id);
    }
    return ids;
  }

  @override
  Future<dynamic> executeRpc(
    String functionName, {
    Map<String, dynamic>? params,
  }) async {
    await _latency();
    rpcCalls.add((
      functionName,
      params == null ? null : Map<String, dynamic>.from(params),
    ));
    final handler = rpcHandlers[functionName];
    if (handler != null) {
      return handler(params);
    }
    return {'ok': true};
  }

  static int _toUs(Object? value) {
    if (value == null) return 0;
    if (value is DateTime) return value.microsecondsSinceEpoch;
    if (value is num) return value.toInt() * 1000;
    return DateTime.tryParse(value.toString())?.microsecondsSinceEpoch ?? 0;
  }

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    insertCalls++;
    await _latency();
    if (failInsert) {
      throw Exception('Remote insert failed');
    }
    if (failNextInsert) {
      failNextInsert = false;
      throw Exception('Remote insert failed');
    }
    final id = (data['id'] ?? idempotencyKey ?? 'remote_$insertCalls')
        .toString();
    final now = DateTime.now().millisecondsSinceEpoch;
    tables.putIfAbsent(tableName, () => {})[id] = {
      ...data,
      'id': id,
      'updated_at': now,
    };
    return id;
  }

  @override
  Future<int> update(
    String tableName,
    String remoteId,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    updateCalls++;
    await _latency();
    if (failNextUpdate) {
      failNextUpdate = false;
      throw Exception('Remote update failed');
    }
    final table = tables[tableName];
    if (table == null || !table.containsKey(remoteId)) return 0;
    table[remoteId] = {
      ...table[remoteId]!,
      ...data,
      'id': remoteId,
      'updated_at': DateTime.now().millisecondsSinceEpoch,
    };
    return 1;
  }

  @override
  Future<int> delete(String tableName, String remoteId) async {
    deleteCalls++;
    await _latency();
    if (failNextDelete) {
      failNextDelete = false;
      throw Exception('Remote delete failed');
    }
    return tables[tableName]?.remove(remoteId) == null ? 0 : 1;
  }

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String remoteId, {
    List<String>? columns,
  }) async {
    await _latency();
    final row = tables[tableName]?[remoteId];
    return row == null ? null : Map<String, dynamic>.from(row);
  }

  @override
  Future<Conflict?> detectConflict(
    String tableName,
    String localId,
    Map<String, dynamic> localData, {
    DateTime? localUpdatedAt,
    String? remoteId,
  }) async {
    final remote = await getById(tableName, remoteId ?? localId);
    if (remote == null) return null;
    final remoteUpdatedAt = DateTime.fromMillisecondsSinceEpoch(
      (remote['updated_at'] as num).toInt(),
    );
    if (localUpdatedAt == null || !remoteUpdatedAt.isAfter(localUpdatedAt)) {
      return null;
    }
    return Conflict(
      id: '${tableName}_$localId',
      tableName: tableName,
      localId: localId,
      type: ConflictType.updateUpdate,
      localData: localData,
      remoteData: remote,
      localUpdatedAt: localUpdatedAt,
      remoteUpdatedAt: remoteUpdatedAt,
      detectedAt: DateTime.now(),
      suggestedResolution: ConflictResolution.lastWriteWins,
    );
  }

  @override
  Stream<RemoteChange> subscribeToChanges(
    Iterable<String> tables, {
    String? channelName,
  }) {
    lastChannel = channelName;
    return _changes.stream;
  }

  @override
  Future<void> unsubscribe(String channelName) async {
    await _subscriptions.remove(channelName)?.cancel();
  }

  @override
  Future<void> dispose() async {
    for (final sub in _subscriptions.values) {
      await sub.cancel();
    }
    _subscriptions.clear();
    await _changes.close();
  }

  /// Simulates a row inserted or updated on another client.
  Map<String, dynamic> putRemote(
    String tableName,
    Map<String, dynamic> row, {
    bool emit = false,
    int? timestampMs,
  }) {
    final id = row['id'].toString();
    final now = timestampMs ?? DateTime.now().millisecondsSinceEpoch;
    final stored = {...row, 'id': id, 'updated_at': now};
    tables.putIfAbsent(tableName, () => {})[id] = stored;
    if (emit) {
      _changes.add(
        RemoteChange(
          tableName: tableName,
          type: RemoteChangeType.update,
          recordId: id,
          data: Map<String, dynamic>.from(stored),
          timestamp: DateTime.fromMillisecondsSinceEpoch(now),
        ),
      );
    }
    return stored;
  }

  /// Simulates a row deleted on another client.
  void deleteRemote(String tableName, String id, {bool emit = false}) {
    tables[tableName]?.remove(id);
    if (emit) {
      _changes.add(
        RemoteChange(
          tableName: tableName,
          type: RemoteChangeType.delete,
          recordId: id,
          timestamp: DateTime.now(),
        ),
      );
    }
  }

  Future<void> _latency() => simulatedLatency == Duration.zero
      ? Future<void>.value()
      : Future<void>.delayed(simulatedLatency);
}
