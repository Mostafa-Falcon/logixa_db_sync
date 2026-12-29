import 'dart:async';

import 'package:logixa_db_sync/src/local/sql_identifier.dart';
import 'package:logixa_db_sync/src/models/conflict.dart';
import 'package:logixa_db_sync/src/models/remote_change.dart';
import 'package:logixa_db_sync/src/remote/remote_database.dart';
import 'package:supabase_flutter/supabase_flutter.dart';

/// Strategy used when deleting a remote row.
enum RemoteDeleteMode {
  /// Remove the row physically from the remote table.
  hard,

  /// Set `deleted_at` and let remote row-level policies handle tombstones.
  soft,
}

class _RealtimeBinding {
  _RealtimeBinding(this.channel, this.controller);

  final RealtimeChannel channel;
  final StreamController<RemoteChange> controller;
}

/// Supabase implementation of [RemoteDatabase] with realtime Postgres Changes,
/// keyset pagination, batch upserts, and RPC execution.
class SupabaseRemote
    implements KeysetRemoteDatabase, BatchRemoteDatabase, RpcRemoteDatabase {
  /// Creates a remote adapter using an initialized [SupabaseClient].
  SupabaseRemote(
    this._client, {
    this.deleteMode = RemoteDeleteMode.hard,
    this.schema = 'public',
  });

  final SupabaseClient _client;

  /// Remote deletion strategy.
  final RemoteDeleteMode deleteMode;

  /// Postgres schema monitored by realtime subscriptions.
  final String schema;

  final Map<String, _RealtimeBinding> _bindings = {};
  bool _connected = false;
  bool _disposed = false;

  @override
  bool get isConnected => _connected && !_disposed;

  @override
  Future<void> connect() async {
    _connected = true;
  }

  @override
  Future<void> disconnect() async {
    for (final name in _bindings.keys.toList()) {
      await unsubscribe(name);
    }
    _connected = false;
  }

  @override
  Future<List<Map<String, dynamic>>> getChangesSince(
    String tableName,
    DateTime since, {
    required int limit,
    int offset = 0,
    List<String>? columns,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final sinceIso = since.toUtc().toIso8601String();
    final select = _selectColumns(columns);
    final response = await _client
        .from(table)
        .select(select)
        .or(_changedAfterFilter(sinceIso))
        .order(_changeOrderColumn, ascending: true)
        .order('id', ascending: true)
        .range(offset, offset + limit - 1);
    return List<Map<String, dynamic>>.from(response);
  }

  @override
  Future<List<Map<String, dynamic>>> getChangesAfter(
    String tableName,
    DateTime since, {
    required int limit,
    String? afterId,
    List<String>? columns,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final sinceIso = since.toUtc().toIso8601String();
    final select = _selectColumns(columns);
    final filter = afterId == null
        ? _changedAfterFilter(sinceIso)
        : '$_changeOrderColumn.gt."$sinceIso",'
              'and($_changeOrderColumn.eq."$sinceIso",id.gt."$afterId")';
    final response = await _client
        .from(table)
        .select(select)
        .or(filter)
        .order(_changeOrderColumn, ascending: true)
        .order('id', ascending: true)
        .limit(limit);
    return List<Map<String, dynamic>>.from(response);
  }

  /// Column the pull cursor is ordered by.
  ///
  /// The engine advances its cursor from `max(updated_at, deleted_at)` (see
  /// `SyncEngine._rowChangeTime`), so the remote query must page on the exact
  /// same value. Paging on `updated_at` alone silently skips soft-deleted rows
  /// whose `deleted_at` is newer than their last edit, because the cursor
  /// already points past their `updated_at`.
  static const String _changeOrderColumn = 'deleted_at';

  /// Filter matching rows changed after [sinceIso].
  ///
  /// A row is a change when either its `updated_at` or its `deleted_at` is
  /// newer than the cursor; `deleted_at` is null for live rows, and Postgres
  /// treats a comparison against null as false, so live rows still match on
  /// `updated_at`.
  String _changedAfterFilter(String sinceIso) =>
      'updated_at.gt."$sinceIso",$_changeOrderColumn.gt."$sinceIso"';

  @override
  Future<List<String>> upsertBatch(
    String tableName,
    List<Map<String, dynamic>> rows,
  ) async {
    if (rows.isEmpty) return const [];
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final payloads = rows.map(_sanitize).toList();
    final response = await _client
        .from(table)
        .upsert(payloads, onConflict: 'id')
        .select('id');
    return List<Map<String, dynamic>>.from(response)
        .map((r) => r['id'].toString())
        .toList();
  }

  @override
  Future<dynamic> executeRpc(
    String functionName, {
    Map<String, dynamic>? params,
  }) async {
    final fn = SqlIdentifier.validate(functionName, label: 'functionName');
    return _client.rpc<dynamic>(
      fn,
      params: params == null ? null : _sanitize(params),
    );
  }

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final payload = _sanitize(data);
    if (idempotencyKey != null && !payload.containsKey('id')) {
      payload['id'] = idempotencyKey;
    }
    final response = await _client
        .from(table)
        .insert(payload)
        .select('id')
        .single();
    return response['id'].toString();
  }

  @override
  Future<int> update(
    String tableName,
    String remoteId,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final response = await _client
        .from(table)
        .update(_sanitize(data))
        .eq('id', remoteId)
        .select('id');
    return response.length;
  }

  @override
  Future<int> delete(String tableName, String remoteId) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    if (deleteMode == RemoteDeleteMode.soft) {
      final response = await _client
          .from(table)
          .update({'deleted_at': DateTime.now().toUtc().toIso8601String()})
          .eq('id', remoteId)
          .select('id');
      return response.length;
    }
    final response = await _client
        .from(table)
        .delete()
        .eq('id', remoteId)
        .select('id');
    return response.length;
  }

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String remoteId, {
    List<String>? columns,
  }) async {
    final table = SqlIdentifier.validate(tableName, label: 'tableName');
    final response = await _client
        .from(table)
        .select(_selectColumns(columns))
        .eq('id', remoteId)
        .maybeSingle();
    return response == null ? null : Map<String, dynamic>.from(response);
  }

  @override
  Future<Conflict?> detectConflict(
    String tableName,
    String localId,
    Map<String, dynamic> localData, {
    DateTime? localUpdatedAt,
    String? remoteId,
  }) async {
    final remoteRecord = await getById(tableName, remoteId ?? localId);
    if (remoteRecord == null) return null;
    final remoteUpdatedAt = _parseTimestamp(remoteRecord['updated_at']);
    final localUpdated = localUpdatedAt ?? DateTime.now();
    if (remoteUpdatedAt == null || !remoteUpdatedAt.isAfter(localUpdated)) {
      return null;
    }
    return Conflict(
      id: '${tableName}_${remoteId ?? localId}',
      tableName: tableName,
      localId: localId,
      remoteId: remoteRecord['id']?.toString(),
      type: ConflictType.updateUpdate,
      localData: localData,
      remoteData: remoteRecord,
      localUpdatedAt: localUpdated,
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
    if (_disposed) {
      throw StateError('SupabaseRemote has been disposed');
    }
    final channel = channelName ?? 'logixa_db_sync_realtime';
    final existing = _bindings[channel];
    if (existing != null) {
      return existing.controller.stream;
    }

    final controller = StreamController<RemoteChange>.broadcast();
    final realtimeChannel = _client.channel(channel);
    for (final rawTable in tables) {
      final table = SqlIdentifier.validate(rawTable, label: 'tableName');
      realtimeChannel.onPostgresChanges(
        event: PostgresChangeEvent.all,
        schema: schema,
        table: table,
        callback: (payload) {
          if (controller.isClosed) return;
          final data = payload.eventType == PostgresChangeEvent.delete
              ? payload.oldRecord
              : payload.newRecord;
          final change = RemoteChange(
            tableName: payload.table.isEmpty ? table : payload.table,
            type: _mapEvent(payload.eventType),
            recordId: (data['id'] ?? payload.oldRecord['id'] ?? '').toString(),
            data: data.isEmpty ? null : Map<String, dynamic>.from(data),
            timestamp: payload.commitTimestamp,
          );
          controller.add(change);
        },
      );
    }
    realtimeChannel.subscribe();
    _bindings[channel] = _RealtimeBinding(realtimeChannel, controller);
    return controller.stream;
  }

  @override
  Future<void> unsubscribe(String channelName) async {
    final binding = _bindings.remove(channelName);
    if (binding == null) return;
    await binding.channel.unsubscribe();
    await binding.controller.close();
  }

  @override
  Future<void> dispose() async {
    await disconnect();
    _disposed = true;
  }

  static const Set<String> _timestampColumns = {'updated_at', 'deleted_at'};

  Map<String, dynamic> _sanitize(Map<String, dynamic> data) {
    final clean = <String, dynamic>{};
    for (final entry in data.entries) {
      if (entry.key.startsWith('_')) continue;
      final value = entry.value;
      if (value is DateTime) {
        clean[entry.key] = value.toUtc().toIso8601String();
      } else if (value is int && _timestampColumns.contains(entry.key)) {
        // Local stores keep sync timestamps as epoch ms; Supabase expects ISO-8601.
        clean[entry.key] = DateTime.fromMillisecondsSinceEpoch(
          value,
          isUtc: true,
        ).toIso8601String();
      } else {
        clean[entry.key] = value;
      }
    }
    return clean;
  }

  String _selectColumns(List<String>? columns) =>
      columns == null || columns.isEmpty
      ? '*'
      : columns.map(SqlIdentifier.validate).join(',');

  RemoteChangeType _mapEvent(PostgresChangeEvent event) {
    switch (event) {
      case PostgresChangeEvent.insert:
        return RemoteChangeType.insert;
      case PostgresChangeEvent.update:
        return RemoteChangeType.update;
      case PostgresChangeEvent.delete:
        return RemoteChangeType.delete;
      case PostgresChangeEvent.all:
        return RemoteChangeType.update;
    }
  }

  DateTime? _parseTimestamp(Object? value) {
    if (value == null) return null;
    if (value is DateTime) return value;
    if (value is num) {
      return DateTime.fromMillisecondsSinceEpoch(value.toInt());
    }
    return DateTime.tryParse(value.toString());
  }
}
