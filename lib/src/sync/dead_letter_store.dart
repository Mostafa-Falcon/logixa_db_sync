import 'dart:convert';

import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/models/sync_command.dart';
import 'package:logixa_db_sync/src/models/sync_error.dart';
import 'package:logixa_db_sync/src/models/sync_operation.dart';

/// A queued operation or command that exhausted its retries or hit a fatal
/// error and was moved out of the active queues.
///
/// Without this record the engine simply deleted the item, so a row that
/// failed to upload (for example because of a permission or schema error)
/// silently disappeared from the queue and from every diagnostic surface.
class DeadLetter {
  /// Creates a dead-letter entry.
  const DeadLetter({
    required this.id,
    required this.kind,
    required this.tableName,
    required this.error,
    required this.failedAt,
    required this.retryCount,
    this.data,
    this.localId,
    this.remoteId,
    this.commandName,
    this.params,
  });

  /// Stable identifier of the dead-lettered item (operation or command id).
  final String id;

  /// Whether the entry came from the operation queue or the command queue.
  final DeadLetterKind kind;

  /// Target table for operations (empty for commands).
  final String tableName;

  /// Human-readable failure description.
  final String error;

  /// When the item was moved to the dead-letter store.
  final DateTime failedAt;

  /// Number of attempts made before giving up.
  final int retryCount;

  /// Upload payload for operations.
  final Map<String, dynamic>? data;

  /// Local row identifier for operations.
  final String? localId;

  /// Remote row identifier for operations.
  final String? remoteId;

  /// RPC/handler name for commands.
  final String? commandName;

  /// Command parameters.
  final Map<String, dynamic>? params;

  /// Serializes this entry to JSON.
  Map<String, dynamic> toJson() => <String, dynamic>{
    'id': id,
    'kind': kind.name,
    'tableName': tableName,
    'error': error,
    'failedAt': failedAt.microsecondsSinceEpoch,
    'retryCount': retryCount,
    if (data != null) 'data': data,
    if (localId != null) 'localId': localId,
    if (remoteId != null) 'remoteId': remoteId,
    if (commandName != null) 'commandName': commandName,
    if (params != null) 'params': params,
  };

  /// Restores an entry from JSON.
  static DeadLetter? fromJson(Map<String, dynamic> json) {
    final id = json['id']?.toString();
    final kindName = json['kind']?.toString();
    final failedAt = (json['failedAt'] as num?)?.toInt();
    if (id == null || kindName == null || failedAt == null) return null;
    final kind = DeadLetterKind.values.firstWhere(
      (value) => value.name == kindName,
      orElse: () => DeadLetterKind.operation,
    );
    final rawData = json['data'];
    final rawParams = json['params'];
    return DeadLetter(
      id: id,
      kind: kind,
      tableName: json['tableName']?.toString() ?? '',
      error: json['error']?.toString() ?? '',
      failedAt: DateTime.fromMicrosecondsSinceEpoch(failedAt),
      retryCount: (json['retryCount'] as num?)?.toInt() ?? 0,
      data: rawData is Map ? Map<String, dynamic>.from(rawData) : null,
      localId: json['localId']?.toString(),
      remoteId: json['remoteId']?.toString(),
      commandName: json['commandName']?.toString(),
      params: rawParams is Map ? Map<String, dynamic>.from(rawParams) : null,
    );
  }
}

/// Kind of a [DeadLetter] entry.
enum DeadLetterKind {
  /// A [SyncOperation] from the durable retry queue.
  operation,

  /// A [SyncCommand] from the command queue.
  command,
}

/// Durable, bounded store of items that could not be delivered.
///
/// Entries are persisted in [LocalDatabase] metadata so they survive restarts
/// and can be inspected or replayed by the host application.
class DeadLetterStore {
  /// Creates a store backed by [localDb].
  DeadLetterStore(
    this.localDb, {
    this.storageKey = 'logixa_db_sync.dead_letters',
    this.maxEntries = 200,
  });

  /// Database used for persistence.
  final LocalDatabase localDb;

  /// Metadata key holding the serialized list.
  final String storageKey;

  /// Maximum number of entries retained; the oldest are evicted first.
  final int maxEntries;

  final List<DeadLetter> _entries = <DeadLetter>[];
  Future<void> _mutations = Future<void>.value();

  /// Unmodifiable snapshot of dead-lettered items, oldest first.
  List<DeadLetter> get entries => List<DeadLetter>.unmodifiable(_entries);

  /// Loads persisted entries.
  Future<void> load() => _serialized(_load);

  Future<void> _load() async {
    _entries.clear();
    final raw = await localDb.getMeta(storageKey);
    if (raw == null || raw.isEmpty) return;
    try {
      final decoded = jsonDecode(raw);
      if (decoded is! List) return;
      for (final item in decoded) {
        if (item is Map) {
          final entry = DeadLetter.fromJson(Map<String, dynamic>.from(item));
          if (entry != null) _entries.add(entry);
        }
      }
    } on FormatException {
      // Corrupt metadata should never break synchronization.
      _entries.clear();
    }
  }

  /// Records a failed [operation].
  Future<void> recordOperation(SyncOperation operation, SyncError error) =>
      _record(
        DeadLetter(
          id: operation.id,
          kind: DeadLetterKind.operation,
          tableName: operation.tableName,
          error: error.message,
          failedAt: DateTime.now(),
          retryCount: operation.retryCount,
          data: operation.data,
          localId: operation.localId,
          remoteId: operation.remoteId,
        ),
      );

  /// Records a failed [command].
  Future<void> recordCommand(SyncCommand command, SyncError error) => _record(
    DeadLetter(
      id: command.id,
      kind: DeadLetterKind.command,
      tableName: '',
      error: error.message,
      failedAt: DateTime.now(),
      retryCount: command.retryCount,
      commandName: command.commandName,
      params: command.params,
    ),
  );

  /// Removes a dead-letter entry by [id].
  ///
  /// Persistence-first: the entry stays visible in memory if the storage
  /// write fails, so the session never hides an item that is still stored.
  Future<void> remove(String id) => _serialized(() async {
    final next = _entries.where((entry) => entry.id != id).toList();
    await _writeSnapshot(next);
    _replace(next);
  });

  /// Removes all dead-letter entries.
  Future<void> clear() => _serialized(() async {
    await localDb.removeMeta(storageKey);
    _entries.clear();
  });

  Future<void> _record(DeadLetter entry) => _serialized(() async {
    // Replace a previous entry for the same item so retries do not accumulate.
    final next = _entries.where((existing) => existing.id != entry.id).toList()
      ..add(entry)
      ..sort((a, b) => a.failedAt.compareTo(b.failedAt));
    // Bound the list to the newest entries by [failedAt], so one late-arriving
    // record cannot evict a newer failure the host has not seen yet.
    if (next.length > maxEntries) {
      next.removeRange(0, next.length - maxEntries);
    }
    await _writeSnapshot(next);
    _replace(next);
  });

  /// Runs [action] after every previously started mutation settled.
  ///
  /// Serializing the whole read-modify-persist-commit sequence means two
  /// concurrent records cannot both start from the same snapshot and drop one
  /// another. A failed mutation does not block the ones queued behind it.
  Future<T> _serialized<T>(Future<T> Function() action) {
    final result = _mutations.catchError((Object _) {}).then((_) => action());
    _mutations = result.then<void>((_) {}, onError: (Object _) {});
    return result;
  }

  Future<void> _writeSnapshot(List<DeadLetter> entries) {
    final encoded = jsonEncode(entries.map((entry) => entry.toJson()).toList());
    return localDb.setMeta(storageKey, encoded);
  }

  void _replace(List<DeadLetter> next) {
    _entries
      ..clear()
      ..addAll(next);
  }
}
