import 'dart:convert';

import 'package:logixa_db_sync/src/adapters/storage_adapter.dart';
import 'package:logixa_db_sync/src/models/sync_command.dart';

/// Durable FIFO queue for offline RPCs and atomic business commands.
///
/// Every mutation is persistence-first: the in-memory list is only updated
/// after the storage write succeeded, so a failed disk write never leaves the
/// running session ahead of what the next launch will load. Mutations are
/// also serialized end to end, so concurrent callers can never build a
/// snapshot from stale state and overwrite each other's change.
class CommandQueue {
  /// Creates a command queue persisted via [storage]. Call [load] on startup.
  CommandQueue(
    this.storage, {
    this.storageKey = 'logixa_db_sync.command_queue',
  });

  /// Storage adapter used to persist queued commands (supports encryption).
  final StorageAdapter storage;

  /// Key used inside [storage] to store the serialized command list.
  final String storageKey;

  final List<SyncCommand> _commands = [];
  Future<void> _mutations = Future<void>.value();

  /// Number of pending commands.
  int get length => _commands.length;

  /// Whether there are no pending commands.
  bool get isEmpty => _commands.isEmpty;

  /// Whether at least one command is queued.
  bool get isNotEmpty => _commands.isNotEmpty;

  /// Unmodifiable snapshot of queued commands in creation order.
  List<SyncCommand> get pendingCommands => List.unmodifiable(_commands);

  /// Loads persisted commands from [storage].
  ///
  /// Corrupt or unreadable data is treated as an empty queue instead of
  /// crashing startup: a single truncated record must not make the whole app
  /// unable to boot. Entries missing their identity fields are skipped and
  /// the remaining commands are re-saved so the damage is not carried forward.
  Future<void> load() => _serialized(_load);

  Future<void> _load() async {
    final raw = await storage.loadString(storageKey);
    _commands.clear();
    if (raw == null || raw.isEmpty) return;
    final Object? decoded;
    try {
      decoded = jsonDecode(raw);
    } on FormatException {
      return;
    }
    if (decoded is! List) return;
    var dropped = 0;
    for (final entry in decoded) {
      if (entry is! Map) {
        dropped++;
        continue;
      }
      final command = _tryParse(entry);
      if (command == null) {
        dropped++;
        continue;
      }
      _commands.add(command);
    }
    _commands.sort((a, b) => a.createdAt.compareTo(b.createdAt));
    if (dropped > 0) {
      // Persist the cleaned list so the skipped entries do not reappear on
      // the next launch. A failure here is not fatal: memory is already clean.
      try {
        await _writeSnapshot(_commands);
      } on Object {
        // Storage is read-only or failing; the in-memory queue stays usable.
      }
    }
  }

  /// Adds or replaces [command] and persists the queue.
  ///
  /// The queue is written to [storage] first; if the write throws, the
  /// in-memory list is left untouched and the returned future completes with
  /// the same error.
  Future<void> enqueue(SyncCommand command) => _serialized(() async {
    final next = List<SyncCommand>.of(_commands);
    final index = next.indexWhere((c) => c.id == command.id);
    if (index == -1) {
      next.add(command);
    } else {
      next[index] = command;
    }
    next.sort((a, b) => a.createdAt.compareTo(b.createdAt));
    await _writeSnapshot(next);
    _replace(next);
  });

  /// Updates an existing command by [id] and persists the queue.
  Future<void> update(String id, SyncCommand updated) => _serialized(() async {
    final index = _commands.indexWhere((c) => c.id == id);
    if (index == -1) return;
    final next = List<SyncCommand>.of(_commands)..[index] = updated;
    await _writeSnapshot(next);
    _replace(next);
  });

  /// Removes a command by [id] and persists the queue.
  Future<void> remove(String id) => _serialized(() async {
    if (!_commands.any((c) => c.id == id)) return;
    final next = _commands.where((c) => c.id != id).toList();
    await _writeSnapshot(next);
    _replace(next);
  });

  /// Clears all queued commands from memory and storage.
  ///
  /// Storage is cleared first, so a failed removal leaves memory matching
  /// what is still persisted.
  Future<void> clear() => _serialized(() async {
    await storage.remove(storageKey);
    _commands.clear();
  });

  /// Earliest scheduled retry timestamp among deferred commands, if any.
  DateTime? get nextRetryAt {
    DateTime? earliest;
    for (final command in _commands) {
      final at = command.notBefore;
      if (at != null && (earliest == null || at.isBefore(earliest))) {
        earliest = at;
      }
    }
    return earliest;
  }

  /// Runs [action] after every previously started mutation settled.
  ///
  /// A failed mutation does not block the mutations queued behind it; each
  /// caller still receives its own error.
  Future<T> _serialized<T>(Future<T> Function() action) {
    final result = _mutations.catchError((Object _) {}).then((_) => action());
    _mutations = result.then<void>((_) {}, onError: (Object _) {});
    return result;
  }

  /// Serializes [commands] and writes them to [storage].
  ///
  /// Callers hold the mutation lock, so this is only awaited with the latest
  /// in-memory snapshot at the moment the previous write finished.
  Future<void> _writeSnapshot(List<SyncCommand> commands) {
    final encoded = jsonEncode(commands.map((c) => c.toJson()).toList());
    return storage.saveString(storageKey, encoded);
  }

  void _replace(List<SyncCommand> next) {
    _commands
      ..clear()
      ..addAll(next);
  }

  /// Parses one stored command, returning `null` when it is malformed.
  SyncCommand? _tryParse(Map<Object?, Object?> entry) {
    try {
      final map = Map<String, dynamic>.from(entry);
      final id = map['id'];
      final commandName = map['commandName'];
      final createdAt = map['createdAt'];
      if (id == null || id.toString().isEmpty) return null;
      if (commandName == null || commandName.toString().isEmpty) return null;
      if (createdAt is! num) return null;
      return SyncCommand.fromJson(map);
    } on Object {
      return null;
    }
  }
}
