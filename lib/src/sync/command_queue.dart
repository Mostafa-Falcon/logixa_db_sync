import 'dart:convert';

import 'package:logixa_db_sync/src/adapters/storage_adapter.dart';
import 'package:logixa_db_sync/src/models/sync_command.dart';

/// Durable FIFO queue for offline RPCs and atomic business commands.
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

  /// Number of pending commands.
  int get length => _commands.length;

  /// Whether there are no pending commands.
  bool get isEmpty => _commands.isEmpty;

  /// Whether at least one command is queued.
  bool get isNotEmpty => _commands.isNotEmpty;

  /// Unmodifiable snapshot of queued commands in creation order.
  List<SyncCommand> get pendingCommands => List.unmodifiable(_commands);

  /// Loads persisted commands from [storage].
  Future<void> load() async {
    final raw = await storage.loadString(storageKey);
    _commands.clear();
    if (raw == null || raw.isEmpty) return;
    final decoded = jsonDecode(raw);
    if (decoded is! List) return;
    for (final entry in decoded) {
      if (entry is Map) {
        _commands.add(SyncCommand.fromJson(Map<String, dynamic>.from(entry)));
      }
    }
    _commands.sort((a, b) => a.createdAt.compareTo(b.createdAt));
  }

  /// Adds or replaces [command] and persists the queue.
  Future<void> enqueue(SyncCommand command) async {
    final index = _commands.indexWhere((c) => c.id == command.id);
    if (index == -1) {
      _commands.add(command);
    } else {
      _commands[index] = command;
    }
    await _persist();
  }

  /// Updates an existing command by [id] and persists the queue.
  Future<void> update(String id, SyncCommand updated) async {
    final index = _commands.indexWhere((c) => c.id == id);
    if (index == -1) return;
    _commands[index] = updated;
    await _persist();
  }

  /// Removes a command by [id] and persists the queue.
  Future<void> remove(String id) async {
    _commands.removeWhere((c) => c.id == id);
    await _persist();
  }

  /// Clears all queued commands from memory and storage.
  Future<void> clear() async {
    _commands.clear();
    await storage.remove(storageKey);
  }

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

  Future<void> _persist() => storage.saveString(
    storageKey,
    jsonEncode(_commands.map((c) => c.toJson()).toList()),
  );
}
