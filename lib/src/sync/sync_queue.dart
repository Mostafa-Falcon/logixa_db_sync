import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/models/sync_operation.dart';

/// Durable FIFO queue of retryable remote operations.
///
/// Operations are persisted through [LocalDatabase] so they survive process
/// restarts. [dequeue] is non-destructive; callers explicitly remove or update
/// an operation after attempting it.
class SyncQueue {
  /// Creates a queue backed by [localDb]. Call [load] during initialization.
  SyncQueue(this.localDb);

  /// Local database used to persist queued operations.
  final LocalDatabase localDb;
  final List<SyncOperation> _operations = [];

  /// Number of queued operations.
  int get length => _operations.length;

  /// Whether the queue is empty.
  bool get isEmpty => _operations.isEmpty;

  /// Whether the queue contains operations.
  bool get isNotEmpty => _operations.isNotEmpty;

  /// Read-only snapshot of queued operations in creation order.
  List<SyncOperation> get pendingOperations => List.unmodifiable(_operations);

  /// Loads persisted operations from the local database.
  Future<void> load() async {
    final stored = await localDb.loadOperations();
    _operations
      ..clear()
      ..addAll(stored)
      ..sort((a, b) => a.createdAt.compareTo(b.createdAt));
  }

  /// Returns operations targeting [tableName].
  List<SyncOperation> operationsForTable(String tableName) =>
      _operations.where((op) => op.tableName == tableName).toList();

  /// Returns the first operation eligible at [now], without removing it.
  SyncOperation? dequeue({DateTime? now}) {
    final instant = now ?? DateTime.now();
    for (final operation in _operations) {
      if (operation.canRetryAt(instant)) return operation;
    }
    return null;
  }

  /// Returns the first operation without checking its retry time.
  SyncOperation? peek() => _operations.isEmpty ? null : _operations.first;

  /// Inserts or replaces [operation] in memory and on disk.
  Future<void> enqueue(SyncOperation operation) async {
    final index = _operations.indexWhere((op) => op.id == operation.id);
    if (index == -1) {
      _operations.add(operation);
    } else {
      _operations[index] = operation;
    }
    await localDb.saveOperation(operation);
  }

  /// Inserts or replaces multiple operations.
  Future<void> enqueueAll(Iterable<SyncOperation> operations) async {
    for (final operation in operations) {
      await enqueue(operation);
    }
  }

  /// Updates a stored operation by [id].
  Future<void> updateOperation(String id, SyncOperation updated) async {
    final index = _operations.indexWhere((op) => op.id == id);
    if (index == -1) return;
    _operations[index] = updated;
    await localDb.saveOperation(updated);
  }

  /// Removes a stored operation by [id].
  Future<void> removeOperation(String id) async {
    _operations.removeWhere((op) => op.id == id);
    await localDb.deleteOperation(id);
  }

  /// Removes all operations from memory and disk.
  Future<void> clear() async {
    final ids = _operations.map((op) => op.id).toList();
    _operations.clear();
    for (final id in ids) {
      await localDb.deleteOperation(id);
    }
  }

  /// Earliest `notBefore` timestamp among deferred operations, if any.
  DateTime? get nextRetryAt {
    DateTime? earliest;
    for (final operation in _operations) {
      final at = operation.notBefore;
      if (at != null && (earliest == null || at.isBefore(earliest))) {
        earliest = at;
      }
    }
    return earliest;
  }
}
