import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/models/sync_operation.dart';
import 'package:logixa_db_sync/src/models/sync_record.dart';

/// Durable FIFO queue of retryable remote operations.
///
/// Operations are persisted through [LocalDatabase] so they survive process
/// restarts. [dequeue] is non-destructive; callers explicitly remove or update
/// an operation after attempting it.
///
/// Every mutation is persistence-first: the in-memory view is only updated
/// after the storage write succeeded. A failed write therefore leaves the
/// session looking exactly like the next launch will see it, instead of a
/// queue whose memory and disk copies disagree.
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

  /// Inserts or replaces [operation] on disk, then in memory.
  ///
  /// The write is persisted first: if [LocalDatabase.saveOperation] throws,
  /// the in-memory queue is left untouched so it keeps matching what is stored
  /// on disk.
  Future<void> enqueue(SyncOperation operation) async {
    await localDb.saveOperation(operation);
    final index = _operations.indexWhere((op) => op.id == operation.id);
    if (index == -1) {
      _operations.add(operation);
    } else {
      _operations[index] = operation;
    }
  }

  /// Inserts or replaces multiple operations.
  Future<void> enqueueAll(Iterable<SyncOperation> operations) async {
    for (final operation in operations) {
      await enqueue(operation);
    }
  }

  /// Updates a stored operation by [id].
  ///
  /// Persisted first, so a failed write never leaves memory ahead of disk.
  Future<void> updateOperation(String id, SyncOperation updated) async {
    final index = _operations.indexWhere((op) => op.id == id);
    if (index == -1) return;
    await localDb.saveOperation(updated);
    _operations[index] = updated;
  }

  /// Removes a stored operation by [id].
  ///
  /// When [withMapping] is supplied and the database supports
  /// [TransactionalSyncLocalDatabase], the mapping is saved and the operation
  /// deleted in one atomic commit so a crash between the two writes cannot
  /// leave the queue and the mapping out of step.
  ///
  /// For plain [LocalDatabase] implementations the mapping is saved first and
  /// the operation deleted second. If the delete fails, the mapping is rolled
  /// back to [previousMapping] so the operation stays queued instead of being
  /// applied twice on the next pass.
  ///
  /// When [clearRetryWindow] is true the operation is re-persisted without
  /// `notBefore` if the delete fails, so the next pass retries it right away
  /// instead of waiting for the exponential backoff of a previous failure.
  ///
  /// The in-memory entry is only dropped after the delete succeeded; a failed
  /// delete keeps the operation in memory so the session matches the disk.
  Future<void> removeOperation(
    String id, {
    SyncRecord? withMapping,
    SyncRecord? previousMapping,
    bool clearRetryWindow = false,
  }) async {
    final index = _operations.indexWhere((op) => op.id == id);
    final db = localDb;
    if (withMapping != null && db is TransactionalSyncLocalDatabase) {
      try {
        await db.saveSyncRecordAndDeleteOperation(withMapping, id);
      } on Object {
        if (clearRetryWindow) {
          await _clearRetryWindow(db, index);
        }
        rethrow;
      }
      if (index != -1) _operations.removeAt(index);
      return;
    }
    if (withMapping != null) {
      await db.saveSyncRecord(withMapping);
      try {
        await db.deleteOperation(id);
      } on Object {
        if (previousMapping != null) {
          await db.saveSyncRecord(previousMapping);
        } else {
          await db.deleteSyncRecord(withMapping.tableName, withMapping.localId);
        }
        if (clearRetryWindow) {
          await _clearRetryWindow(db, index);
        }
        rethrow;
      }
      if (index != -1) _operations.removeAt(index);
      return;
    }
    await db.deleteOperation(id);
    if (index != -1) _operations.removeAt(index);
  }

  /// Makes the queued operation at [index] due immediately by dropping its
  /// retry window, both in memory and on disk.
  ///
  /// `copyWith(notBefore: null)` keeps the previous value, so the due copy is
  /// built with `clearNotBefore: true`. A failure here must not mask the
  /// original error, which is why the persistence error is swallowed.
  Future<void> _clearRetryWindow(LocalDatabase db, int index) async {
    if (index == -1) return;
    final current = _operations[index];
    final due = current.copyWith(clearNotBefore: true);
    try {
      await db.saveOperation(due);
      _operations[index] = due;
    } on Object {
      // The original failure is rethrown by the caller; a storage error here
      // only delays the retry until the persisted `notBefore` elapses, and
      // memory keeps the persisted state.
    }
  }

  /// Removes all operations from disk and memory.
  ///
  /// Each entry is deleted from storage before it leaves memory, so a partial
  /// failure never hides a still-persisted operation.
  Future<void> clear() async {
    final ids = _operations.map((op) => op.id).toList();
    for (final id in ids) {
      await localDb.deleteOperation(id);
      _operations.removeWhere((op) => op.id == id);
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
