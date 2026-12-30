import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:logixa_db_sync/src/config/sync_config.dart';
import 'package:logixa_db_sync/src/local/change_tracker.dart';
import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/models/conflict.dart';
import 'package:logixa_db_sync/src/models/remote_change.dart';
import 'package:logixa_db_sync/src/models/sync_command.dart';
import 'package:logixa_db_sync/src/models/sync_cursor.dart';
import 'package:logixa_db_sync/src/models/sync_error.dart';
import 'package:logixa_db_sync/src/models/sync_event.dart';
import 'package:logixa_db_sync/src/models/sync_operation.dart';
import 'package:logixa_db_sync/src/models/sync_record.dart';
import 'package:logixa_db_sync/src/models/sync_status.dart';
import 'package:logixa_db_sync/src/models/sync_table_result.dart';
import 'package:logixa_db_sync/src/models/sync_telemetry.dart';
import 'package:logixa_db_sync/src/remote/remote_database.dart';
import 'package:logixa_db_sync/src/sync/command_queue.dart';
import 'package:logixa_db_sync/src/sync/conflict_resolver.dart';
import 'package:logixa_db_sync/src/sync/dead_letter_store.dart';
import 'package:logixa_db_sync/src/sync/sync_queue.dart';
import 'package:logixa_db_sync/src/sync/sync_trace.dart';

/// Custom executor for queued [SyncCommand] operations.
typedef CommandHandler = Future<dynamic> Function(SyncCommand command);

/// Core bidirectional synchronization engine.
///
/// Pulls remote changes first (resolving conflicts against dirty local rows),
/// then pushes remaining local changes, drains the durable retry queue, and
/// processes queued RPC/business commands. Per-table cursors are persisted so
/// partial failures never skip rows.
class SyncEngine {
  /// Creates a synchronization engine.
  SyncEngine({
    required this.config,
    required this.localDb,
    required this.remoteDb,
    required this.changeTracker,
    required this.conflictResolver,
    required this.queue,
    this.commandQueue,
    this.resolveLocalId,
  });

  /// Active configuration.
  final SyncConfig config;

  /// Local database adapter.
  final LocalDatabase localDb;

  /// Remote database adapter.
  final RemoteDatabase remoteDb;

  /// Tracker used to enumerate locally dirty rows.
  final ChangeTracker changeTracker;

  /// Resolver used when no per-table custom resolver is configured.
  final ConflictResolver conflictResolver;

  /// Durable retry queue.
  final SyncQueue queue;

  /// Optional durable queue for RPC/business commands.
  final CommandQueue? commandQueue;

  /// Store for operations/commands that exhausted retries or hit fatal errors.
  late final DeadLetterStore deadLetters = DeadLetterStore(localDb);

  /// Resolves a temporary local identifier to its produced server id before
  /// replaying pending commands (implemented by the controller).
  final Future<bool> Function({
    required String localId,
    required Object? remoteId,
    required Iterable<String> remapParamValues,
  })?
  resolveLocalId;

  static const int _maxPagesPerPull = 10000;
  static const String _cursorPrefix = 'logixa_db_sync.cursor.';

  /// Internal payload marker carrying the row's local revision through an
  /// upload and a queued operation. Stripped before any remote call.
  static const String _localRevisionKey = '_local_revision';

  final StreamController<SyncEvent> _eventController =
      StreamController<SyncEvent>.broadcast();
  final Map<String, SyncCursor> _cursors = {};
  final Set<String> _deferredConflictKeys = {};

  /// Payloads this engine uploaded, keyed by `table::remoteId` (or
  /// `table::localId` when the remote id equals the local id).
  ///
  /// When the server echoes an upload back through the next pull, the echo
  /// carries the uploaded columns plus whatever `updated_at` the server
  /// chose. That value lives on the server clock, unrelated to the device
  /// clock, so comparing it with a local timestamp can keep a newer local
  /// edit or lose it depending on clock skew. The exact payload that was sent
  /// settles it: if every uploaded column still matches the server row, the
  /// row was not changed by anyone else since this upload, and the echo
  /// cannot be newer than any local edit. Only values are compared, not
  /// keys, so a realtime payload narrowed by RLS projections still matches
  /// its upload.
  final Map<String, Map<String, dynamic>> _uploadedPayloads = {};

  /// Local revision of the row at the moment its upload was acknowledged,
  /// keyed like [_uploadedPayloads].
  ///
  /// A local edit bumps [SyncRecord.localRevision] by one; a revision higher
  /// than the uploaded one means the row was written again after the upload,
  /// even when both writes share the same millisecond.
  final Map<String, int> _uploadedRevisions = {};

  /// Latest remote change time at which a deletion was already applied for
  /// a table (realtime delete event or pulled delete), keyed by table name.
  ///
  /// A realtime delete removes the row and its mapping locally, so a later
  /// pull listing the same row cannot tell from local state that the delete
  /// was already applied. Remembering the instant lets the pull skip a row
  /// whose change time is not newer than the deletion that was applied,
  /// without ever hiding a later re-creation (which bumps the timestamp).
  final Map<String, DateTime> _deletedAtChangeTimes = {};
  final Map<String, CommandHandler> _commandHandlers = {};
  final Random _jitter = Random.secure();

  static String _conflictKey(String table, String localId) =>
      '$table::$localId';

  /// Device clock as UTC.
  ///
  /// Mappings, cursors and the upload watermark are compared with UTC values
  /// (`_parseDateTime` returns UTC, remote stamps are UTC), so every instant
  /// the engine records uses this clock. A local `DateTime.now()` would break
  /// the comparison on machines set to a non-UTC timezone.
  static DateTime _now() => DateTime.now().toUtc();

  Future<void> _gate = Future<void>.value();

  /// Completes once [dispose] has finished closing the engine. Queued
  /// callers that arrived before [dispose] wait for it before they are
  /// rejected, so they never run against a closed local database.
  final Completer<void> _disposalComplete = Completer<void>();
  Future<Map<String, SyncTableResult>>? _activeSyncAll;
  int _activeSyncCount = 0;
  SyncStatus _status = SyncStatus.idle;
  DateTime? _lastSyncTime;
  bool _cancelRequested = false;
  bool _disposed = false;

  /// Stream of engine-level events.
  Stream<SyncEvent> get eventStream => _eventController.stream;

  /// Current engine status.
  SyncStatus get status => _status;

  /// Timestamp of the last successful full synchronization pass.
  DateTime? get lastSyncTime => _lastSyncTime;

  /// Last successfully applied remote cursor per table.
  ///
  /// The value is the change time (`max(updated_at, deleted_at)`) of the last
  /// row consumed by a pull. The full keyset position, including the row id
  /// tie-break, is available through [tableCursorPositions].
  Map<String, DateTime> get tableCursors {
    return Map.unmodifiable({
      for (final entry in _cursors.entries) entry.key: entry.value.changeTime,
    });
  }

  /// Full persisted pull position per table: change time plus the id of the
  /// last consumed row, the same keyset the remote pages by.
  Map<String, SyncCursor> get tableCursorPositions =>
      Map.unmodifiable(_cursors);

  /// Whether a synchronization pass is currently running.
  bool get isSyncing => _activeSyncCount > 0;

  /// Loads persisted queue entries, queued commands, and per-table cursors.
  ///
  /// Queue entries left behind by a crash after the remote call succeeded are
  /// reconciled here (see [_reconcileOrphanedOperations]) so they are never
  /// replayed blindly.
  Future<void> initialize() async {
    await queue.load();
    await commandQueue?.load();
    await deadLetters.load();
    for (final table in config.tables) {
      final raw = await localDb.getMeta('$_cursorPrefix$table');
      final parsed = _parseCursor(raw);
      if (parsed != null) {
        _cursors[table] = parsed;
      }
    }
    await _reconcileOrphanedOperations();
  }

  /// Registers a custom local handler for queued [SyncCommand] executions.
  void registerCommandHandler(String commandName, CommandHandler handler) {
    _commandHandlers[commandName] = handler;
  }

  /// Enqueues an offline RPC or business command in FIFO order.
  Future<SyncCommand> enqueueCommand(
    String commandName, {
    Map<String, dynamic> params = const <String, dynamic>{},
    String? idempotencyKey,
  }) async {
    final target = commandQueue;
    if (target == null) {
      throw StateError(
        'Cannot enqueueCommand without a CommandQueue configured on SyncEngine.',
      );
    }
    final now = DateTime.now();
    final suffix = _jitter.nextInt(1 << 20).toRadixString(36);
    final command = SyncCommand(
      id: 'cmd_${now.microsecondsSinceEpoch}_$suffix',
      commandName: commandName,
      params: Map<String, dynamic>.from(params),
      idempotencyKey: idempotencyKey,
      createdAt: now,
    );
    await target.enqueue(command);
    _emit(
      SyncEvent(
        type: SyncEventType.commandQueued,
        message: 'Queued command $commandName (${command.id})',
        timestamp: now,
      ),
    );
    return command;
  }

  /// Drains eligible commands from [commandQueue] in FIFO order.
  Future<void> processCommands() => _serialized(_processCommandsInternal);

  /// Requests cancellation of the currently running pass.
  // ignore: use_setters_to_change_properties
  void cancelSync() => _cancelRequested = true;

  /// Synchronizes every configured table; concurrent calls share one pass.
  Future<Map<String, SyncTableResult>> syncAll() {
    final active = _activeSyncAll;
    if (active != null) return active;
    final completer = Completer<Map<String, SyncTableResult>>();
    _activeSyncAll = completer.future;
    _serialized(() => _runSyncPass(config.tables.toList()))
        .then(completer.complete)
        .catchError((Object error, StackTrace stackTrace) {
          completer.completeError(error, stackTrace);
          // Prevent unhandled error if no other caller awaits the shared future.
          unawaited(
            completer.future.catchError((_) => <String, SyncTableResult>{}),
          );
        })
        .whenComplete(() {
          _activeSyncAll = null;
        });
    return completer.future;
  }

  /// Synchronizes a single table without touching other tables.
  Future<SyncTableResult> syncTable(String tableName) async {
    final results = await _serialized(() => _runSyncPass([tableName]));
    return results[tableName] ?? SyncTableResult(tableName: tableName);
  }

  /// Pulls remote changes for one table only.
  Future<SyncTableResult> pullTable(String tableName) => _serialized(() async {
    _validateConfiguredTable(tableName);
    final result = SyncTableResult(tableName: tableName);
    if (!_shouldPull(tableName) || _disposed) return result;
    _cancelRequested = false;
    await _pullTable(tableName, result);
    // A single-table pull is a pass of its own: persist the new cursor (only
    // when the pull ran to completion) and reflect the outcome on the engine
    // status so a caller reading `engine.status` (or the controller status)
    // after `pullTable` does not see a stale value from an earlier pass.
    await _persistCursorIfComplete(tableName);
    _setStatus(_resultStatus(result, hadErrors: false));
    return result;
  });

  /// Pushes local changes for one table only.
  Future<SyncTableResult> pushTable(String tableName) => _serialized(() async {
    _validateConfiguredTable(tableName);
    final result = SyncTableResult(tableName: tableName);
    if (!_shouldPush(tableName) || _disposed) return result;
    _cancelRequested = false;
    await _pushTable(tableName, result);
    await _processQueueInternal(tableName: tableName);
    _setStatus(_resultStatus(result, hadErrors: false));
    return result;
  });

  /// Maps a single-table result to a status: any error recorded on the table
  /// (thrown or per-row) means the pass failed.
  SyncStatus _resultStatus(SyncTableResult result, {required bool hadErrors}) {
    if (hadErrors || result.hasErrors) return SyncStatus.error;
    return _cancelRequested ? SyncStatus.idle : SyncStatus.success;
  }

  /// Applies a single realtime change using the same conflict rules as a pull.
  Future<void> applyRemoteChange(RemoteChange change) => _serialized(() async {
    if (_disposed || !config.tables.contains(change.tableName)) return;
    if (!_shouldPull(change.tableName) || !config.realtimeEnabled) return;
    final table = change.tableName;
    _emit(
      SyncEvent(
        type: SyncEventType.remoteChangeReceived,
        tableName: table,
        remoteChange: change,
        timestamp: DateTime.now(),
      ),
    );

    if (change.type == RemoteChangeType.delete) {
      await _applyRemoteDeletion(
        table,
        change.recordId,
        remoteTimestamp: change.timestamp,
      );
      return;
    }

    final columns = config.configFor(table).columns;
    final row = await _withTimeout(
      remoteDb.getById(table, change.recordId, columns: columns),
      table,
    );
    if (row == null) {
      // The row is gone remotely (hard delete or a soft delete hidden by RLS).
      // This must go through conflict resolution: a dirty local row keeps the
      // user's edit and is re-pushed, instead of being silently destroyed by a
      // realtime event that can arrive out of order.
      await _applyRemoteDeletion(
        table,
        change.recordId,
        remoteTimestamp: change.timestamp,
      );
      return;
    }
    // Realtime echo of our own upload: a server that re-stamps `updated_at`
    // with its own clock delivers a row whose timestamp is later than our
    // upload even though every uploaded column still holds the uploaded value.
    // If the local row was edited while the upload was in flight it is dirty
    // and newer than the echoed copy, so applying the echo would discard that
    // edit. `_isEchoOfOwnUpload` also refuses partial projections as proof of
    // an echo. The echo is dropped here and the edit is pushed by the next
    // pass; an unchanged clean row is a no-op and still advances the cursor.
    final changeTime = _rowChangeTime(row);
    final candidate = SyncCursor(
      changeTime: changeTime,
      recordId: change.recordId,
    );
    final current = _cursors[table];
    if (current == null || candidate.isAfter(current)) {
      _cursors[table] = candidate;
      await _persistCursor(table);
    }
    final rowDeleted = row['deleted_at'] != null || row['_is_deleted'] == true;
    if (!rowDeleted) {
      final mapping =
          await localDb.getSyncRecordByRemoteId(table, change.recordId) ??
          await localDb.getSyncRecord(table, change.recordId);
      if (mapping != null) {
        final localRow = await localDb.getById(
          table,
          mapping.localId,
          includeDeleted: true,
        );
        final localDeleted =
            mapping.isDeleted ||
            (localRow != null && localRow['deleted_at'] != null);
        final localDirty = mapping.isDirty || localDeleted;
        // A clean row holding the same data is a no-op echo: nothing to
        // apply, no events, no download counter.
        if (!localDirty && !_rowsDiffer(localRow, row)) return;
        if (localDirty) {
          final isEcho = _isEchoOfOwnUpload(
            table,
            mapping,
            row,
            // A partial projection never proves the echo.
            projectionComplete: columns == null,
            localRow: localRow,
          );
          // Drop the event only when the echoed upload is the version the
          // local row still holds; a local edit made after the upload stays
          // dirty and wins the conflict below.
          if (_echoHoldsCurrentLocalRow(
            isEcho: isEcho,
            localRow: localRow,
            remoteRow: row,
          )) {
            await _markEchoConsumed(mapping, echoChangeTime: changeTime);
            return;
          }
        }
      }
    }
    await _applyRemoteRow(table, row, appliedChangeTime: changeTime);
  });

  /// Applies a remote deletion (realtime delete or a row that vanished) using
  /// the same conflict rules as a pull.
  ///
  /// A clean local row is removed; a row with pending local edits becomes an
  /// `updateDelete` conflict and follows the table's conflict resolution, so a
  /// realtime event can never silently discard unsynced work.
  Future<void> _applyRemoteDeletion(
    String table,
    String remoteId, {
    DateTime? remoteTimestamp,
  }) async {
    final mapping = await localDb.getSyncRecordByRemoteId(table, remoteId);
    if (mapping == null) return;
    final localRow = await localDb.getById(
      table,
      mapping.localId,
      includeDeleted: true,
    );
    final localDeleted =
        mapping.isDeleted ||
        (localRow != null && localRow['deleted_at'] != null);
    final localDirty = mapping.isDirty || localDeleted;
    // A realtime delete is applied with the row's own change time:
    // `deleted_at` when the remote row was soft-deleted, otherwise the event
    // timestamp. Advancing the cursor past it means a later pull does not
    // re-import the row from a remote listing that still contains the delete
    // (or from a duplicate event). The cursor only moves forward.
    //
    // Only a genuinely clean local row is deleted without conflict: that is
    // the echo of a deletion this client already applied (a duplicate event)
    // or a delete of a row with no pending work. A realtime delete that races
    // a pending local edit goes through conflict resolution below.
    final changeTime =
        remoteTimestamp ??
        _parseDateTime(localRow?['deleted_at']) ??
        _parseDateTime(localRow?['updated_at']);
    if (changeTime != null) {
      final candidate = SyncCursor(changeTime: changeTime, recordId: remoteId);
      final current = _cursors[table];
      if (current == null || candidate.isAfter(current)) {
        _cursors[table] = candidate;
        await _persistCursor(table);
      }
    }
    if (!localDirty) {
      // The delete was observed at [changeTime]. Remember the instant even
      // though the row and its mapping are gone: a remote that still lists
      // the row under the same change time (same row id, same timestamp) has
      // nothing new to deliver. A later re-creation of the row carries a
      // newer timestamp and is pulled normally.
      if (changeTime != null) {
        _rememberAppliedDeletion(table, changeTime);
      }
      await localDb.hardDelete(table, mapping.localId);
      return;
    }
    final remoteDeletedAt = _now();
    // The delete happened when the event was raised (or, for a soft-deleted
    // remote row, when `deleted_at` was stamped). Compare that instant with
    // the local row's own edit time: an edit made after the delete is the
    // newer write and wins lastWriteWins; an edit made before it loses, as a
    // remote delete of a clean row always does.
    final deleteTime =
        remoteTimestamp ??
        _parseDateTime(localRow?['deleted_at']) ??
        _parseDateTime(localRow?['updated_at']) ??
        remoteDeletedAt;
    final conflict = Conflict(
      id: '${table}_${mapping.localId}_${remoteDeletedAt.millisecondsSinceEpoch}',
      tableName: table,
      localId: mapping.localId,
      remoteId: remoteId,
      type: ConflictType.updateDelete,
      localData: localRow ?? const <String, dynamic>{},
      remoteData: const <String, dynamic>{},
      localUpdatedAt: _parseDateTime(localRow?['updated_at']),
      remoteUpdatedAt: deleteTime,
      detectedAt: remoteDeletedAt,
      suggestedResolution: config.resolutionFor(table),
    );
    final resolution = _resolveStrategy(table, conflict);
    _emit(
      SyncEvent(
        type: SyncEventType.conflictDetected,
        tableName: table,
        conflict: conflict.copyWith(suggestedResolution: resolution),
        timestamp: remoteDeletedAt,
      ),
    );
    // Note: no `localEditedAfterRemoteWrite` here. A realtime delete is not
    // an echo of an upload (uploads never delete the row); treating a recent
    // upload's watermark as "the local edit is newer" would let a legitimate
    // remote deletion lose to a local edit made before the delete happened.
    final effective = _effectiveResolution(
      resolution: resolution,
      remoteDeleted: true,
      remoteUpdatedAt: deleteTime,
      localUpdatedAt: _parseDateTime(localRow?['updated_at']),
    );
    if (effective == ConflictResolution.manual) {
      _deferredConflictKeys.add(_conflictKey(table, mapping.localId));
      return;
    }
    await _applyResolution(
      conflict.copyWith(suggestedResolution: resolution),
      effective,
      mapping: mapping,
    );
  }

  /// Drains eligible operations from the durable queue with exponential
  /// backoff, without blocking the caller.
  Future<void> processQueue({String? tableName}) =>
      _serialized(() => _processQueueInternal(tableName: tableName));

  Future<void> _processQueueInternal({String? tableName}) async {
    if (_disposed || !remoteDb.isConnected) return;
    final now = DateTime.now();
    final eligible = queue.pendingOperations.where(
      (op) =>
          (tableName == null || op.tableName == tableName) &&
          op.canRetryAt(now),
    );
    for (final operation in eligible.toList()) {
      if (_disposed || _cancelRequested || !remoteDb.isConnected) break;
      try {
        final resolvedRemoteId = await _executeOperation(operation);
        if (operation.type == SyncOperationType.delete &&
            operation.localId != null) {
          // A delete has no mapping to keep: drop the local row and its
          // mapping first, then the queue entry. If the process dies before
          // the entry is removed, initialize() discards the orphan because the
          // local row and mapping are already gone.
          await localDb.hardDelete(operation.tableName, operation.localId!);
          await queue.removeOperation(operation.id);
        } else {
          // Mark the mapping clean and drop the queue entry in one commit so
          // a crash between the two writes cannot re-apply the operation.
          await _completeOperationAtomically(
            operation,
            resolvedRemoteId: resolvedRemoteId,
          );
        }
        _emit(
          SyncEvent(
            type: SyncEventType.operationProcessed,
            tableName: operation.tableName,
            message: 'Processed ${operation.id}',
            timestamp: DateTime.now(),
          ),
        );
      } on Object catch (error) {
        final syncError = SyncError.fromObject(
          error,
          tableName: operation.tableName,
        );
        final nextAttempts = operation.retryCount + 1;
        if (nextAttempts >= config.maxRetries || _isFatal(syncError.code)) {
          // Preserve the failed operation instead of deleting it: a dropped
          // row would otherwise vanish from the queue with no trace.
          await deadLetters.recordOperation(
            operation.copyWith(
              retryCount: nextAttempts,
              lastError: syncError.message,
            ),
            syncError,
          );
          await queue.removeOperation(operation.id);
          _emit(
            SyncEvent(
              type: SyncEventType.syncFailed,
              tableName: operation.tableName,
              error: syncError,
              message:
                  'Operation ${operation.id} moved to dead letters: '
                  '${syncError.message}',
              timestamp: DateTime.now(),
            ),
          );
          continue;
        }
        final delay = _backoff(nextAttempts);
        await queue.enqueue(
          operation.copyWith(
            retryCount: nextAttempts,
            lastError: syncError.message,
            notBefore: DateTime.now().add(delay),
          ),
        );
        _emit(
          SyncEvent(
            type: SyncEventType.operationQueued,
            tableName: operation.tableName,
            error: syncError,
            message: 'Retry ${operation.id} in ${delay.inSeconds}s',
            timestamp: DateTime.now(),
          ),
        );
      }
    }
  }

  Future<void> _processCommandsInternal() async {
    final target = commandQueue;
    if (target == null || _disposed || !remoteDb.isConnected) return;
    final now = DateTime.now();
    final snapshot = target.pendingCommands.toList();
    for (final command in snapshot) {
      if (_disposed || _cancelRequested || !remoteDb.isConnected) break;
      if (!command.canExecuteAt(now)) continue;
      try {
        // الأوامر الإنشائية التي تحمل معلمة offline_... تُنفَّذ استثناءً لأنها
        // تُنتج المعرّف الحقيقي الذي تُحل به المعرّفات المحلية التالية.
        if (_hasUnresolvedLocalId(command) &&
            !_isCreateLikeCommand(command.commandName)) {
          break;
        }
        await _executeWithLocalIdResolution(command);
        await target.remove(command.id);
        _emit(
          SyncEvent(
            type: SyncEventType.commandProcessed,
            message: 'Processed command ${command.commandName} (${command.id})',
            timestamp: DateTime.now(),
          ),
        );
      } on Object catch (error) {
        final syncError = SyncError.fromObject(error);
        final nextAttempts = command.retryCount + 1;
        if (nextAttempts >= config.maxRetries || _isFatal(syncError.code)) {
          // Preserve the failed command instead of deleting it so the host
          // application can inspect or replay it.
          await deadLetters.recordCommand(
            command.copyWith(
              retryCount: nextAttempts,
              lastError: syncError.message,
            ),
            syncError,
          );
          await target.remove(command.id);
          _emit(
            SyncEvent(
              type: SyncEventType.syncFailed,
              error: syncError,
              message:
                  'Command ${command.commandName} (${command.id}) moved to '
                  'dead letters: ${syncError.message}',
              timestamp: DateTime.now(),
            ),
          );
          continue;
        }
        final delay = _backoff(nextAttempts);
        await target.update(
          command.id,
          command.copyWith(
            retryCount: nextAttempts,
            lastError: syncError.message,
            notBefore: DateTime.now().add(delay),
          ),
        );
        _emit(
          SyncEvent(
            type: SyncEventType.commandQueued,
            error: syncError,
            message:
                'Retry command ${command.commandName} in ${delay.inSeconds}s',
            timestamp: DateTime.now(),
          ),
        );
        // Stop FIFO replay when a transient network/timeout error occurs so
        // dependent subsequent commands preserve ordering.
        if (syncError.code == SyncErrorCode.network ||
            syncError.code == SyncErrorCode.timeout) {
          break;
        }
      }
    }
  }

  /// Matches temporary local identifiers such as `offline_1735...` that apps
  /// attach to rows created while offline.
  static final RegExp localIdPattern = RegExp('offline_[A-Za-z0-9_]+');

  /// Recursively collects every local identifier referenced by [value].
  static Set<String> _localIdsIn(Object? value) {
    final found = <String>{};
    void visit(Object? node) {
      if (node is String) {
        for (final match in localIdPattern.allMatches(node)) {
          found.add(match.group(0)!);
        }
      } else if (node is List) {
        node.forEach(visit);
      } else if (node is Map) {
        node.values.forEach(visit);
      }
    }

    visit(value);
    return found;
  }

  /// Checks whether the command params still reference a local temporary id.
  bool _hasUnresolvedLocalId(SyncCommand command) {
    for (final value in command.params.values) {
      if (value is String && localIdPattern.hasMatch(value)) return true;
      if (value is List || value is Map) {
        if (_localIdsIn(value).isNotEmpty) return true;
      }
    }
    return false;
  }

  /// Extracts the identifier returned by a create-like RPC handler so pending
  /// commands referencing the placeholder can be remapped to the server id.
  String? _extractCreatedId(Object? result) {
    if (result == null) return null;
    if (result is String) return result.isEmpty ? null : result;
    if (result is Map) {
      const candidates = ['id', 'p_id', 'order_id', 'customer_id', 'item_id'];
      for (final key in candidates) {
        final value = result[key]?.toString();
        if (value != null && value.isNotEmpty) return value;
      }
      if (result.values.length == 1) {
        final value = result.values.first?.toString();
        if (value != null && value.isNotEmpty) return value;
      }
    }
    return null;
  }

  /// Extracts the temporary id that identifies the row created by the
  /// command, when any create-like param carries one (`p_offline_id`, ...).
  String? _extractOfflineId(Map<String, dynamic> params) {
    for (final entry in params.entries) {
      if (entry.key.toLowerCase().contains('offline')) {
        final value = entry.value?.toString();
        if (value != null && localIdPattern.hasMatch(value)) {
          return localIdPattern.firstMatch(value)?.group(0);
        }
      }
    }
    return null;
  }

  /// Checks whether a command is a create-like command that produces a server
  /// id which may need to be substituted into later commands.
  bool _isCreateLikeCommand(String name) {
    final normalized = name.toLowerCase();
    return normalized.contains('create') ||
        normalized.contains('add_') ||
        normalized.contains('insert') ||
        normalized.contains('upsert');
  }

  /// Replays `command`, then uses its result to resolve local ids referenced
  /// by pending commands. Returns the created id when the command produced one.
  ///
  /// Create-like commands may carry a temporary placeholder param
  /// (`p_offline_id`): the placeholder is stripped before the remote call and
  /// every pending command referencing it is rewritten to the created id.
  Future<String?> _executeWithLocalIdResolution(SyncCommand command) async {
    final explicitId = _extractOfflineId(command.params);
    // أمر الإنشاء يحمل المعرّف المؤقت في معلمة p_offline_id: نُزيلها قبل الإرسال
    // لأنه لا يوجد عمود بهذا الاسم في السيرفر.
    final stripped = explicitId == null
        ? command
        : command.copyWithParams(
            _withoutPlaceholder(command.params, explicitId),
          );
    final result = await _executeCommand(stripped);
    if (!_isCreateLikeCommand(command.commandName)) return null;
    final createdId = _extractCreatedId(result);
    if (createdId == null) return null;
    if (explicitId == null) return createdId;
    final resolver = resolveLocalId;
    if (resolver != null) {
      await resolver(
        localId: explicitId,
        remoteId: createdId,
        remapParamValues: command.params.keys,
      );
    }
    return createdId;
  }

  /// يُعيد نسخة من المعاملات بلا المعلمات التي تحمل المعرّف المؤقت
  /// (`p_offline_id` وما شابهها).
  static Map<String, dynamic> _withoutPlaceholder(
    Map<String, dynamic> params,
    String offlineId,
  ) {
    return <String, dynamic>{
      for (final entry in params.entries)
        if (!(entry.key.toLowerCase().contains('offline') &&
            (entry.value?.toString().contains(offlineId) ?? false)))
          entry.key: entry.value,
    };
  }

  /// Executes a queued command through registered handlers or RPC fallback.
  Future<dynamic> _executeCommand(SyncCommand command) async {
    final handler = _commandHandlers[command.commandName];
    if (handler != null) {
      return _withTimeout(handler(command), command.commandName);
    }
    final remote = remoteDb;
    if (remote is RpcRemoteDatabase) {
      return _withTimeout(
        remote.executeRpc(command.commandName, params: command.params),
        command.commandName,
      );
    }
    throw SyncError(
      'No CommandHandler or RpcRemoteDatabase available for "${command.commandName}"',
      code: SyncErrorCode.schema,
    );
  }

  /// Clears every persisted cursor so the next pass performs a full pull.
  Future<void> resetCursors() => _serialized(() async {
    _cursors.clear();
    for (final table in config.tables) {
      await localDb.removeMeta('$_cursorPrefix$table');
    }
  });

  /// Closes the event stream; does not close database adapters.
  Future<void> dispose() async {
    _disposed = true;
    _cancelRequested = true;
    try {
      // Let the pass in flight finish before the caller closes the local
      // database or releases resources: its last storage writes still run
      // against an open database. A new call arriving after this point is
      // rejected by the `_disposed` check without waiting.
      await _gate;
    } finally {
      if (!_eventController.isClosed) {
        await _eventController.close();
      }
      if (!_disposalComplete.isCompleted) _disposalComplete.complete();
    }
  }

  /// Runs [action] after every previously queued engine action has settled.
  ///
  /// The gate is swallowed with `onError`, so a pass that threw does not
  /// poison the following ones. Callers notice `dispose()` by the `_disposed`
  /// flag: a wait that only starts after disposal completes right away
  /// (without the action) and a wait that was already queued chains the
  /// disposal wait and checks the flag again once it is its turn. A caller
  /// that invoked the engine before `dispose()` therefore observes the
  /// disposal only after the in-flight pass has finished touching storage,
  /// while a caller invoking it afterwards never starts a new pass.
  Future<T> _serialized<T>(Future<T> Function() action) {
    // A call made while a pass is running queues behind it; if the engine is
    // disposed in the meantime the waiter is released once the disposal has
    // finished (so the pass can still persist its state) and never starts.
    final afterDispose = _disposed;
    final next = _gate.then((_) async {
      if (afterDispose) await _disposalComplete.future;
      if (_disposed) throw StateError('SyncEngine has been disposed');
      return action();
    });
    _gate = next.then((_) {}, onError: (Object _) {});
    return next;
  }

  void _validateConfiguredTable(String table) {
    if (!config.tables.contains(table)) {
      throw SyncError(
        'Table "$table" is not part of SyncConfig.tables',
        code: SyncErrorCode.schema,
        tableName: table,
      );
    }
  }

  Future<Map<String, SyncTableResult>> _runSyncPass(List<String> tables) async {
    _activeSyncCount++;
    _emit(
      SyncEvent(
        type: SyncEventType.syncStarted,
        message: 'Synchronization started',
        timestamp: DateTime.now(),
      ),
    );
    try {
      return await lxTraceAsync(
        'LxDBSync.pass',
        () => _performSync(tables),
        args: <String, Object?>{'tables': tables.length},
      );
    } finally {
      _activeSyncCount--;
    }
  }

  Future<Map<String, SyncTableResult>> _performSync(List<String> tables) async {
    _cancelRequested = false;
    _setStatus(SyncStatus.syncing);
    final results = <String, SyncTableResult>{};
    var hadErrors = false;

    try {
      for (final table in tables) {
        if (_disposed || _cancelRequested) break;
        if (!config.tables.contains(table)) {
          throw SyncError(
            'Table "$table" is not part of SyncConfig.tables',
            code: SyncErrorCode.schema,
            tableName: table,
          );
        }
        _emit(
          SyncEvent(
            type: SyncEventType.tableSyncStarted,
            tableName: table,
            timestamp: DateTime.now(),
          ),
        );
        final result = SyncTableResult(tableName: table);
        try {
          await lxTraceAsync('LxDBSync.table', () async {
            if (_shouldPull(table)) {
              await _pullTable(table, result);
              await _persistCursorIfComplete(table);
            }
            if (!_cancelRequested && _shouldPush(table)) {
              await _pushTable(table, result);
            }
            if (!_cancelRequested && remoteDb.isConnected) {
              await _processQueueInternal(tableName: table);
            }
          }, args: <String, Object?>{'table': table});
        } on Object catch (error) {
          hadErrors = true;
          final syncError = SyncError.fromObject(error, tableName: table);
          result.errors.add(syncError.toString());
          _emit(
            SyncEvent(
              type: SyncEventType.syncFailed,
              tableName: table,
              error: syncError,
              message: syncError.message,
              timestamp: DateTime.now(),
            ),
          );
          if (_isFatal(syncError.code)) rethrow;
        }
        results[table] = result;
        // Per-row upload failures are recorded on the table result rather than
        // thrown, so a pass where a push failed used to be reported as a clean
        // `success` — hiding the failure from `status` and `lastSyncTime`.
        if (result.hasErrors) hadErrors = true;
        _emit(
          SyncEvent(
            type: SyncEventType.tableSyncCompleted,
            tableName: table,
            tableResult: result,
            timestamp: DateTime.now(),
          ),
        );
      }

      if (!_cancelRequested && remoteDb.isConnected) {
        await _processCommandsInternal();
      }

      if (_cancelRequested) {
        _setStatus(SyncStatus.idle);
        _emit(
          SyncEvent(
            type: SyncEventType.syncCancelled,
            message: 'Synchronization cancelled',
            timestamp: DateTime.now(),
          ),
        );
        return results;
      }

      if (!hadErrors) {
        _lastSyncTime = DateTime.now();
      }
      _setStatus(hadErrors ? SyncStatus.error : SyncStatus.success);
      _emit(
        SyncEvent(
          type: hadErrors
              ? SyncEventType.syncFailed
              : SyncEventType.syncCompleted,
          message: hadErrors
              ? 'Synchronization finished with errors'
              : 'Synchronization completed',
          timestamp: DateTime.now(),
        ),
      );
      return results;
    } on Object catch (error) {
      _setStatus(SyncStatus.error);
      final syncError = SyncError.fromObject(error);
      _emit(
        SyncEvent(
          type: SyncEventType.syncFailed,
          error: syncError,
          message: syncError.message,
          timestamp: DateTime.now(),
        ),
      );
      rethrow;
    }
  }

  Future<void> _pullTable(String table, SyncTableResult result) async {
    final stored = _cursors[table];
    // A cursor without an id tie-break (a legacy timestamp-only position or
    // one restored from external storage) resumes at the stored timestamp
    // rather than strictly after it, so rows sharing that timestamp are
    // re-read instead of skipped. The next position carries the id again.
    final since = stored?.changeTime ?? DateTime.fromMillisecondsSinceEpoch(0);
    final initialAfterId = stored != null && stored.hasRecordId
        ? stored.recordId
        : null;
    final tableConfig = config.configFor(table);
    final pageSize = config.batchSizeFor(table);
    final remote = remoteDb;

    // Position of the last row consumed by this pull. It starts at the
    // persisted keyset position so a resumed pull continues exactly after the
    // last consumed row instead of re-reading rows that share its timestamp.
    var consumedTime = since;
    var consumedId = initialAfterId;
    var offset = 0;

    for (var page = 0; page < _maxPagesPerPull; page++) {
      if (_disposed || _cancelRequested || !remoteDb.isConnected) break;
      final List<Map<String, dynamic>> batch;
      if (remote is KeysetRemoteDatabase) {
        batch = await _withTimeout(
          remote.getChangesAfter(
            table,
            consumedTime,
            limit: pageSize,
            afterId: consumedId,
            columns: tableConfig.columns,
          ),
          table,
        );
      } else {
        batch = await _withTimeout(
          remote.getChangesSince(
            table,
            since,
            limit: pageSize,
            offset: offset,
            columns: tableConfig.columns,
          ),
          table,
        );
      }

      SyncCursor? lastConsumed;
      for (final row in batch) {
        if (_disposed || _cancelRequested) break;
        await _applyRemoteRow(table, row, result: result);
        // Advance the cursor on the same key the remote query pages by: the
        // later of `updated_at` and `deleted_at`, then the row id. Using the
        // row order returned by the query (not a timestamp max) is what makes
        // a page break inside a group of equal timestamps resume at the exact
        // next row.
        final rowTime = _rowChangeTime(row);
        final rowId = row['id']?.toString();
        if (rowId == null || rowId.isEmpty) continue;
        lastConsumed = SyncCursor(changeTime: rowTime, recordId: rowId);
      }

      if (lastConsumed != null) {
        final next = SyncCursor(
          changeTime: lastConsumed.changeTime,
          recordId: lastConsumed.recordId,
        );
        // Guard against a remote that ignores the keyset and returns the same
        // page again: stop instead of spinning on identical rows.
        final stalled =
            next.changeTime == consumedTime && next.recordId == consumedId;
        consumedTime = next.changeTime;
        consumedId = next.recordId;
        if (stalled) break;
      }

      if (batch.length < pageSize || _cancelRequested || _disposed) break;
      if (remote is KeysetRemoteDatabase) {
        if (lastConsumed == null) break;
      } else {
        offset += batch.length;
      }
    }

    if (!_cancelRequested && !_disposed) {
      final next = SyncCursor(changeTime: consumedTime, recordId: consumedId);
      final previous = _cursors[table];
      if (previous == null || next.isAfter(previous)) {
        _cursors[table] = next;
      } else if (previous.recordId == null && next.recordId != null) {
        // The pull started from a timestamp-only position (a legacy cursor
        // that resumes at the boundary timestamp) and consumed rows at that
        // same instant. Keep the row id tie-break so the next pull does not
        // re-read the tie group, while the timestamp itself never moves back.
        _cursors[table] = SyncCursor(
          changeTime: previous.changeTime,
          recordId: next.recordId,
        );
      }
    }
  }

  /// Persists the in-memory cursor for [table] unless the pass was cancelled
  /// or the engine was disposed.
  ///
  /// A cancelled pull can stop after a page whose rows were only partially
  /// applied; advancing the persisted cursor at that point would resume after
  /// a row that never reached the local database. The in-memory position is
  /// kept so a later pass that completes the pull continues from it.
  Future<void> _persistCursorIfComplete(String table) async {
    if (_cancelRequested || _disposed) return;
    await _persistCursor(table);
  }

  /// Applies a remote row to the local database.
  ///
  /// [appliedChangeTime] is the change time announced for this row by the
  /// pull listing or the realtime event. For a pulled row it equals the
  /// row's own change time; a realtime event may carry a later instant than
  /// the snapshot read back, which is the version this client has applied.
  Future<void> _applyRemoteRow(
    String table,
    Map<String, dynamic> rawRow, {
    SyncTableResult? result,
    DateTime? appliedChangeTime,
  }) async {
    final tableConfig = config.configFor(table);
    final transform =
        tableConfig.afterDownload ?? config.afterDownloadTransforms?[table];
    var row = Map<String, dynamic>.from(rawRow);
    if (transform != null) {
      final transformed = transform(Map<String, dynamic>.from(row));
      row = {
        ...transformed,
        'id': row['id'],
        'updated_at': row['updated_at'],
        'deleted_at': row['deleted_at'],
      };
    }

    final remoteId = row['id']?.toString();
    if (remoteId == null || remoteId.isEmpty) return;
    // Same ordering key as the remote query: the later of `updated_at` and
    // `deleted_at`, so a soft delete always wins over a stale `updated_at`.
    final remoteUpdatedAt = _rowChangeTime(row);
    // The deletion was already applied from a realtime event: a pull that
    // still lists the row at the same (or older) change time carries nothing
    // new. A re-creation bumps the timestamp and is applied normally.
    final appliedDeletionAt = _deletedAtChangeTimes[table];
    if (appliedDeletionAt != null &&
        !remoteUpdatedAt.isAfter(appliedDeletionAt)) {
      return;
    }
    final remoteDeleted =
        row['deleted_at'] != null || row['_is_deleted'] == true;

    // A remote update clears any earlier deletion for the table: a row
    // written after the last applied deletion is live again, and stamps
    // from the server clock are not guaranteed to move strictly forward.
    if (!remoteDeleted) _deletedAtChangeTimes.remove(table);

    var mapping =
        await localDb.getSyncRecordByRemoteId(table, remoteId) ??
        await localDb.getSyncRecord(table, remoteId);
    if (mapping == null) {
      if (remoteDeleted) {
        // A deletion pulled for a row this client no longer has is still a
        // deletion that was applied: a realtime delete of the same version
        // arriving afterwards is a duplicate, not a conflict.
        _rememberAppliedDeletion(table, remoteUpdatedAt);
        return;
      }
      await localDb.applyRemoteRecord(table, row);
      result?.downloaded++;
      return;
    }
    if (mapping.localId != remoteId) {
      mapping = mapping.copyWith(remoteId: remoteId);
    }

    final localRow = await localDb.getById(
      table,
      mapping.localId,
      includeDeleted: true,
    );
    final localDeleted =
        mapping.isDeleted ||
        (localRow != null && localRow['deleted_at'] != null);
    final localDirty = mapping.isDirty || localDeleted;
    if (!remoteUpdatedAt.isAfter(mapping.localUpdatedAt) && !remoteDeleted) {
      return;
    }

    if (!localDirty && !remoteDeleted && !_rowsDiffer(localRow, row)) {
      // Echo of a row this client just uploaded; do not reapply or loop.
      return;
    }

    if (!localDirty) {
      _uploadedPayloads.remove(_conflictKey(table, mapping.localId));
      if (remoteDeleted) {
        // A soft delete pulled for an already clean row: remember its instant
        // so a realtime delete of the same version is a no-op, not a
        // conflict with nothing pending.
        _rememberAppliedDeletion(table, remoteUpdatedAt);
        await localDb.hardDelete(table, mapping.localId);
        result?.deleted++;
      } else {
        await localDb.applyRemoteRecord(table, row, mapping: mapping);
        result?.downloaded++;
      }
      return;
    }

    final conflict = Conflict(
      id:
          '${table}_${mapping.localId}_'
          '${remoteUpdatedAt.millisecondsSinceEpoch}',
      tableName: table,
      localId: mapping.localId,
      remoteId: remoteId,
      type: remoteDeleted
          ? ConflictType.updateDelete
          : localDeleted
          ? ConflictType.deleteUpdate
          : ConflictType.updateUpdate,
      localData: localRow ?? const <String, dynamic>{},
      remoteData: row,
      // The local edit time is the row's own `updated_at` column, falling
      // back to the mapping when the row is gone. A queued local write that
      // moved to the server (its remote `updated_at` is the server clock)
      // must be compared against when the edit actually happened locally,
      // not against the last time the server was seen.
      localUpdatedAt:
          _parseDateTime(localRow?['updated_at']) ?? mapping.localUpdatedAt,
      remoteUpdatedAt: remoteUpdatedAt,
      detectedAt: DateTime.now(),
      suggestedResolution: config.resolutionFor(table),
    );
    result?.conflictsDetected++;
    final resolution = _resolveStrategy(table, conflict);
    _emit(
      SyncEvent(
        type: SyncEventType.conflictDetected,
        tableName: table,
        conflict: conflict.copyWith(suggestedResolution: resolution),
        timestamp: DateTime.now(),
      ),
    );

    // The upload watermark is the device-clock instant this client sent the
    // write. Any remote stamp older than that (beyond clock drift) belongs to
    // a write that happened before the upload and is only arriving now: our
    // later upload wins.
    final uploadedAt = mapping.uploadedAt;
    final uploadWins =
        !remoteDeleted &&
        uploadedAt != null &&
        !_isServerStampAfterUpload(uploadedAt, row['updated_at']);
    // An upload echo is recognised structurally: the remote row still holds
    // every payload column this client uploaded, only the server-managed
    // timestamps differ (a server `now()` or trigger re-stamped the write).
    // Then the local row holds the newer edit and wins, however far the
    // server clock is ahead. A genuinely remote write changes at least one
    // payload column, so it is not an echo and the newer write wins.
    final localEditTime =
        _parseDateTime(localRow?['updated_at']) ?? mapping.localUpdatedAt;
    final remoteStamp = _parseDateTime(row['updated_at']);
    final isEcho = _isEchoOfOwnUpload(
      table,
      mapping,
      row,
      // A partial projection never proves the echo.
      projectionComplete: tableConfig.columns == null,
      localRow: localRow,
    );
    // An echo confirms the server holds the version this client uploaded. The
    // upload instant is the device clock; a local write stamped after it
    // happened while the request was in flight (or after the ack) and is a
    // newer version than the echo.
    // A local edit can land in the same millisecond as the upload was sent
    // (or before, when the wall clock steps back): the monotonic revision
    // tells whether the row was written again after the uploaded snapshot.
    final localEditAfterUpload =
        uploadedAt != null &&
        (mapping.localRevision >
                (_uploadedRevisions[_conflictKey(table, mapping.localId)] ??
                    mapping.localRevision) ||
            localEditTime.isAfter(uploadedAt));
    final effective = _effectiveResolution(
      resolution: resolution,
      remoteDeleted: remoteDeleted || uploadWins,
      remoteUpdatedAt: remoteUpdatedAt,
      localUpdatedAt: localEditTime,
      localEditedAfterRemoteWrite: isEcho && localEditAfterUpload,
      // A remote stamp older than the upload is never an echo: the echo is
      // stamped at (or after) the upload.
      uploadedAt: uploadWins ? null : uploadedAt,
    );
    // A realtime event carries the change time the server published for
    // this row; when it is the newer write, that is the version now applied.
    final appliedAt =
        appliedChangeTime != null && appliedChangeTime.isAfter(remoteUpdatedAt)
        ? appliedChangeTime
        : remoteUpdatedAt;
    if (isEcho &&
        !remoteDeleted &&
        !localEditAfterUpload &&
        remoteStamp != null) {
      // The echo carries exactly the version this client uploaded and the
      // local row still holds it: nothing to apply. Record the echo's own
      // change time as the applied version, so a later remote write is still
      // seen as newer and a repeated pull of the same echo is a no-op.
      await _markEchoConsumed(mapping, echoChangeTime: remoteUpdatedAt);
    }

    if (effective == ConflictResolution.manual) {
      _deferredConflictKeys.add(_conflictKey(table, mapping.localId));
    } else {
      result?.conflictsResolved++;
      await _applyResolution(
        conflict.copyWith(suggestedResolution: resolution),
        effective,
        mapping: mapping,
        result: result,
        appliedChangeTime: appliedAt,
      );
      // `clientWins` keeps the local row as the source of truth. If the
      // remote version was an older copy nobody else has touched since, the
      // row now only needs the normal local-change path; pushing it in the
      // same pass would write the same data back for nothing. A genuinely
      // different remote version is pushed immediately like any other
      // resolved conflict, so it is not overwritten by lagging clients.
      if (effective == ConflictResolution.clientWins) {
        _uploadedPayloads.remove(_conflictKey(table, mapping.localId));
      }
      if (remoteDeleted || uploadWins) {
        // The pulled deletion was applied (the row is gone or its tombstone
        // is being pushed): a realtime delete of the same version is a
        // duplicate from here on.
        _rememberAppliedDeletion(table, remoteUpdatedAt);
      }
      if (effective == ConflictResolution.serverWins) {
        // The remote version (or the deletion) replaced the local row: the
        // remembered upload no longer describes what the server holds.
        _uploadedPayloads.remove(_conflictKey(table, mapping.localId));
        _uploadedRevisions.remove(_conflictKey(table, mapping.localId));
      }
    }
  }

  /// Applies a manually chosen [resolution] to a previously detected [conflict].
  ///
  /// Emits `conflictResolved`. When the chosen strategy leaves local changes
  /// dirty, call [pushTable] afterwards to upload the resolved row.
  Future<void> resolveConflict(
    Conflict conflict,
    ConflictResolution resolution,
  ) => _serialized(() async {
    if (resolution == ConflictResolution.manual) {
      throw ArgumentError.value(
        resolution,
        'resolution',
        'Choose clientWins, serverWins, lastWriteWins or merge',
      );
    }
    if (_disposed) return;
    _deferredConflictKeys.remove(
      _conflictKey(conflict.tableName, conflict.localId),
    );
    final mapping = await localDb.getSyncRecord(
      conflict.tableName,
      conflict.localId,
    );
    final effective = _effectiveResolution(
      resolution: resolution,
      remoteDeleted:
          conflict.type == ConflictType.updateDelete ||
          conflict.remoteData['deleted_at'] != null,
      remoteUpdatedAt: conflict.remoteUpdatedAt,
      localUpdatedAt: conflict.localUpdatedAt,
      localEditedAfterRemoteWrite:
          mapping != null &&
          _isEchoOfOwnUpload(
            conflict.tableName,
            mapping,
            conflict.remoteData,
            projectionComplete:
                config.configFor(conflict.tableName).columns == null,
            localRow: conflict.localData,
          ),
      uploadedAt: mapping?.uploadedAt,
    );
    await _applyResolution(
      conflict.copyWith(suggestedResolution: resolution),
      effective,
    );
  });

  /// Restores persisted per-table cursors from an external storage adapter.
  ///
  /// A restored timestamp-only cursor is accepted as a position with no id
  /// tie-break; it only replaces a stored cursor that is strictly earlier, so
  /// a newer persisted keyset position is never rolled back.
  Future<void> restoreCursors(Map<String, DateTime> cursors) =>
      _serialized(() async {
        for (final entry in cursors.entries) {
          if (!config.tables.contains(entry.key)) continue;
          final candidate = SyncCursor(changeTime: entry.value);
          final existing = _cursors[entry.key];
          // A timestamp-only candidate is strictly earlier than a stored
          // keyset position at the same instant (that position has already
          // consumed rows the candidate has not), so a newer persisted
          // position is never rolled back to a bare timestamp.
          if (existing == null || candidate.isAfter(existing)) {
            _cursors[entry.key] = candidate;
            await _persistCursor(entry.key);
          }
        }
      });

  Future<void> _applyResolution(
    Conflict conflict,
    ConflictResolution effective, {
    SyncRecord? mapping,
    SyncTableResult? result,
    DateTime? appliedChangeTime,
  }) async {
    final table = conflict.tableName;
    final tableConfig = config.configFor(table);
    final now = _now();
    final resolvedMapping =
        mapping ??
        await localDb.getSyncRecord(table, conflict.localId) ??
        SyncRecord(
          tableName: table,
          localId: conflict.localId,
          localUpdatedAt: conflict.localUpdatedAt ?? now,
          createdAt: now,
        );
    final remoteDeleted =
        conflict.type == ConflictType.updateDelete ||
        conflict.remoteData['deleted_at'] != null ||
        conflict.remoteData['_is_deleted'] == true;
    final remoteId = conflict.remoteId ?? conflict.remoteData['id']?.toString();
    final remoteUpdatedAt = conflict.remoteUpdatedAt;

    switch (effective) {
      case ConflictResolution.clientWins:
        // The local row is the source of truth again: the upload watermark
        // that identified the previous upload's echo no longer describes
        // what is on the server, and the next push sends a new payload.
        //
        // If the "conflict" is really the echo of our own upload (the server
        // already holds this exact local row - typical when the acknowledgement
        // of the upload failed and the queued completion re-read the server
        // row), there is nothing to push: keeping the mapping dirty would
        // re-upload the same data on the next pass. Only a local delete that
        // still has to reach an existing remote row stays dirty.
        final localDeletionAt = conflict.localData['deleted_at'];
        final wasDeletedLocally =
            resolvedMapping.isDeleted || localDeletionAt != null;
        final remoteRow = conflict.remoteData;
        final localRow = conflict.localData;
        // A row was deleted remotely and came back (or the delete was
        // reverted) while this side still holds a local edit: the server row
        // is not deleted, so `_rowsDiffer` decides. If it equals the local
        // row the local side simply does not need to push.
        final serverHoldsLocalRow =
            !remoteDeleted &&
            !wasDeletedLocally &&
            remoteRow.isNotEmpty &&
            localRow.isNotEmpty &&
            !_rowsDiffer(localRow, remoteRow);
        final needsPush =
            !serverHoldsLocalRow || (wasDeletedLocally && !remoteDeleted);
        // When the server already holds the local row there is nothing left
        // to push: the mapping is already clean and stays clean, the upload
        // happened and its echo arrived. Keeping it dirty would re-upload the
        // same payload every pass.
        if (!needsPush) {
          _uploadedPayloads.remove(
            _conflictKey(table, resolvedMapping.localId),
          );
          await localDb.saveSyncRecord(
            resolvedMapping
                .copyWith(
                  remoteId: remoteId,
                  remoteUpdatedAt:
                      remoteUpdatedAt ?? resolvedMapping.remoteUpdatedAt,
                  isDirty: false,
                  isDeleted: false,
                )
                .clearUploadedAt(),
          );
          break;
        }
        // A local soft delete that wins over a remote row that still exists
        // has to remove that row on the server: the push uploads the local
        // row as a soft-deleted tombstone, and `_uploadRow` only calls
        // `remote.delete` when the marker is already set. Restoring the
        // `deleted_at` column from the original local snapshot keeps the
        // pending delete visible to the upload. A local edit that wins over a
        // remote row that no longer exists locally (server applied a copy
        // and wiped the row first) must be re-inserted so it is visible and
        // can be pushed again.
        //
        // Restore the row *before* saving the dirty mapping: a storage
        // failure in between must never leave a mapping that says "dirty"
        // while the row itself is still soft-deleted or missing.
        if (wasDeletedLocally && !remoteDeleted) {
          await localDb.update(table, resolvedMapping.localId, {
            'deleted_at': localDeletionAt ?? now.millisecondsSinceEpoch,
          }, preserveTimestamps: true);
        } else if (localRow.isNotEmpty && !serverHoldsLocalRow) {
          await localDb.update(table, resolvedMapping.localId, {
            ...localRow,
            'id': resolvedMapping.localId,
          }, preserveTimestamps: true);
        }
        await localDb.saveSyncRecord(
          resolvedMapping
              .copyWith(
                remoteId: remoteId,
                remoteUpdatedAt:
                    remoteUpdatedAt ?? resolvedMapping.remoteUpdatedAt,
                isDirty: true,
                isDeleted: resolvedMapping.isDeleted,
              )
              .clearUploadedAt(),
        );
      case ConflictResolution.serverWins:
        _uploadedPayloads.remove(_conflictKey(table, resolvedMapping.localId));
        if (remoteDeleted) {
          await localDb.hardDelete(table, resolvedMapping.localId);
          result?.deleted++;
        } else {
          // The server copy replaced the local row: that is now the base
          // version, so the upload watermark no longer describes the row.
          // The applied version is the copy's own change time: a pull that
          // lists the same row again at the same position is an echo and must
          // not be re-applied, while any later remote write is newer (both
          // the pull cursor and the realtime stream carry server timestamps
          // on the same clock). Using the device clock here would make every
          // repeated pull of the same copy look newer whenever the server
          // clock runs ahead.
          await localDb.applyRemoteRecord(
            table,
            conflict.remoteData,
            mapping: resolvedMapping
                .copyWith(
                  remoteId: remoteId,
                  remoteUpdatedAt: remoteUpdatedAt,
                  localUpdatedAt: appliedChangeTime ?? remoteUpdatedAt ?? now,
                )
                .clearUploadedAt(),
          );
          result?.downloaded++;
        }
      case ConflictResolution.lastWriteWins:
      case ConflictResolution.manual:
        // Normalized or deferred before _applyResolution is called.
        break;
      case ConflictResolution.merge:
        _uploadedPayloads.remove(_conflictKey(table, resolvedMapping.localId));
        if (remoteDeleted) {
          await localDb.hardDelete(table, resolvedMapping.localId);
          result?.deleted++;
        } else {
          final merged = ConflictMerger.merge(
            local: conflict.localData,
            remote: conflict.remoteData,
            localPriorityFields: tableConfig.localPriorityFields,
          );
          final wasLocallyDeleted =
              resolvedMapping.isDeleted ||
              conflict.localData['deleted_at'] != null;
          if (wasLocallyDeleted) {
            await localDb.insert(table, {
              ...merged,
              'id': resolvedMapping.localId,
            });
          } else {
            await localDb.update(table, resolvedMapping.localId, merged);
          }
          await localDb.saveSyncRecord(
            resolvedMapping.copyWith(
              remoteId: remoteId,
              isDirty: true,
              isDeleted: false,
              remoteUpdatedAt: remoteUpdatedAt,
              localUpdatedAt: now,
            ),
          );
        }
    }

    _emit(
      SyncEvent(
        type: SyncEventType.conflictResolved,
        tableName: table,
        conflict: conflict.copyWith(isResolved: true, resolution: effective),
        timestamp: DateTime.now(),
      ),
    );
  }

  /// Remembers that a deletion was applied for [table] at [changeTime].
  /// Only the latest instant per table is kept: the check is "was this row
  /// deleted at or before the last applied deletion".
  void _rememberAppliedDeletion(String table, DateTime changeTime) {
    final current = _deletedAtChangeTimes[table];
    if (current == null || changeTime.isAfter(current)) {
      _deletedAtChangeTimes[table] = changeTime;
    }
  }

  ConflictResolution _effectiveResolution({
    required ConflictResolution resolution,
    required bool remoteDeleted,
    required DateTime? remoteUpdatedAt,
    required DateTime? localUpdatedAt,
    bool localEditedAfterRemoteWrite = false,
    DateTime? uploadedAt,
  }) {
    if (resolution != ConflictResolution.lastWriteWins) return resolution;
    // A local edit that landed after this client's upload of the same row
    // (edited while the request was in flight, or after the ack) always
    // wins: the remote row is only our own older copy echoed back. Clock
    // comparison cannot express that because the server and the device
    // clocks are unrelated, so the echo is recognised structurally.
    if (!remoteDeleted && localEditedAfterRemoteWrite) {
      return ConflictResolution.clientWins;
    }
    // An echo of our own upload is never "newer" than the local row, even
    // when the server stamped it with a later clock value. Letting it win
    // would discard local edits the server has never seen (an edit made in
    // the same millisecond as the upload, or before the device clock caught
    // up with the server clock). The `uploadedAt` marker persists across
    // restarts; it is cleared once any local write moves the row again.
    if (!remoteDeleted && _isEchoByWatermark(uploadedAt, remoteUpdatedAt)) {
      return ConflictResolution.clientWins;
    }
    return remoteDeleted ||
            (remoteUpdatedAt != null &&
                (localUpdatedAt == null ||
                    remoteUpdatedAt.isAfter(localUpdatedAt)))
        ? ConflictResolution.serverWins
        : ConflictResolution.clientWins;
  }

  /// Whether the remote row at [remoteUpdatedAt] is the echo of the last
  /// upload recorded in the mapping watermark ([SyncRecord.uploadedAt]).
  ///
  /// Exact match only: a server that keeps the uploaded `updated_at` stamps
  /// the echo with the same instant. A server that re-stamps with its own
  /// clock is handled structurally by [_isEchoOfOwnUpload].
  static bool _isEchoByWatermark(
    DateTime? uploadedAt,
    DateTime? remoteUpdatedAt,
  ) {
    if (uploadedAt == null || remoteUpdatedAt == null) return false;
    return uploadedAt.isAtSameMomentAs(remoteUpdatedAt);
  }

  /// Whether [remoteRow] is the echo of a payload this engine uploaded for
  /// [mapping] (or, after a restart, the echo of the version recorded by the
  /// persisted watermark).
  ///
  /// An echo is recognised structurally: every payload column still holds the
  /// value this client uploaded, and only the server-managed timestamps
  /// (`updated_at`, `deleted_at`) differ. That holds however far ahead the
  /// server clock is.
  ///
  /// The structural check alone is not enough to call a row an echo: a server
  /// trigger that fills one of the uploaded columns (or a remote write that
  /// lands on the same value) still matches. Two guards on top:
  /// * the remote stamp must not predate the upload ([SyncRecord.uploadedAt]
  ///   records the device-clock instant the upload was sent, compared with the
  ///   skew tolerance in [_isServerStampAfterUpload]);
  /// * the remote row only describes the uploaded version. If the local row
  ///   was edited again after the upload, the echo is older than the local
  ///   row and must not be applied over it.
  ///
  /// A partial projection (missing uploaded columns) can never prove the
  /// echo, so it is never treated as one.
  ///
  /// After a restart the in-memory payload is gone; the persisted watermark
  /// ([SyncRecord.uploadedAt]) plus a local row edited after the upload
  /// identifies the echo when the remote row matches the local payload and
  /// the remote stamp is not older than the upload.
  bool _isEchoOfOwnUpload(
    String table,
    SyncRecord mapping,
    Map<String, dynamic> remoteRow, {
    bool projectionComplete = true,
    Map<String, dynamic>? localRow,
  }) {
    final uploaded = _uploadedPayloads[_conflictKey(table, mapping.localId)];
    if (uploaded != null && uploaded.isNotEmpty) {
      if (!projectionComplete) {
        // A partial remote row cannot carry every uploaded column: it lacks
        // the columns the projection left out, so it cannot prove the echo.
        return false;
      }
      final uploadedAt =
          mapping.uploadedAt ?? _parseDateTime(uploaded['updated_at']);
      if (uploadedAt != null &&
          !_isServerStampAfterUpload(uploadedAt, remoteRow['updated_at'])) {
        return false;
      }
      return _samePayload(uploaded, remoteRow);
    }
    final uploadedAt = mapping.uploadedAt;
    if (uploadedAt == null || localRow == null || !projectionComplete) {
      return false;
    }
    // The persisted watermark marks the instant of the upload. After a
    // restart the local row was edited after it (the in-process memory of the
    // uploaded snapshot is gone), and the remote row must still match that
    // local payload and be stamped no earlier than the upload.
    final localUpdatedAt = _parseDateTime(localRow['updated_at']);
    if (localUpdatedAt == null || !localUpdatedAt.isAfter(uploadedAt)) {
      return false;
    }
    if (!_isServerStampAfterUpload(uploadedAt, remoteRow['updated_at'])) {
      return false;
    }
    return _samePayload(localRow, remoteRow);
  }

  /// Whether an echo described by [isEcho] still holds the version currently
  /// stored locally.
  ///
  /// The uploaded payload still matches the remote row, but the local row may
  /// have been edited after that upload (the user typed again while the
  /// request was in flight, or after the acknowledgement). The echo then
  /// carries an older version: applying it would discard the newer edit, so
  /// the realtime path lets it fall through to conflict resolution instead of
  /// dropping it.
  bool _echoHoldsCurrentLocalRow({
    required bool isEcho,
    required Map<String, dynamic>? localRow,
    required Map<String, dynamic> remoteRow,
  }) {
    if (!isEcho || localRow == null) return isEcho;
    return !_rowsDiffer(localRow, remoteRow);
  }

  /// Records that the echo of this client's upload was consumed at
  /// [echoChangeTime] (the remote row's change time).
  ///
  /// The persisted watermark ([SyncRecord.uploadedAt]) is cleared and the
  /// mapping's applied version ([SyncRecord.localUpdatedAt]) moves to the
  /// echo's own change time. Without the clear the watermark would keep
  /// classifying every later remote write - even one made by another device
  /// after the echo arrived - as the echo of this upload. Using the echo's
  /// change time (not the device clock) means the next pull that lists the
  /// same echo again is a no-op, while any later remote write is newer and is
  /// applied. From here on the normal rules apply again.
  Future<void> _markEchoConsumed(
    SyncRecord mapping, {
    required DateTime? echoChangeTime,
  }) async {
    final key = _conflictKey(mapping.tableName, mapping.localId);
    _uploadedRevisions.remove(key);
    await localDb.saveSyncRecord(
      mapping
          .copyWith(localUpdatedAt: echoChangeTime ?? _now())
          .clearUploadedAt(),
    );
  }

  /// True when [remoteRow] carries the same payload as [expected]: every
  /// payload column matches and the remote row has no extra payload column.
  ///
  /// The server-managed columns `updated_at` and `deleted_at` and the
  /// engine's internal `_`-prefixed markers are not payload: a server `now()`
  /// or trigger re-stamps `updated_at` on the echo, which is still the same
  /// version this client uploaded.
  bool _samePayload(
    Map<String, dynamic> expected,
    Map<String, dynamic> remoteRow,
  ) {
    bool isPayloadKey(String k) =>
        !k.startsWith('_') && k != 'deleted_at' && k != 'updated_at';
    for (final key in expected.keys.where(isPayloadKey)) {
      if (!remoteRow.containsKey(key)) return false;
      if (!_sameValue(expected[key], remoteRow[key])) return false;
    }
    // A remote payload with extra columns the local row never saw was written
    // by someone else (or by a trigger), not uploaded by this client.
    for (final key in remoteRow.keys.where(isPayloadKey)) {
      if (!expected.containsKey(key)) return false;
    }
    return true;
  }

  /// Maximum absolute difference tolerated between the device clock at upload
  /// time and the server stamp of the echo. Covers ordinary NTP drift and the
  /// seconds of latency between sending the request and the server commit.
  static const Duration _echoClockSkew = Duration(seconds: 10);

  /// Whether [remoteUpdatedAt] can be the server stamp of an upload this
  /// client made at [uploadedAt] (device clock).
  ///
  /// An echo is stamped at (or after) the upload; it never carries a remote
  /// timestamp meaningfully older than the moment the upload was sent. A
  /// stamp clearly before [uploadedAt] belongs to a write that happened on
  /// another device (or a server trigger) *before* this upload and is still
  /// travelling towards us: applying it after our upload would roll the row
  /// back. The skew only covers clock drift and request latency; a server
  /// clock that runs ahead is always accepted.
  bool _isServerStampAfterUpload(DateTime uploadedAt, Object? remoteUpdatedAt) {
    final stamp = _parseDateTime(remoteUpdatedAt);
    if (stamp == null) return true;
    return !stamp.isBefore(uploadedAt.subtract(_echoClockSkew));
  }

  /// Compares a locally uploaded value with the value the server returned.
  ///
  /// JSON/SQL round-trips change numeric types (`int` vs `num`), turn nested
  /// maps into other map implementations and format timestamps differently,
  /// so a plain `==` rejects echoes that are in fact identical.
  static bool _sameValue(Object? local, Object? remote) {
    if (local == remote) return true;
    if (local is num && remote is num) {
      return local == remote;
    }
    if (local is Map && remote is Map) {
      for (final entry in local.entries) {
        if (!remote.containsKey(entry.key)) return false;
        if (!_sameValue(entry.value, remote[entry.key])) return false;
      }
      return true;
    }
    if (local is List && remote is List) {
      if (local.length != remote.length) return false;
      for (var i = 0; i < local.length; i++) {
        if (!_sameValue(local[i], remote[i])) return false;
      }
      return true;
    }
    return local?.toString() == remote?.toString();
  }

  Future<void> _pushTable(String table, SyncTableResult result) async {
    final pending = await changeTracker.getPendingChanges(table);
    final eligible = <Map<String, dynamic>>[];
    for (final row in pending) {
      final localId = row['id'].toString();
      if (_deferredConflictKeys.contains(_conflictKey(table, localId))) {
        continue;
      }
      // Stamp each row with the mapping's current revision. It travels with
      // the payload (`_local_revision`) into the upload and into any queued
      // operation, so both can tell afterwards whether the row was written
      // again while the request was in flight.
      final mapping = await localDb.getSyncRecord(table, localId);
      eligible.add({...row, _localRevisionKey: mapping?.localRevision ?? 0});
    }

    final remote = remoteDb;
    if (config.batchPushEnabled && remote is BatchRemoteDatabase) {
      final deletes = <Map<String, dynamic>>[];
      final upserts = <Map<String, dynamic>>[];
      for (final row in eligible) {
        final isDeleted =
            row['_is_deleted'] == true || row['deleted_at'] != null;
        if (isDeleted) {
          deletes.add(row);
        } else {
          upserts.add(row);
        }
      }
      final chunkSize = config.batchSizeFor(table);
      for (var i = 0; i < upserts.length; i += chunkSize) {
        if (_disposed || _cancelRequested || !remoteDb.isConnected) break;
        final chunk = upserts.sublist(i, min(i + chunkSize, upserts.length));
        // Capture each row's local revision before the request goes out. It
        // is compared with the revision on disk afterwards, so an edit that
        // lands while the batch is in flight (even in the same millisecond)
        // keeps the mapping dirty and is uploaded on the next pass.
        final revisionsBefore = <String, int>{
          for (final row in chunk) row['id'].toString(): _rowRevision(row) ?? 0,
        };
        try {
          final payloads = chunk
              .map((row) => _prepareUploadPayload(table, row))
              .toList();
          final remoteIds = await _withTimeout(
            remote.upsertBatch(table, payloads),
            table,
          );
          for (var j = 0; j < chunk.length; j++) {
            final row = chunk[j];
            final localId = row['id'].toString();
            final remoteId = j < remoteIds.length ? remoteIds[j] : localId;
            // Only clear the dirty flag when the local row has not been edited
            // again while the batch request was in flight. Unconditionally
            // writing `isDirty: false` would swallow that newer edit: the next
            // pull would overwrite it with the server row and the change would
            // be lost for good.
            await _markUploadedRowClean(
              table,
              localId: localId,
              remoteId: remoteId,
              payload: payloads[j],
              uploadedRevision: revisionsBefore[localId] ?? 0,
            );
            result.uploaded++;
          }
        } on Object {
          // Fall back to row-by-row upload so failed rows enter the retry queue.
          for (final row in chunk) {
            if (_disposed || _cancelRequested || !remoteDb.isConnected) break;
            await _pushSingleRow(table, row, result);
          }
        }
      }
      for (final row in deletes) {
        if (_disposed || _cancelRequested || !remoteDb.isConnected) break;
        await _pushSingleRow(table, row, result);
      }
      return;
    }

    for (final row in eligible) {
      if (_disposed || _cancelRequested || !remoteDb.isConnected) break;
      await _pushSingleRow(table, row, result);
    }
  }

  Future<void> _pushSingleRow(
    String table,
    Map<String, dynamic> row,
    SyncTableResult result,
  ) async {
    try {
      await _uploadRow(table, row, result);
    } on Object catch (error) {
      final syncError = SyncError.fromObject(error, tableName: table);
      result.errors.add(syncError.toString());
      // A delivered upload that only failed to record locally already queued
      // its own idempotent completion (see _enqueueDeliveredUpload); queueing
      // it again here would overwrite that entry's `notBefore` and remoteId.
      if (syncError.code != SyncErrorCode.localCommit) {
        try {
          await _enqueueFailedUpload(table, row, syncError);
        } on Object catch (queueError) {
          // The durable queue itself is unwritable (storage full, database
          // locked while the app is closing). The failure is already recorded
          // on the table result and the row keeps its dirty flag, so the next
          // pass that can write retries it; letting this throw would abort
          // the remaining rows of the pass for a condition they share.
          final queueSyncError = SyncError.fromObject(
            queueError,
            tableName: table,
          );
          result.errors.add(queueSyncError.toString());
        }
      }
      _emit(
        SyncEvent(
          type: SyncEventType.syncFailed,
          tableName: table,
          error: syncError,
          message: syncError.message,
          timestamp: DateTime.now(),
        ),
      );
      if (_isFatal(syncError.code)) rethrow;
    }
  }

  /// Reads the revision stamped on a pending row by [_pushTable], if any.
  int? _rowRevision(Map<String, dynamic> row) {
    final value = row[_localRevisionKey];
    return value is int ? value : null;
  }

  /// Builds the row that is sent to the remote database for [row].
  ///
  /// Engine-internal markers (`_`-prefixed, such as `_is_deleted`) are always
  /// removed so they never reach the remote table, and `beforeUpload`
  /// transforms only see the clean payload. The local revision is deliberately
  /// *not* part of the upload: it is kept only on queued operations (see
  /// [_enqueueFailedUpload]), which use it to detect a newer local edit.
  Map<String, dynamic> _prepareUploadPayload(
    String table,
    Map<String, dynamic> row,
  ) {
    final localId = row['id'].toString();
    final tableConfig = config.configFor(table);
    final transform =
        tableConfig.beforeUpload ?? config.beforeUploadTransforms?[table];
    final payload = Map<String, dynamic>.from(row)
      ..removeWhere((key, _) => key.startsWith('_'));
    if (transform != null) {
      final transformed = transform(Map<String, dynamic>.from(payload));
      payload
        ..clear()
        ..addAll(transformed)
        ..['id'] = localId
        ..['updated_at'] = row['updated_at']
        ..['deleted_at'] = row['deleted_at'];
    }
    return payload;
  }

  Future<void> _uploadRow(
    String table,
    Map<String, dynamic> row,
    SyncTableResult result,
  ) async {
    final localId = row['id'].toString();
    final payload = _prepareUploadPayload(table, row);
    final mapping = await localDb.getSyncRecord(table, localId);
    final isDeleted = row['_is_deleted'] == true || row['deleted_at'] != null;
    // Captured before the remote call: compared with the revision on disk
    // afterwards to detect an edit that landed while the request was in
    // flight (see _markUploadedRowClean).
    final revisionBefore = _rowRevision(row) ?? mapping?.localRevision ?? 0;

    if (isDeleted) {
      final remoteId = mapping?.remoteId;
      if (remoteId != null) {
        await _withTimeout(remoteDb.delete(table, remoteId), table);
        result.deleted++;
      }
      await localDb.hardDelete(table, localId);
      return;
    }

    String remoteId;
    final knownRemoteId = mapping?.remoteId;
    if (knownRemoteId == null) {
      try {
        remoteId = await _withTimeout(
          remoteDb.insert(table, payload, idempotencyKey: localId),
          table,
        );
      } on Object {
        // Idempotent recovery: if a previous insert succeeded but its response
        // was lost, adopt the existing remote row instead of duplicating it.
        final existing = await remoteDb.getById(table, localId);
        if (existing == null) rethrow;
        remoteId = existing['id'].toString();
      }
    } else {
      final affected = await _withTimeout(
        remoteDb.update(table, knownRemoteId, payload, idempotencyKey: localId),
        table,
      );
      if (affected == 0) {
        // Remote row disappeared; recreate it with the known key.
        remoteId = await _withTimeout(
          remoteDb.insert(table, {
            ...payload,
            'id': knownRemoteId,
          }, idempotencyKey: knownRemoteId),
          table,
        );
      } else {
        remoteId = knownRemoteId;
      }
    }

    try {
      await _markUploadedRowClean(
        table,
        localId: localId,
        remoteId: remoteId,
        payload: payload,
        uploadedRevision: revisionBefore,
      );
    } on Object {
      // The remote write already succeeded. If recording it locally fails,
      // queue the acknowledgement instead of re-uploading on the next pass:
      // the queued operation is idempotent and simply finishes the commit.
      // The delivery is reported as a failure so the caller does not count it
      // as uploaded and the queued operation is the single source of truth.
      try {
        await _enqueueDeliveredUpload(
          table,
          row,
          remoteId: remoteId,
          payload: payload,
        );
      } on Object {
        // Not even the acknowledgement could be stored (the queue is
        // unwritable while the app is closing or the disk is full). The
        // server still holds [payload] while the mapping stayed dirty, so the
        // next pass that can write probes the remote row (insert) or updates
        // it idempotently and settles it. Nothing is lost.
        throw SyncError(
          'Upload for $table/$localId was delivered remotely but neither the '
          'local commit nor its queue entry could be written.',
          code: SyncErrorCode.localCommit,
          tableName: table,
        );
      }
      throw SyncError(
        'Upload for $table/$localId was delivered remotely but could not be '
        'recorded locally; queued to finish the local commit.',
        code: SyncErrorCode.localCommit,
        tableName: table,
      );
    }
    result.uploaded++;
  }

  /// Queues an upload that was delivered remotely but could not be recorded
  /// locally, so the durable queue completes the local commit on the next pass.
  ///
  /// The queued payload carries the engine's internal `_local_revision`
  /// marker (stripped again by [_operationPayload] before any remote call) so
  /// completion can tell whether the row was edited again afterwards.
  Future<void> _enqueueDeliveredUpload(
    String table,
    Map<String, dynamic> row, {
    required String remoteId,
    required Map<String, dynamic> payload,
  }) async {
    final localId = row['id'].toString();
    final mapping = await localDb.getSyncRecord(table, localId);
    final isDeleted = row['_is_deleted'] == true || row['deleted_at'] != null;
    final type = isDeleted
        ? SyncOperationType.delete
        : mapping?.remoteId == null
        ? SyncOperationType.insert
        : SyncOperationType.update;
    final id = '${table}_${localId}_${type.name}';
    final existing = queue.pendingOperations
        .where((op) => op.id == id)
        .firstOrNull;
    await queue.enqueue(
      SyncOperation(
        id: id,
        tableName: table,
        type: type,
        data: isDeleted ? null : _queuedPayload(payload, row),
        localId: localId,
        remoteId: mapping?.remoteId ?? remoteId,
        createdAt: existing?.createdAt ?? DateTime.now(),
        retryCount: existing?.retryCount ?? 0,
        idempotencyKey: mapping?.remoteId ?? remoteId,
      ),
    );
  }

  /// Returns the clean upload [payload] plus the internal `_local_revision`
  /// marker for storage on a queued operation. The marker is never sent to
  /// the remote database: [_operationPayload] removes it before every call.
  Map<String, dynamic> _queuedPayload(
    Map<String, dynamic> payload,
    Map<String, dynamic> row,
  ) {
    final revision = _rowRevision(row);
    if (revision == null) return payload;
    return {...payload, _localRevisionKey: revision};
  }

  /// Records a successful upload for [localId] without losing concurrent edits.
  ///
  /// `SyncRecord.localUpdatedAt` deliberately keeps the last *applied remote*
  /// timestamp (that is what conflict detection compares against), so it does
  /// not move when the user edits a row. The row's own `updated_at` column is
  /// the signal that does: a local edit or soft delete bumps it. We therefore
  /// re-read the row and keep the mapping dirty when its `updated_at` is newer
  /// than the timestamp that was actually uploaded.
  ///
  /// `updated_at` alone cannot detect an edit that landed in the same
  /// millisecond as the uploaded snapshot, so the guard also compares the
  /// monotonic [SyncRecord.localRevision]: [uploadedRevision] is the value
  /// captured before the request was sent, and a different value on disk means
  /// the row was written again while the request was in flight.
  ///
  /// Without this check an edit made while the request was in flight was
  /// marked clean and the next pull overwrote it with the server row.
  ///
  /// A row deleted locally while the upload was in flight is likewise kept
  /// dirty so its deletion is pushed next.
  Future<void> _markUploadedRowClean(
    String table, {
    required String localId,
    required String remoteId,
    required Map<String, dynamic> payload,
    int uploadedRevision = 0,
  }) async {
    final now = _now();
    final mapping = await localDb.getSyncRecord(table, localId);
    // Instant the upload was sent (device clock). Everything this client
    // wrote locally before [uploadedAt] was already part of [payload]; any
    // local write stamped after it happened while the request was in flight.
    final uploadSentAt = _parseDateTime(payload['updated_at']) ?? now;
    final row = await localDb.getById(table, localId, includeDeleted: true);
    final rowUpdatedAt = _parseDateTime(row?['updated_at']);
    final localDeleted =
        row != null && row['deleted_at'] != null ||
        (mapping?.isDeleted ?? false);
    // A local edit bumps the row's `updated_at` and the mapping's revision;
    // a soft delete sets both `updated_at` and `deleted_at`. Anything newer
    // than what we sent means the row changed while the request was in flight.
    final revisionMoved =
        mapping != null && mapping.localRevision != uploadedRevision;
    final editedWhileInFlight =
        localDeleted ||
        revisionMoved ||
        (rowUpdatedAt != null && rowUpdatedAt.isAfter(uploadSentAt));
    // Remember exactly what was sent so the echo the next pull reads back is
    // recognised as this upload, not as a concurrent remote write (see
    // [_isEchoOfOwnUpload]).
    _uploadedPayloads[_conflictKey(table, localId)] = payload;
    _uploadedRevisions[_conflictKey(table, localId)] = uploadedRevision;

    // The server holds [payload] either way, and the watermark records the
    // device-clock instant this upload was sent: enough to recognise its echo
    // after a restart and to tell a later remote write from an older one. It
    // is recorded in both branches.
    if (editedWhileInFlight) {
      // Keep the dirty flag: the local row is newer than what we uploaded.
      await localDb.saveSyncRecord(
        (mapping ??
                SyncRecord(
                  tableName: table,
                  localId: localId,
                  localUpdatedAt: now,
                  createdAt: now,
                ))
            .copyWith(
              remoteId: remoteId,
              uploadedAt: now,
              // The upload reached the server after anything it had seen
              // before: the applied version moves to the upload instant so
              // an older remote write still travelling is not applied, while
              // the echo (and any later write) is.
              remoteUpdatedAt: now,
            ),
      );
      return;
    }
    await localDb.saveSyncRecord(
      (mapping ??
              SyncRecord(
                tableName: table,
                localId: localId,
                localUpdatedAt: now,
                createdAt: now,
              ))
          .copyWith(
            remoteId: remoteId,
            localUpdatedAt: now,
            remoteUpdatedAt: now,
            isDirty: false,
            isDeleted: false,
            uploadedAt: now,
          ),
    );
  }

  Future<void> _enqueueFailedUpload(
    String table,
    Map<String, dynamic> row,
    SyncError error,
  ) async {
    final localId = row['id'].toString();
    final isDeleted = row['_is_deleted'] == true || row['deleted_at'] != null;
    final mapping = await localDb.getSyncRecord(table, localId);
    final type = isDeleted
        ? SyncOperationType.delete
        : mapping?.remoteId == null
        ? SyncOperationType.insert
        : SyncOperationType.update;
    final id = '${table}_${localId}_${type.name}';
    final existing = queue.pendingOperations
        .where((op) => op.id == id)
        .firstOrNull;
    final retryCount = existing?.retryCount ?? 0;
    final operation = SyncOperation(
      id: id,
      tableName: table,
      type: type,
      data: isDeleted
          ? null
          : _queuedPayload(_prepareUploadPayload(table, row), row),
      localId: localId,
      remoteId: mapping?.remoteId,
      createdAt: existing?.createdAt ?? DateTime.now(),
      retryCount: retryCount,
      lastError: error.message,
      notBefore: DateTime.now().add(_backoff(retryCount + 1)),
      idempotencyKey: mapping?.remoteId ?? localId,
    );
    await queue.enqueue(operation);
    // The failure is recorded on the mapping. Persisting it is best effort:
    // the durable queue entry already carries `lastError`, and a mapping
    // write failing here (storage full, database closed) must not hide the
    // queued operation or turn the pass into an unhandled error.
    if (mapping != null) {
      try {
        await localDb.saveSyncRecord(
          mapping.copyWith(lastError: error.message),
        );
      } on Object {
        // Ignore: the error is already visible through the queue and events.
      }
    }
    _emit(
      SyncEvent(
        type: SyncEventType.operationQueued,
        tableName: table,
        error: error,
        message: 'Queued $id',
        timestamp: DateTime.now(),
      ),
    );
  }

  /// Returns the operation payload without engine-internal `_`-prefixed
  /// markers (`_local_revision`), which must never reach the remote database.
  Map<String, dynamic> _operationPayload(SyncOperation operation) {
    final data = operation.data;
    if (data == null) return const <String, dynamic>{};
    return Map<String, dynamic>.from(data)
      ..removeWhere((key, _) => key.startsWith('_'));
  }

  Future<String?> _executeOperation(SyncOperation operation) async {
    final payload = _operationPayload(operation);
    switch (operation.type) {
      case SyncOperationType.insert:
        // Idempotent recovery for queued inserts: a previous attempt may have
        // reached the server and only its acknowledgement was lost (or the
        // local commit failed after delivery). Probe for the row first and
        // adopt it instead of issuing a second insert, which every remote
        // would have to de-duplicate again — and not all of them do.
        final probeId = operation.remoteId ?? operation.localId;
        if (probeId != null) {
          try {
            final existing = await remoteDb.getById(
              operation.tableName,
              probeId,
            );
            if (existing != null) return existing['id'].toString();
          } on Object {
            // A probe failure is not fatal: fall through to the insert, which
            // reports the real connectivity error with its own retry policy.
          }
        }
        try {
          return await _withTimeout(
            remoteDb.insert(
              operation.tableName,
              payload,
              idempotencyKey: operation.idempotencyKey,
            ),
            operation.tableName,
          );
        } on Object {
          // The probe missed (or the server committed between probe and
          // insert): check once more so a lost ack after the insert is still
          // adopted instead of duplicated.
          if (probeId != null) {
            try {
              final existing = await remoteDb.getById(
                operation.tableName,
                probeId,
              );
              if (existing != null) return existing['id'].toString();
            } on Object {
              // Keep the original insert error below.
            }
          }
          rethrow;
        }
      case SyncOperationType.update:
        if (operation.remoteId == null) {
          throw SyncError(
            'Update operation ${operation.id} has no remoteId',
            code: SyncErrorCode.schema,
            tableName: operation.tableName,
          );
        }
        await _withTimeout(
          remoteDb.update(
            operation.tableName,
            operation.remoteId!,
            payload,
            idempotencyKey: operation.idempotencyKey,
          ),
          operation.tableName,
        );
        return operation.remoteId;
      case SyncOperationType.delete:
        if (operation.remoteId == null) {
          throw SyncError(
            'Delete operation ${operation.id} has no remoteId',
            code: SyncErrorCode.schema,
            tableName: operation.tableName,
          );
        }
        await _withTimeout(
          remoteDb.delete(operation.tableName, operation.remoteId!),
          operation.tableName,
        );
        return operation.remoteId;
    }
  }

  /// Completes a delivered [operation] by saving the clean mapping and removing
  /// the operation from the durable queue in one atomic step.
  ///
  /// The mapping is only cleared when the local row was not edited again while
  /// the operation was queued; a newer local edit keeps the dirty flag so the
  /// next pass uploads it. The check is based on the monotonic
  /// [SyncRecord.localRevision] carried by the payload (`_local_revision`),
  /// with the operation's `updated_at` as the fallback for operations queued
  /// before the revision existed.
  Future<void> _completeOperationAtomically(
    SyncOperation operation, {
    String? resolvedRemoteId,
  }) async {
    if (operation.localId == null) {
      await queue.removeOperation(operation.id);
      return;
    }
    final mapping = await localDb.getSyncRecord(
      operation.tableName,
      operation.localId!,
    );
    if (mapping == null || !mapping.isDirty) {
      await queue.removeOperation(operation.id);
      return;
    }
    final opRevision = operation.data?[_localRevisionKey];
    final editedSinceQueued = opRevision is int
        ? mapping.localRevision != opRevision
        : _editedSinceQueuedByTimestamp(operation, mapping);
    if (editedSinceQueued) {
      // The user edited the row again while the operation was queued: keep
      // the dirty flag and let the next pass upload the newer edit.
      await queue.removeOperation(operation.id);
      return;
    }
    final clean = mapping.copyWith(
      isDirty: false,
      remoteUpdatedAt: DateTime.now(),
      remoteId: mapping.remoteId ?? resolvedRemoteId ?? operation.remoteId,
    );
    await queue.removeOperation(
      operation.id,
      withMapping: clean,
      previousMapping: mapping,
      // The remote call already succeeded. If recording the commit fails, the
      // retry must happen on the next pass rather than after the backoff of
      // an earlier failure.
      clearRetryWindow: true,
    );
  }

  /// Fallback for queued operations written before `_local_revision` existed:
  /// compare the mapping's last applied remote timestamp with the operation's
  /// own `updated_at`. A mapping that already moved past the queued payload
  /// belongs to a newer edit.
  bool _editedSinceQueuedByTimestamp(
    SyncOperation operation,
    SyncRecord mapping,
  ) {
    final opUpdatedAt = _parseDateTime(operation.data?['updated_at']);
    return opUpdatedAt != null && mapping.localUpdatedAt.isAfter(opUpdatedAt);
  }

  /// Whether [operation] was built from the row's current revision, i.e. the
  /// row was not written again after the operation was queued.
  bool _operationMatchesMapping(SyncOperation operation, SyncRecord mapping) {
    final opRevision = operation.data?[_localRevisionKey];
    if (opRevision is int) return mapping.localRevision == opRevision;
    return !_editedSinceQueuedByTimestamp(operation, mapping);
  }

  /// Resolves queue entries left behind by a crash or a failed commit.
  ///
  /// A process can die after the remote call succeeded but before the queue
  /// entry was removed. On the next [initialize] such an entry is checked
  /// against the local row:
  ///
  /// * the local row and its mapping are gone — the delete operation had
  ///   already been applied locally, so the entry is discarded;
  /// * the mapping is already clean — the operation was completed, only the
  ///   queue row survived, so the entry is discarded;
  /// * the mapping is dirty but carries a different local revision than the
  ///   queued payload — the user edited the row again after the operation was
  ///   queued, so the entry was superseded and is discarded;
  /// * otherwise the entry is a genuine pending operation and is left alone.
  Future<void> _reconcileOrphanedOperations() async {
    for (final operation in queue.pendingOperations) {
      final localId = operation.localId;
      if (localId == null) continue;
      final mapping = await localDb.getSyncRecord(operation.tableName, localId);
      final row = await localDb.getById(
        operation.tableName,
        localId,
        includeDeleted: true,
      );
      final bool orphan;
      if (operation.type == SyncOperationType.delete) {
        // A delete removes the row and its mapping before the queue entry is
        // dropped, so either one still existing means the entry is pending.
        orphan = mapping == null && row == null;
      } else if (mapping != null) {
        // The mapping is still dirty when the row was edited again after the
        // operation was queued, so only a clean mapping marks it delivered.
        orphan =
            !mapping.isDirty || !_operationMatchesMapping(operation, mapping);
      } else {
        orphan = row == null;
      }
      if (!orphan) continue;
      await queue.removeOperation(operation.id);
      _emit(
        SyncEvent(
          type: SyncEventType.operationProcessed,
          tableName: operation.tableName,
          message: 'Discarded already-applied operation ${operation.id}',
          timestamp: DateTime.now(),
        ),
      );
    }
  }

  Future<T> _withTimeout<T>(Future<T> future, String tableName) {
    return future.timeout(
      config.syncTimeout,
      onTimeout: () => throw SyncError(
        'Remote request timed out after ${config.syncTimeout.inSeconds}s',
        code: SyncErrorCode.timeout,
        tableName: tableName,
      ),
    );
  }

  ConflictResolution _resolveStrategy(String table, Conflict conflict) {
    final tableConfig = config.configFor(table);
    final custom =
        tableConfig.customConflictResolver ??
        config.customConflictResolvers?[table];
    if (custom != null) return custom(conflict);
    final tableResolution = tableConfig.conflictResolution;
    if (tableResolution != null) return tableResolution;
    return conflictResolver.resolve(conflict);
  }

  Future<void> _persistCursor(String table) async {
    final cursor = _cursors[table];
    if (cursor != null) {
      // JSON keeps both halves of the keyset position. Older releases stored
      // a bare ISO-8601 timestamp; [_parseCursor] still reads that format.
      await localDb.setMeta(
        '$_cursorPrefix$table',
        jsonEncode(<String, Object?>{
          't': cursor.changeTime.toUtc().toIso8601String(),
          'id': cursor.recordId,
        }),
      );
    }
  }

  /// Parses a persisted cursor in either the current JSON form
  /// (`{"t": "...", "id": "..."}`) or the legacy bare timestamp form (epoch
  /// milliseconds or ISO-8601) written by releases before 3.5.0.
  SyncCursor? _parseCursor(String? raw) {
    if (raw == null || raw.isEmpty) return null;
    final trimmed = raw.trim();
    if (trimmed.startsWith('{')) {
      try {
        final decoded = jsonDecode(trimmed);
        if (decoded is Map) {
          final time = _parseDateTime(decoded['t']);
          if (time == null) return null;
          final id = decoded['id'];
          return SyncCursor(
            changeTime: time,
            recordId: id is String && id.isNotEmpty ? id : null,
          );
        }
      } on FormatException {
        return null;
      }
    }
    final asInt = int.tryParse(trimmed);
    if (asInt != null) {
      return SyncCursor(changeTime: DateTime.fromMillisecondsSinceEpoch(asInt));
    }
    final parsed = DateTime.tryParse(trimmed);
    return parsed == null ? null : SyncCursor(changeTime: parsed);
  }

  // Status changes are accompanied by broadcast events via _emit.
  // ignore: use_setters_to_change_properties
  void _setStatus(SyncStatus status) {
    _status = status;
  }

  void _emit(SyncEvent event) {
    try {
      config.logger?.call(event);
    } on Object {
      // A failing diagnostic sink must never break synchronization.
    }
    SyncTelemetry.emit(SyncTelemetry.fromSyncEvent(event));
    if (!_eventController.isClosed) {
      _eventController.add(event);
    }
  }

  bool _shouldPull(String table) =>
      config.configFor(table).direction != SyncDirection.pushOnly;

  bool _shouldPush(String table) =>
      config.configFor(table).direction != SyncDirection.pullOnly;

  bool _isFatal(SyncErrorCode code) =>
      code == SyncErrorCode.auth ||
      code == SyncErrorCode.permission ||
      code == SyncErrorCode.schema;

  Duration _backoff(int attempt) {
    // Attempt 0 is treated like attempt 1: a negative exponent used to truncate
    // `pow(2, -1)` to 0 and schedule an immediate, zero-delay retry storm.
    final exponent = attempt < 1 ? 0 : attempt - 1;
    final baseMs = config.retryBaseDelay.inMilliseconds;
    // Clamp the exponent before computing the power: a long-lived queue can
    // reach high retry counts and `pow` would overflow the int arithmetic.
    final rawMs = baseMs * pow(2, exponent.clamp(0, 30)).toInt();
    final maxMs = config.retryMaxDelay.inMilliseconds;
    final capped = min(rawMs, maxMs);
    final jitter = _jitter.nextInt((capped * 0.2).clamp(1, 100000).toInt());
    return Duration(milliseconds: capped + jitter);
  }

  bool _rowsDiffer(Map<String, dynamic>? local, Map<String, dynamic> remote) {
    if (local == null) return true;
    final keys = <String>{
      ...local.keys.where((key) => !key.startsWith('_')),
      ...remote.keys.where((key) => !key.startsWith('_')),
    }..removeAll({'updated_at', 'deleted_at'});
    for (final key in keys) {
      if (!_valuesEqual(local[key], remote[key])) {
        return true;
      }
    }
    return false;
  }

  bool _valuesEqual(Object? a, Object? b) {
    if (a == b) return true;
    if (a == null || b == null) return false;
    // SQLite stores booleans as 0/1 while remote databases (such as Postgres)
    // return native bool values.
    if (a is bool && b is num) return (a ? 1 : 0) == b;
    if (b is bool && a is num) return (b ? 1 : 0) == a;
    if (a is num && b is num) return a.toDouble() == b.toDouble();
    if (a is DateTime && b is DateTime) {
      return a.microsecondsSinceEpoch == b.microsecondsSinceEpoch;
    }
    return false;
  }

  DateTime? _parseDateTime(Object? value) {
    if (value == null) return null;
    if (value is DateTime) return value.toUtc();
    if (value is num) {
      return DateTime.fromMillisecondsSinceEpoch(value.toInt(), isUtc: true);
    }
    final text = value.toString();
    final ms = int.tryParse(text);
    return ms != null
        ? DateTime.fromMillisecondsSinceEpoch(ms, isUtc: true)
        : DateTime.tryParse(text)?.toUtc();
  }

  /// Timestamp that places [row] in the pull order.
  ///
  /// Shared with the remote keyset query through [remoteRowChangeTime]: the
  /// later of `updated_at` and `deleted_at`. A soft delete that lands after
  /// the last edit moves the row forward in the order; a tombstone whose
  /// `updated_at` is newer (restore) does not move it backwards. Using the
  /// same key on both sides means the keyset cursor can never skip a row.
  ///
  /// The returned value is always non-null so the cursor can advance on every
  /// row; rows without either timestamp sort before every real timestamp.
  DateTime _rowChangeTime(Map<String, dynamic> row) =>
      remoteRowChangeTime(row) ?? _epoch;

  static final DateTime _epoch = DateTime.fromMillisecondsSinceEpoch(0);
}
