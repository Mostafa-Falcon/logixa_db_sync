import 'dart:async';

import 'package:flutter/foundation.dart';

import 'package:logixa_db_sync/src/adapters/crypto_adapter.dart';
import 'package:logixa_db_sync/src/adapters/document_cache.dart';
import 'package:logixa_db_sync/src/adapters/storage_adapter.dart';
import 'package:logixa_db_sync/src/config/sync_config.dart';
import 'package:logixa_db_sync/src/local/change_tracker.dart';
import 'package:logixa_db_sync/src/local/local_database.dart';
import 'package:logixa_db_sync/src/models/conflict.dart';
import 'package:logixa_db_sync/src/models/remote_change.dart';
import 'package:logixa_db_sync/src/models/sync_command.dart';
import 'package:logixa_db_sync/src/models/sync_error.dart';
import 'package:logixa_db_sync/src/models/sync_event.dart';
import 'package:logixa_db_sync/src/models/sync_health.dart';
import 'package:logixa_db_sync/src/models/sync_statistics.dart';
import 'package:logixa_db_sync/src/models/sync_status.dart';
import 'package:logixa_db_sync/src/models/sync_table_result.dart';
import 'package:logixa_db_sync/src/models/sync_telemetry.dart';
import 'package:logixa_db_sync/src/network/network_monitor.dart';
import 'package:logixa_db_sync/src/remote/remote_database.dart';
import 'package:logixa_db_sync/src/sync/command_queue.dart';
import 'package:logixa_db_sync/src/sync/conflict_resolver.dart';
import 'package:logixa_db_sync/src/sync/sync_engine.dart';
import 'package:logixa_db_sync/src/sync/sync_queue.dart';

/// High-level entry point coordinating local storage, remote storage,
/// connectivity, periodic sync, realtime updates, and conflict handling.
class SyncController extends ChangeNotifier {
  /// Creates a sync controller.
  ///
  /// When [config].enableLocalEncryption is true, [cryptoAdapter] is required
  /// and [storageAdapter] (or the built-in local metadata store) is encrypted
  /// with AES-256-GCM.
  SyncController({
    required SyncConfig config,
    required LocalDatabase localDb,
    required RemoteDatabase remoteDb,
    required NetworkMonitor networkMonitor,
    StorageAdapter? storageAdapter,
    CryptoAdapter? cryptoAdapter,
    ConflictResolver? conflictResolver,
  }) : assert(
         !config.enableLocalEncryption || cryptoAdapter != null,
         'cryptoAdapter is required when enableLocalEncryption is true',
       ),
       _config = config,
       _localDb = localDb,
       _remoteDb = remoteDb,
       _networkMonitor = networkMonitor {
    if (config.tables.isEmpty) {
      throw ArgumentError.value(
        config.tables,
        'config.tables',
        'At least one table is required',
      );
    }
    if (config.maxRetries < 0 || config.batchSize <= 0) {
      throw ArgumentError('maxRetries must be >= 0 and batchSize must be > 0');
    }
    if (config.autoSyncInterval <= Duration.zero ||
        config.syncTimeout <= Duration.zero) {
      throw ArgumentError('autoSyncInterval and syncTimeout must be positive');
    }
    final baseStorage = storageAdapter ?? LocalMetaStorageAdapter(localDb);
    final effectiveStorage = config.enableLocalEncryption
        ? EncryptedStorageAdapter(baseStorage, cryptoAdapter!)
        : baseStorage;
    _storage = SyncStorageAdapter(effectiveStorage);
    _cache = DocumentCache(effectiveStorage);
    _commandQueue = CommandQueue(effectiveStorage);
    _engine = SyncEngine(
      config: config,
      localDb: localDb,
      remoteDb: remoteDb,
      changeTracker: ChangeTracker(localDb),
      conflictResolver:
          conflictResolver ??
          DefaultConflictResolver(
            defaultStrategy: config.defaultConflictResolution,
          ),
      queue: SyncQueue(localDb),
      commandQueue: _commandQueue,
      resolveLocalId: resolveLocalId,
    );
  }

  final SyncConfig _config;
  final LocalDatabase _localDb;
  final RemoteDatabase _remoteDb;
  final NetworkMonitor _networkMonitor;
  late final SyncEngine _engine;
  late final SyncStorageAdapter _storage;
  late final DocumentCache _cache;
  late final CommandQueue _commandQueue;

  final StreamController<SyncEvent> _events =
      StreamController<SyncEvent>.broadcast();
  StreamSubscription<SyncEvent>? _eventSubscription;
  StreamSubscription<NetworkStatus>? _networkSubscription;
  StreamSubscription<RemoteChange>? _realtimeSubscription;
  Timer? _autoSyncTimer;
  Timer? _queueRetryTimer;
  final Map<String, Timer> _realtimeTimers = {};
  final List<Conflict> _pendingConflicts = [];
  Future<void>? _syncInFlight;

  SyncStatus _status = SyncStatus.idle;
  SyncError? _lastError;
  DateTime? _lastSyncTime;
  bool _isRealtimeActive = false;
  bool _initialized = false;
  bool _disposed = false;

  /// Current synchronization status.
  SyncStatus get status => _status;

  /// Timestamp of the last successful full synchronization.
  DateTime? get lastSyncTime => _lastSyncTime;

  /// Whether a sync pass is currently running.
  bool get isSyncing => _engine.isSyncing;

  /// Whether the network monitor currently reports connectivity.
  ///
  /// `unknown` (connectivity not evaluated yet) counts as online so startup
  /// never blocks a first sync; only an explicit `disconnected` is offline.
  bool get isOnline =>
      _networkMonitor.currentStatus != NetworkStatus.disconnected;

  /// Whether realtime Postgres Changes subscriptions are active.
  bool get isRealtimeActive => _isRealtimeActive;

  /// Conflicts detected by automatic resolution and awaiting manual handling.
  List<Conflict> get pendingConflicts => List.unmodifiable(_pendingConflicts);

  /// Broadcast stream of synchronization, connectivity and realtime events.
  Stream<SyncEvent> get eventStream => _events.stream;

  /// Underlying engine, exposed for advanced integrations.
  SyncEngine get engine => _engine;

  /// Change tracker used to enumerate locally dirty rows.
  ChangeTracker get changeTracker => _engine.changeTracker;

  /// Most recent fatal error (auth, permission, schema) or `null`.
  SyncError? get lastError => _lastError;

  /// TTL-aware JSON document cache backed by the configured [StorageAdapter].
  DocumentCache get cache => _cache;

  /// Durable FIFO queue for offline RPCs and business commands.
  CommandQueue get commandQueue => _commandQueue;

  /// Opens databases, restores state, starts monitoring and realtime.
  Future<void> initialize() async {
    if (_initialized) return;
    await _localDb.open();
    await _remoteDb.connect();
    await _engine.initialize();

    _lastSyncTime = await _storage.loadLastSyncTime();
    final savedStatus = await _storage.loadSyncStatus();
    if (savedStatus != null && savedStatus != SyncStatus.syncing) {
      _status = savedStatus;
    }
    await _engine.restoreCursors(await _storage.loadTableCursors());

    await _networkMonitor.start();
    _networkSubscription = _networkMonitor.statusStream.listen(
      _handleConnectivityChange,
    );
    _eventSubscription = _engine.eventStream.listen((event) {
      _handleEngineEvent(event);
      _emit(event, notify: false);
    });

    _initialized = true;
    if (isOnline) {
      _startRealtime();
      if (_config.autoSyncOnConnectivity) {
        _startAutoSync();
        unawaited(sync());
      }
    }
    _notify();
  }

  /// Runs a full synchronization pass; concurrent calls share one pass.
  Future<void> sync() async {
    if (_disposed) return;
    final inFlight = _syncInFlight;
    if (inFlight != null) return inFlight;
    final future = _performSync();
    _syncInFlight = future;
    try {
      await future;
    } finally {
      _syncInFlight = null;
    }
  }

  /// Synchronizes only [tableName].
  Future<SyncTableResult> syncTable(String tableName) async {
    if (_disposed) return SyncTableResult(tableName: tableName);
    if (!isOnline) {
      _status = SyncStatus.offline;
      _notify();
      return SyncTableResult(tableName: tableName);
    }
    final result = await _engine.syncTable(tableName);
    if (_disposed) return result;
    _status = _engine.status;
    await _storage.saveSyncStatus(_status);
    await _storage.saveTableCursors(_engine.tableCursors);
    _notify();
    return result;
  }

  /// Pulls remote changes for [tableName] without pushing local edits.
  Future<SyncTableResult> pullTable(String tableName) async {
    if (_disposed) return SyncTableResult(tableName: tableName);
    if (!isOnline) {
      _status = SyncStatus.offline;
      _notify();
      return SyncTableResult(tableName: tableName);
    }
    final result = await _engine.pullTable(tableName);
    if (_disposed) return result;
    _status = result.hasErrors
        ? SyncStatus.error
        : _pendingConflicts.isEmpty
        ? SyncStatus.success
        : SyncStatus.conflict;
    await _storage.saveSyncStatus(_status);
    await _storage.saveTableCursors(_engine.tableCursors);
    _notify();
    return result;
  }

  /// Pushes local edits for [tableName] without pulling remote changes.
  Future<SyncTableResult> pushTable(String tableName) async {
    if (_disposed) return SyncTableResult(tableName: tableName);
    if (!isOnline) {
      _status = SyncStatus.offline;
      _notify();
      return SyncTableResult(tableName: tableName);
    }
    final result = await _engine.pushTable(tableName);
    if (_disposed) return result;
    _status = result.hasErrors
        ? SyncStatus.error
        : _pendingConflicts.isEmpty
        ? SyncStatus.success
        : SyncStatus.conflict;
    await _storage.saveSyncStatus(_status);
    _notify();
    return result;
  }

  /// Applies a manual [resolution] to a detected [conflict].
  ///
  /// For strategies that keep local data, a table synchronization is triggered
  /// immediately to upload the resolved version.
  Future<void> resolveConflict(
    Conflict conflict,
    ConflictResolution resolution,
  ) async {
    if (_disposed) return;
    await _engine.resolveConflict(conflict, resolution);
    if (_disposed) return;
    _pendingConflicts.removeWhere((c) => c.id == conflict.id);
    _status = _pendingConflicts.isEmpty
        ? SyncStatus.success
        : SyncStatus.conflict;
    await _storage.saveSyncStatus(_status);
    _notify();
    if (resolution != ConflictResolution.serverWins && isOnline) {
      await syncTable(conflict.tableName);
    }
  }

  /// Clears persisted remote cursors so the next sync performs a full pull.
  Future<void> resetCursors() async {
    if (_disposed) return;
    await _engine.resetCursors();
    if (_disposed) return;
    await _storage.saveTableCursors(_engine.tableCursors);
    _notify();
  }

  /// Drains due operations in the durable retry queue.
  Future<void> processQueue() async {
    if (_disposed) return;
    await _engine.processQueue();
    if (_disposed) return;
    _scheduleQueueRetry();
    _notify();
  }

  /// Discards all operations in the retry queue.
  Future<void> clearQueue() async {
    if (_disposed) return;
    await _engine.queue.clear();
    _queueRetryTimer?.cancel();
    _queueRetryTimer = null;
    _notify();
  }

  /// Registers a custom handler for queued [SyncCommand] executions.
  void registerCommandHandler(String commandName, CommandHandler handler) =>
      _engine.registerCommandHandler(commandName, handler);

  /// Enqueues an offline RPC or business command to run on connectivity.
  ///
  /// When [executeImmediately] is true and connectivity is available, drains
  /// the command queue right away.
  Future<SyncCommand> enqueueCommand(
    String commandName, {
    Map<String, dynamic> params = const <String, dynamic>{},
    String? idempotencyKey,
    bool executeImmediately = true,
  }) async {
    if (_disposed) {
      throw StateError('SyncController has been disposed');
    }
    final command = await _engine.enqueueCommand(
      commandName,
      params: params,
      idempotencyKey: idempotencyKey,
    );
    _notify();
    if (executeImmediately && isOnline) {
      await processCommands();
    }
    return command;
  }

  /// Drains eligible commands from [commandQueue] in FIFO order.
  Future<void> processCommands() async {
    if (_disposed) return;
    await _engine.processCommands();
    if (_disposed) return;
    _scheduleQueueRetry();
    _notify();
  }

  /// Clears all pending queued commands.
  Future<void> clearCommands() async {
    if (_disposed) return;
    await _commandQueue.clear();
    _notify();
  }

  /// Resolves a temporary local identifier (for example `offline_...`) to the
  /// real server identifier produced when its creation command replays.
  ///
  /// Scans every pending command's params (including nested lists/maps such as
  /// `p_services`) and replaces [localId] with [remoteId]. Retry metadata is
  /// reset so the remapped command runs on the next pass.
  ///
  /// Returns `true` when at least one pending command was updated.
  Future<bool> resolveLocalId({
    required String localId,
    required Object? remoteId,
    Iterable<String> remapParamValues = const <String>[],
  }) async {
    if (_disposed ||
        localId.isEmpty ||
        remoteId == null ||
        remoteId.toString().isEmpty) {
      return false;
    }
    final target = remoteId.toString();
    var changed = false;
    // الإزاحة متكررة لأوامر قد تكون نفسها تحتوي المعرّف لأكثر من مرة.
    for (final command in _commandQueue.pendingCommands.toList()) {
      final replaced = _replaceInValue(command.params, localId, target);
      if (replaced is! Map<String, dynamic> ||
          replaced.toString() == command.params.toString()) {
        continue;
      }
      await _commandQueue.update(command.id, command.copyWithParams(replaced));
      changed = true;
    }
    if (changed) _notify();
    return changed;
  }

  /// Recursively replaces every occurrence of [localId] inside strings, lists
  /// and maps (including JSON-encoded strings such as `p_services`).
  static Object? _replaceInValue(Object? value, String localId, String target) {
    if (value is String) {
      if (!value.contains(localId) || value.contains(target)) return value;
      return value.replaceAll(localId, target);
    }
    if (value is List) {
      return value
          .map((e) => _replaceInValue(e, localId, target))
          .toList(growable: false);
    }
    if (value is Map) {
      return <String, dynamic>{
        for (final entry in value.entries)
          entry.key.toString(): _replaceInValue(entry.value, localId, target),
      };
    }
    return value;
  }

  /// Requests cancellation of the running synchronization pass.
  void cancelSync() => _engine.cancelSync();

  /// Entry point for a host application's background worker.
  ///
  /// Throws a [StateError] unless [SyncConfig.backgroundSyncEnabled] is true.
  /// Background scheduling itself is owned by the host application.
  Future<void> runBackgroundSync() async {
    if (_disposed) return;
    if (!_config.backgroundSyncEnabled) {
      throw StateError('backgroundSyncEnabled is false in SyncConfig');
    }
    await _performSync();
  }

  /// Returns a point-in-time diagnostics snapshot.
  Future<SyncStatistics> statistics() async {
    return SyncStatistics(
      status: _status,
      isOnline: isOnline,
      isRealtimeActive: _isRealtimeActive,
      lastSyncTime: _lastSyncTime,
      pendingByTable: await _engine.changeTracker.countPendingChanges(
        _config.tables,
      ),
      queueLength: _engine.queue.length,
      tableCursors: _engine.tableCursors,
      pendingConflicts: _pendingConflicts.length,
      pendingCommands: _commandQueue.length,
      nextRetryAt: _earliestRetryAt(),
    );
  }

  // Fatal error codes that require user/admin action rather than retry.
  static const Set<SyncErrorCode> _fatalErrorCodes = {
    SyncErrorCode.auth,
    SyncErrorCode.permission,
    SyncErrorCode.schema,
  };

  static bool _isFatalCode(SyncErrorCode code) =>
      _fatalErrorCodes.contains(code);

  /// Builds a health report from the current diagnostics snapshot.
  ///
  /// [staleAfter] is the age of the last successful sync after which the
  /// report flags the client as behind. [now] is injectable for tests.
  Future<SyncHealthReport> healthReport({
    Duration staleAfter = const Duration(hours: 24),
    DateTime? now,
  }) async {
    final stats = await statistics();
    return SyncHealthReport.from(
      stats,
      staleAfter: staleAfter,
      now: now,
      lastError: _lastError,
    );
  }

  /// Wipes every synchronized table locally and clears all pending sync work.
  ///
  /// Intended for sign-out and "reset application data" flows: local rows,
  /// sync mappings, persisted cursors, the retry queue, queued commands and
  /// pending conflicts are all cleared so the next sync starts from scratch.
  ///
  /// Data still present on the remote is **not** deleted; it will be pulled
  /// again on the next sync. Returns the number of local rows removed.
  Future<int> clearLocalData() async {
    if (_disposed) return 0;
    // Stop an in-flight pass first and wait for it to unwind. Clearing the
    // tables while `_engine.syncAll()` is still running let the engine write
    // pulled rows back into the "cleared" database and re-persist cursors
    // after the reset.
    _engine.cancelSync();
    final inFlight = _syncInFlight;
    if (inFlight != null) {
      await inFlight.catchError((Object _) {});
    }
    if (_disposed) return 0;
    var removed = 0;
    for (final table in _config.tables) {
      removed += await _localDb.clearTable(table);
    }
    await _engine.resetCursors();
    await _engine.queue.clear();
    await _engine.deadLetters.clear();
    await _commandQueue.clear();
    await _storage.clear();
    _pendingConflicts.clear();
    _lastError = null;
    _lastSyncTime = null;
    if (_disposed) return removed;
    _status = SyncStatus.idle;
    _notify();
    return removed;
  }

  DateTime? _earliestRetryAt() {
    final opRetry = _engine.queue.nextRetryAt;
    final cmdRetry = _commandQueue.nextRetryAt;
    if (opRetry == null) return cmdRetry;
    if (cmdRetry == null) return opRetry;
    return opRetry.isBefore(cmdRetry) ? opRetry : cmdRetry;
  }

  /// Cancels timers, realtime subscriptions and closes all adapters.
  @override
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _stopAutoSync();
    _queueRetryTimer?.cancel();
    for (final timer in _realtimeTimers.values) {
      timer.cancel();
    }
    _realtimeTimers.clear();
    await _stopRealtime();
    await _eventSubscription?.cancel();
    await _networkSubscription?.cancel();
    _engine.cancelSync();
    final inFlight = _syncInFlight;
    if (inFlight != null) {
      await inFlight.catchError((Object _) {});
    }
    await _engine.dispose();
    await _remoteDb.dispose();
    await _networkMonitor.dispose();
    await _localDb.close();
    if (!_events.isClosed) {
      await _events.close();
    }
    super.dispose();
  }

  Future<void> _performSync() async {
    if (_disposed) return;
    if (!isOnline) {
      _status = SyncStatus.offline;
      await _storage.saveSyncStatus(_status);
      _notify();
      return;
    }
    try {
      await _engine.syncAll();
      if (_disposed) return;
      // Only a clean pass counts as a successful sync. `syncAll()` returns
      // normally even when individual tables failed (status == error), so
      // recording the timestamp unconditionally marked a failed pass as
      // "last synced just now" and hid the failure from the UI.
      if (_engine.status == SyncStatus.success) {
        _lastSyncTime = DateTime.now();
        await _storage.saveLastSyncTime(_lastSyncTime!);
      }
      await _storage.saveTableCursors(_engine.tableCursors);
    } on Object catch (error) {
      if (_disposed) return;
      final syncError = SyncError.fromObject(error);
      _emit(
        SyncEvent(
          type: SyncEventType.syncFailed,
          error: syncError,
          message: syncError.message,
          timestamp: DateTime.now(),
        ),
      );
    }
    if (_disposed) return;
    _status = _engine.status;
    await _storage.saveSyncStatus(_status);
    _scheduleQueueRetry();
    _notify();
  }

  void _handleEngineEvent(SyncEvent event) {
    switch (event.type) {
      case SyncEventType.syncStarted:
      case SyncEventType.tableSyncStarted:
        _status = SyncStatus.syncing;
      case SyncEventType.syncCompleted:
        _lastError = null;
        _status = _pendingConflicts.isEmpty
            ? SyncStatus.success
            : SyncStatus.conflict;
      case SyncEventType.syncFailed:
        final error = event.error;
        if (error != null && _isFatalCode(error.code)) {
          _lastError = error;
        }
        _status = SyncStatus.error;
      case SyncEventType.syncCancelled:
        _status = SyncStatus.idle;
      case SyncEventType.conflictDetected:
        final conflict = event.conflict;
        if (conflict != null && !conflict.isResolved) {
          _pendingConflicts.removeWhere((c) => c.id == conflict.id);
          _pendingConflicts.add(conflict);
          _status = SyncStatus.conflict;
        }
      case SyncEventType.conflictResolved:
        final conflict = event.conflict;
        if (conflict != null) {
          _pendingConflicts.removeWhere((c) => c.id == conflict.id);
        }
      case SyncEventType.remoteChangeReceived:
      case SyncEventType.connectivityChanged:
      case SyncEventType.operationQueued:
      case SyncEventType.operationProcessed:
      case SyncEventType.commandQueued:
      case SyncEventType.commandProcessed:
      case SyncEventType.realtimeStarted:
      case SyncEventType.realtimeStopped:
      case SyncEventType.tableSyncCompleted:
        break;
    }
    if (!_disposed) {
      unawaited(_storage.saveSyncStatus(_status));
      _notify();
    }
  }

  void _handleConnectivityChange(NetworkStatus status) {
    if (_disposed) return;
    _emit(
      SyncEvent(
        type: SyncEventType.connectivityChanged,
        message: 'Connectivity: ${status.name}',
        timestamp: DateTime.now(),
      ),
    );
    switch (status) {
      case NetworkStatus.connected:
        _startRealtime();
        if (_config.autoSyncOnConnectivity) _startAutoSync();
        _scheduleQueueRetry();
        // عندما تأتي إشارة الاتصال من probe دوري (دون تغيّر حالة فعلي) نكتفي
        // بتفريغ الأوامر المعلّقة بدل تشغيل مزامنة كاملة عند كل نبضة probe.
        if (_status == SyncStatus.offline) {
          unawaited(sync());
        } else if (_commandQueue.isNotEmpty) {
          unawaited(processCommands());
        }
      case NetworkStatus.disconnected:
        _status = SyncStatus.offline;
        _stopAutoSync();
        unawaited(_stopRealtime());
        for (final timer in _realtimeTimers.values) {
          timer.cancel();
        }
        _realtimeTimers.clear();
      case NetworkStatus.unknown:
        break;
    }
    _notify();
  }

  void _startAutoSync() {
    if (_autoSyncTimer != null || _config.autoSyncInterval <= Duration.zero) {
      return;
    }
    _autoSyncTimer = Timer.periodic(_config.autoSyncInterval, (_) {
      if (isOnline && !isSyncing) {
        unawaited(sync());
      }
    });
  }

  void _stopAutoSync() {
    _autoSyncTimer?.cancel();
    _autoSyncTimer = null;
  }

  void _startRealtime() {
    if (!_config.realtimeEnabled ||
        _isRealtimeActive ||
        !isOnline ||
        _disposed) {
      return;
    }
    final tables = _config.tables.where((table) {
      final tableConfig = _config.configFor(table);
      return tableConfig.direction != SyncDirection.pushOnly &&
          (tableConfig.realtimeEnabled ?? true);
    });
    if (tables.isEmpty) return;

    _realtimeSubscription = _remoteDb
        .subscribeToChanges(tables, channelName: _config.realtimeChannelName)
        .listen(
          _handleRemoteChange,
          onError: (Object error) {
            _emit(
              SyncEvent(
                type: SyncEventType.syncFailed,
                error: SyncError.fromObject(error),
                message: 'Realtime stream error: $error',
                timestamp: DateTime.now(),
              ),
            );
          },
        );
    _isRealtimeActive = true;
    _emit(
      SyncEvent(
        type: SyncEventType.realtimeStarted,
        message: 'Realtime subscriptions active',
        timestamp: DateTime.now(),
      ),
    );
    _notify();
  }

  Future<void> _stopRealtime() async {
    if (!_isRealtimeActive) return;
    await _realtimeSubscription?.cancel();
    _realtimeSubscription = null;
    await _remoteDb.unsubscribe(_config.realtimeChannelName);
    _isRealtimeActive = false;
    _emit(
      SyncEvent(
        type: SyncEventType.realtimeStopped,
        message: 'Realtime subscriptions stopped',
        timestamp: DateTime.now(),
      ),
    );
    _notify();
  }

  void _handleRemoteChange(RemoteChange change) {
    if (_disposed) return;
    _emit(
      SyncEvent(
        type: SyncEventType.remoteChangeReceived,
        tableName: change.tableName,
        remoteChange: change,
        timestamp: DateTime.now(),
      ),
    );
    if (!_config.tables.contains(change.tableName) || !isOnline) return;

    void flush() {
      _realtimeTimers.remove(change.tableName);
      if (_disposed || !isOnline) return;
      unawaited(
        _engine
            .pullTable(change.tableName)
            .then((_) async {
              if (_disposed) return;
              await _engine.processQueue(tableName: change.tableName);
              if (_disposed) return;
              await _storage.saveTableCursors(_engine.tableCursors);
              _status = _engine.status;
              _notify();
            })
            .catchError((Object error) {
              if (_disposed) return;
              _emit(
                SyncEvent(
                  type: SyncEventType.syncFailed,
                  tableName: change.tableName,
                  error: SyncError.fromObject(error),
                  message: 'Realtime catch-up failed: $error',
                  timestamp: DateTime.now(),
                ),
              );
            }),
      );
    }

    _realtimeTimers[change.tableName]?.cancel();
    if (_config.realtimeThrottle == Duration.zero) {
      flush();
    } else {
      _realtimeTimers[change.tableName] = Timer(
        _config.realtimeThrottle,
        flush,
      );
    }
  }

  void _scheduleQueueRetry() {
    _queueRetryTimer?.cancel();
    _queueRetryTimer = null;
    final next = _earliestRetryAt();
    if (next == null || !isOnline || _disposed) return;
    final delay = Duration(
      milliseconds: next
          .difference(DateTime.now())
          .inMilliseconds
          .clamp(0, const Duration(hours: 1).inMilliseconds),
    );
    _queueRetryTimer = Timer(delay, () {
      unawaited(processQueue());
      unawaited(processCommands());
    });
  }

  void _emit(SyncEvent event, {bool notify = true}) {
    SyncTelemetry.emit(SyncTelemetry.fromSyncEvent(event));
    if (!_events.isClosed) {
      _events.add(event);
    }
    if (notify) _notify();
  }

  void _notify() {
    if (!_disposed) {
      notifyListeners();
    }
  }
}
