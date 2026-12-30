import 'package:logixa_db_sync/src/models/conflict.dart';
import 'package:logixa_db_sync/src/models/sync_event.dart';

/// Direction in which a table is synchronized.
enum SyncDirection {
  /// Pull remote changes and push local changes.
  bidirectional,

  /// Only pull changes from the remote database.
  pullOnly,

  /// Only push local changes to the remote database.
  pushOnly,
}

/// Callback used by [SyncConfig.logger] for structured diagnostics.
typedef SyncLogCallback = void Function(SyncEvent event);

/// Rejects a zero or negative batch size before it can reach a pagination or
/// batched-upload loop. A chunk size of zero would make the push loop spin
/// forever because its index never advances.
int _validateBatchSize(int value, String name) {
  if (value <= 0) {
    throw ArgumentError.value(value, name, 'Must be greater than zero.');
  }
  return value;
}

/// Validates a non-negative [Duration] setting (zero is allowed and means
/// "no delay": an immediate retry).
Duration _validateNonNegative(Duration value, String name) {
  if (value < Duration.zero) {
    throw ArgumentError.value(value, name, 'Must not be negative.');
  }
  return value;
}

/// Per-table synchronization overrides.
class TableSyncConfig {
  /// Creates per-table settings; omitted fields inherit from [SyncConfig].
  ///
  /// A [batchSize] override must be greater than zero: it is the page size for
  /// pull pagination and the chunk size for batched uploads, and a value of
  /// zero would stall the push loop. Negative or zero values are rejected with
  /// an [ArgumentError] by [SyncConfig] instead of being silently clamped.
  const TableSyncConfig({
    this.conflictResolution,
    this.direction = SyncDirection.bidirectional,
    this.columns,
    this.localPriorityFields,
    this.customConflictResolver,
    this.beforeUpload,
    this.afterDownload,
    this.batchSize,
    this.realtimeEnabled,
  });

  /// Conflict strategy for this table, overriding the global default.
  final ConflictResolution? conflictResolution;

  /// Sync direction for this table.
  final SyncDirection direction;

  /// Explicit remote column list; null selects all mapped columns.
  final List<String>? columns;

  /// Field names that always win during a `merge` conflict resolution.
  final Set<String>? localPriorityFields;

  /// Custom conflict resolver for this table.
  final ConflictResolution Function(Conflict conflict)? customConflictResolver;

  /// Transform applied to a local row before uploading it.
  final Map<String, dynamic> Function(Map<String, dynamic> row)? beforeUpload;

  /// Transform applied to a remote row after downloading it.
  final Map<String, dynamic> Function(Map<String, dynamic> row)? afterDownload;

  /// Page size override for remote pagination.
  final int? batchSize;

  /// Realtime override for this table.
  final bool? realtimeEnabled;
}

/// Configuration for the entire synchronization engine.
class SyncConfig {
  /// Creates a sync configuration with explicit control over every feature.
  ///
  /// Throws an [ArgumentError] when [batchSize] is not greater than zero, when
  /// [maxRetries] is negative, when [syncTimeout] or [autoSyncInterval] is not
  /// positive, when [retryBaseDelay], [retryMaxDelay] or [realtimeThrottle] is
  /// negative, when [retryMaxDelay] is smaller than [retryBaseDelay] (the cap
  /// would silently flatten every backoff step), or when any [tableConfigs]
  /// entry carries a non-positive `batchSize` override.
  SyncConfig({
    required this.tables,
    this.tableConfigs = const {},
    this.defaultConflictResolution = ConflictResolution.lastWriteWins,
    this.autoSyncInterval = const Duration(seconds: 30),
    this.maxRetries = 3,
    this.syncTimeout = const Duration(seconds: 60),
    this.autoSyncOnConnectivity = true,
    this.backgroundSyncEnabled = false,
    int batchSize = 100,
    this.batchPushEnabled = false,
    this.enableLocalEncryption = false,
    this.customConflictResolvers,
    this.beforeUploadTransforms,
    this.afterDownloadTransforms,
    this.realtimeEnabled = true,
    this.realtimeThrottle = const Duration(milliseconds: 500),
    this.realtimeChannelName = 'logixa_db_sync',
    this.retryBaseDelay = const Duration(seconds: 1),
    this.retryMaxDelay = const Duration(seconds: 60),
    this.logger,
  }) : batchSize = _validateBatchSize(batchSize, 'batchSize') {
    if (maxRetries < 0) {
      throw ArgumentError.value(maxRetries, 'maxRetries', 'Must be >= 0.');
    }
    if (syncTimeout <= Duration.zero) {
      throw ArgumentError.value(
        syncTimeout,
        'syncTimeout',
        'Must be greater than zero.',
      );
    }
    if (autoSyncInterval <= Duration.zero) {
      throw ArgumentError.value(
        autoSyncInterval,
        'autoSyncInterval',
        'Must be greater than zero.',
      );
    }
    _validateNonNegative(retryBaseDelay, 'retryBaseDelay');
    _validateNonNegative(retryMaxDelay, 'retryMaxDelay');
    _validateNonNegative(realtimeThrottle, 'realtimeThrottle');
    if (retryMaxDelay < retryBaseDelay) {
      throw ArgumentError.value(
        retryMaxDelay,
        'retryMaxDelay',
        'Must not be smaller than retryBaseDelay.',
      );
    }
    for (final entry in tableConfigs.entries) {
      final override = entry.value.batchSize;
      if (override != null && override <= 0) {
        throw ArgumentError.value(
          override,
          'tableConfigs[${entry.key}].batchSize',
          'Must be greater than zero.',
        );
      }
    }
  }

  /// Creates a configuration for a single table.
  factory SyncConfig.forTable(
    String tableName, {
    ConflictResolution resolution = ConflictResolution.lastWriteWins,
    ConflictResolution defaultConflictResolution =
        ConflictResolution.lastWriteWins,
    Duration autoSyncInterval = const Duration(seconds: 30),
    int maxRetries = 3,
    Duration syncTimeout = const Duration(seconds: 60),
    bool autoSyncOnConnectivity = true,
    bool backgroundSyncEnabled = false,
    int batchSize = 100,
    bool batchPushEnabled = false,
    bool enableLocalEncryption = false,
    bool realtimeEnabled = true,
    Duration realtimeThrottle = const Duration(milliseconds: 500),
    Duration retryBaseDelay = const Duration(seconds: 1),
    Duration retryMaxDelay = const Duration(seconds: 60),
    Map<String, ConflictResolution Function(Conflict)>? customConflictResolvers,
    Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
    beforeUploadTransforms,
    Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
    afterDownloadTransforms,
    SyncLogCallback? logger,
  }) {
    return SyncConfig(
      tables: {tableName},
      defaultConflictResolution: resolution == ConflictResolution.lastWriteWins
          ? defaultConflictResolution
          : resolution,
      autoSyncInterval: autoSyncInterval,
      maxRetries: maxRetries,
      syncTimeout: syncTimeout,
      autoSyncOnConnectivity: autoSyncOnConnectivity,
      backgroundSyncEnabled: backgroundSyncEnabled,
      batchSize: batchSize,
      batchPushEnabled: batchPushEnabled,
      enableLocalEncryption: enableLocalEncryption,
      customConflictResolvers: customConflictResolvers,
      beforeUploadTransforms: beforeUploadTransforms,
      afterDownloadTransforms: afterDownloadTransforms,
      realtimeEnabled: realtimeEnabled,
      realtimeThrottle: realtimeThrottle,
      retryBaseDelay: retryBaseDelay,
      retryMaxDelay: retryMaxDelay,
      logger: logger,
    );
  }

  /// Creates a configuration for multiple tables.
  factory SyncConfig.forTables(
    Iterable<String> tableNames, {
    ConflictResolution resolution = ConflictResolution.lastWriteWins,
    ConflictResolution defaultConflictResolution =
        ConflictResolution.lastWriteWins,
    Duration autoSyncInterval = const Duration(seconds: 30),
    int maxRetries = 3,
    Duration syncTimeout = const Duration(seconds: 60),
    bool autoSyncOnConnectivity = true,
    bool backgroundSyncEnabled = false,
    int batchSize = 100,
    bool batchPushEnabled = false,
    bool enableLocalEncryption = false,
    bool realtimeEnabled = true,
    Duration realtimeThrottle = const Duration(milliseconds: 500),
    Duration retryBaseDelay = const Duration(seconds: 1),
    Duration retryMaxDelay = const Duration(seconds: 60),
    Map<String, TableSyncConfig> tableConfigs = const {},
    Map<String, ConflictResolution Function(Conflict)>? customConflictResolvers,
    Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
    beforeUploadTransforms,
    Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
    afterDownloadTransforms,
    SyncLogCallback? logger,
  }) {
    return SyncConfig(
      tables: Set<String>.from(tableNames),
      tableConfigs: tableConfigs,
      defaultConflictResolution: resolution == ConflictResolution.lastWriteWins
          ? defaultConflictResolution
          : resolution,
      autoSyncInterval: autoSyncInterval,
      maxRetries: maxRetries,
      syncTimeout: syncTimeout,
      autoSyncOnConnectivity: autoSyncOnConnectivity,
      backgroundSyncEnabled: backgroundSyncEnabled,
      batchSize: batchSize,
      batchPushEnabled: batchPushEnabled,
      enableLocalEncryption: enableLocalEncryption,
      customConflictResolvers: customConflictResolvers,
      beforeUploadTransforms: beforeUploadTransforms,
      afterDownloadTransforms: afterDownloadTransforms,
      realtimeEnabled: realtimeEnabled,
      realtimeThrottle: realtimeThrottle,
      retryBaseDelay: retryBaseDelay,
      retryMaxDelay: retryMaxDelay,
      logger: logger,
    );
  }

  /// Tables participating in synchronization.
  final Set<String> tables;

  /// Per-table overrides keyed by table name.
  final Map<String, TableSyncConfig> tableConfigs;

  /// Global default conflict resolution strategy.
  final ConflictResolution defaultConflictResolution;

  /// Interval between periodic automatic sync passes.
  final Duration autoSyncInterval;

  /// Maximum number of retry attempts for a failed queued operation.
  final int maxRetries;

  /// Timeout applied to every remote request.
  final Duration syncTimeout;

  /// Whether to start periodic sync when connectivity is available.
  final bool autoSyncOnConnectivity;

  /// Whether `SyncController.runBackgroundSync` may be invoked by the host app's
  /// background worker. OS-level background scheduling is owned by the app.
  final bool backgroundSyncEnabled;

  /// Default pagination page size for remote reads and batched writes.
  final int batchSize;

  /// Whether uploads batch non-deleted rows via `BatchRemoteDatabase`.
  final bool batchPushEnabled;

  /// Whether sync metadata persisted through `StorageAdapter` is encrypted.
  final bool enableLocalEncryption;

  /// Legacy global map of per-table custom conflict resolvers.
  final Map<String, ConflictResolution Function(Conflict)>?
  customConflictResolvers;

  /// Legacy global map of before-upload row transforms.
  final Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
  beforeUploadTransforms;

  /// Legacy global map of after-download row transforms.
  final Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
  afterDownloadTransforms;

  /// Whether to subscribe to remote realtime changes.
  final bool realtimeEnabled;

  /// Coalescing window for bursts of realtime changes.
  final Duration realtimeThrottle;

  /// Channel identifier used by Supabase Realtime.
  final String realtimeChannelName;

  /// Initial delay for exponential retry backoff.
  final Duration retryBaseDelay;

  /// Maximum delay cap for exponential retry backoff.
  final Duration retryMaxDelay;

  /// Optional diagnostic event sink.
  final SyncLogCallback? logger;

  /// Returns the effective table settings for [tableName].
  TableSyncConfig configFor(String tableName) =>
      tableConfigs[tableName] ?? const TableSyncConfig();

  /// Returns the effective conflict resolution strategy for [tableName].
  ConflictResolution resolutionFor(String tableName) =>
      configFor(tableName).conflictResolution ?? defaultConflictResolution;

  /// Returns the effective page size for [tableName].
  int batchSizeFor(String tableName) =>
      configFor(tableName).batchSize ?? batchSize;

  /// Returns a copy of this configuration with the given fields replaced.
  SyncConfig copyWith({
    Set<String>? tables,
    Map<String, TableSyncConfig>? tableConfigs,
    ConflictResolution? defaultConflictResolution,
    Duration? autoSyncInterval,
    int? maxRetries,
    Duration? syncTimeout,
    bool? autoSyncOnConnectivity,
    bool? backgroundSyncEnabled,
    int? batchSize,
    bool? batchPushEnabled,
    bool? enableLocalEncryption,
    Map<String, ConflictResolution Function(Conflict)>? customConflictResolvers,
    Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
    beforeUploadTransforms,
    Map<String, Map<String, dynamic> Function(Map<String, dynamic>)>?
    afterDownloadTransforms,
    bool? realtimeEnabled,
    Duration? realtimeThrottle,
    String? realtimeChannelName,
    Duration? retryBaseDelay,
    Duration? retryMaxDelay,
    SyncLogCallback? logger,
  }) {
    return SyncConfig(
      tables: tables ?? this.tables,
      tableConfigs: tableConfigs ?? this.tableConfigs,
      defaultConflictResolution:
          defaultConflictResolution ?? this.defaultConflictResolution,
      autoSyncInterval: autoSyncInterval ?? this.autoSyncInterval,
      maxRetries: maxRetries ?? this.maxRetries,
      syncTimeout: syncTimeout ?? this.syncTimeout,
      autoSyncOnConnectivity:
          autoSyncOnConnectivity ?? this.autoSyncOnConnectivity,
      backgroundSyncEnabled:
          backgroundSyncEnabled ?? this.backgroundSyncEnabled,
      batchSize: batchSize ?? this.batchSize,
      batchPushEnabled: batchPushEnabled ?? this.batchPushEnabled,
      enableLocalEncryption:
          enableLocalEncryption ?? this.enableLocalEncryption,
      customConflictResolvers:
          customConflictResolvers ?? this.customConflictResolvers,
      beforeUploadTransforms:
          beforeUploadTransforms ?? this.beforeUploadTransforms,
      afterDownloadTransforms:
          afterDownloadTransforms ?? this.afterDownloadTransforms,
      realtimeEnabled: realtimeEnabled ?? this.realtimeEnabled,
      realtimeThrottle: realtimeThrottle ?? this.realtimeThrottle,
      realtimeChannelName: realtimeChannelName ?? this.realtimeChannelName,
      retryBaseDelay: retryBaseDelay ?? this.retryBaseDelay,
      retryMaxDelay: retryMaxDelay ?? this.retryMaxDelay,
      logger: logger ?? this.logger,
    );
  }

  @override
  String toString() =>
      'SyncConfig(tables: $tables, batchSize: $batchSize, '
      'autoSync: $autoSyncOnConnectivity, realtime: $realtimeEnabled)';
}
