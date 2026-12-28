import 'dart:async';

import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:material_ui/material_ui.dart';
import 'package:supabase_flutter/supabase_flutter.dart';

/// Optional Supabase project URL passed via `--dart-define=SUPABASE_URL=...`.
const String kSupabaseUrl = String.fromEnvironment('SUPABASE_URL');

/// Optional Supabase anon key passed via `--dart-define=SUPABASE_ANON_KEY=...`.
const String kSupabaseAnonKey = String.fromEnvironment('SUPABASE_ANON_KEY');

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  if (kSupabaseUrl.isNotEmpty && kSupabaseAnonKey.isNotEmpty) {
    await Supabase.initialize(
      url: kSupabaseUrl,
      publishableKey: kSupabaseAnonKey,
    );
  }
  runApp(const SyncExampleApp());
}

/// Example Flutter application showcasing `logixa_db_sync`.
class SyncExampleApp extends StatelessWidget {
  /// Creates the example app widget.
  const SyncExampleApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'Logixa DB Sync Example',
      theme: ThemeData(
        colorScheme: ColorScheme.fromSeed(seedColor: Colors.teal),
      ),
      home: const SyncHomePage(),
    );
  }
}

/// Main screen demonstrating offline sync, queue controls, and event logs.
class SyncHomePage extends StatefulWidget {
  /// Creates the home page widget.
  const SyncHomePage({super.key});

  @override
  State<SyncHomePage> createState() => _SyncHomePageState();
}

class _SyncHomePageState extends State<SyncHomePage> {
  SyncController? _controller;
  LocalDatabase? _localDb;
  StreamSubscription<SyncEvent>? _eventSubscription;
  final List<String> _log = [];
  SyncStatus _status = SyncStatus.idle;
  bool _initialized = false;
  String? _error;
  SyncStatistics? _statistics;

  @override
  void initState() {
    super.initState();
    unawaited(_setupSync());
  }

  Future<void> _setupSync() async {
    try {
      final config = SyncConfig.forTables(const ['tasks']);

      final localDb = SQLiteLocalDatabase(databaseName: 'logixa_sync_example');
      await localDb.open();
      await localDb.createTable('tasks', const ['title TEXT', 'done INTEGER']);

      RemoteDatabase remoteDb;
      if (kSupabaseUrl.isNotEmpty && kSupabaseAnonKey.isNotEmpty) {
        remoteDb = SupabaseRemote(Supabase.instance.client);
      } else {
        remoteDb = _DemoRemoteDatabase();
      }

      final controller = SyncController(
        config: config,
        localDb: localDb,
        remoteDb: remoteDb,
        networkMonitor: NetworkMonitor(),
      );
      _eventSubscription = controller.eventStream.listen((event) {
        if (!mounted) return;
        setState(() {
          _log.insert(
            0,
            '${event.type.name}: ${event.message ?? event.tableName ?? ''}',
          );
          if (_log.length > 30) _log.removeLast();
        });
      });

      await controller.initialize();
      if (!mounted) return;
      setState(() {
        _controller = controller;
        _localDb = localDb;
        _status = controller.status;
        _initialized = true;
      });
      await _refreshStatistics();
    } on Object catch (error) {
      if (!mounted) return;
      setState(() => _error = error.toString());
    }
  }

  Future<void> _refreshStatistics() async {
    final controller = _controller;
    if (controller == null) return;
    final stats = await controller.statistics();
    if (!mounted) return;
    setState(() => _statistics = stats);
  }

  Future<void> _run(
    Future<void> Function(SyncController controller) action,
  ) async {
    final controller = _controller;
    if (controller == null) return;
    await action(controller);
    await _refreshStatistics();
    if (!mounted) return;
    setState(() => _status = controller.status);
  }

  Future<void> _addTask() async {
    final localDb = _localDb;
    if (localDb == null) return;
    final id = DateTime.now().microsecondsSinceEpoch.toRadixString(36);
    await localDb.insert('tasks', {'id': id, 'title': 'Task $id', 'done': 0});
    await _run((controller) => controller.pushTable('tasks'));
  }

  Future<void> _resolveConflict(
    Conflict conflict,
    ConflictResolution resolution,
  ) => _run((controller) => controller.resolveConflict(conflict, resolution));

  @override
  void dispose() {
    unawaited(_eventSubscription?.cancel());
    _controller?.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final controller = _controller;
    final stats = _statistics;
    return Scaffold(
      appBar: AppBar(title: const Text('Logixa DB Sync')),
      body: Padding(
        padding: const EdgeInsets.all(16),
        child: _error != null
            ? Text('Initialization error: $_error')
            : !_initialized || controller == null
            ? const Center(child: CircularProgressIndicator())
            : ListView(
                children: [
                  Card(
                    child: ListTile(
                      leading: Icon(_iconFor(_status)),
                      title: Text('Status: ${_status.name}'),
                      subtitle: Text(
                        'Online: ${controller.isOnline} | '
                        'Realtime: ${controller.isRealtimeActive} | '
                        'Queue: ${stats?.queueLength ?? 0}',
                      ),
                      trailing: TextButton(
                        onPressed: () async {
                          await _run((c) => c.sync());
                          if (!mounted) return;
                          setState(() => _status = controller.status);
                        },
                        child: const Text('Sync Now'),
                      ),
                    ),
                  ),
                  Wrap(
                    spacing: 8,
                    children: [
                      ElevatedButton.icon(
                        onPressed: _addTask,
                        icon: const Icon(Icons.add),
                        label: const Text('Add local task'),
                      ),
                      OutlinedButton.icon(
                        onPressed: () => _run((c) => c.pullTable('tasks')),
                        icon: const Icon(Icons.cloud_download),
                        label: const Text('Pull'),
                      ),
                      OutlinedButton.icon(
                        onPressed: () => _run((c) => c.pushTable('tasks')),
                        icon: const Icon(Icons.cloud_upload),
                        label: const Text('Push'),
                      ),
                      OutlinedButton.icon(
                        onPressed: () => _run((c) => c.processQueue()),
                        icon: const Icon(Icons.replay),
                        label: const Text('Process queue'),
                      ),
                    ],
                  ),
                  const SizedBox(height: 12),
                  if (controller.pendingConflicts.isNotEmpty)
                    Card(
                      child: Column(
                        children: [
                          const ListTile(title: Text('Pending conflicts')),
                          for (final conflict in controller.pendingConflicts)
                            ListTile(
                              title: Text(
                                '${conflict.tableName}:${conflict.localId}',
                              ),
                              subtitle: Text(conflict.type.name),
                              trailing: PopupMenuButton<ConflictResolution>(
                                onSelected: (resolution) =>
                                    _resolveConflict(conflict, resolution),
                                itemBuilder: (context) => ConflictResolution
                                    .values
                                    .map(
                                      (r) => PopupMenuItem(
                                        value: r,
                                        child: Text(r.name),
                                      ),
                                    )
                                    .toList(),
                              ),
                            ),
                        ],
                      ),
                    ),
                  const SizedBox(height: 12),
                  const Text(
                    'Event log',
                    style: TextStyle(fontWeight: FontWeight.bold),
                  ),
                  for (final entry in _log.take(15))
                    Text(entry, style: const TextStyle(fontSize: 12)),
                ],
              ),
      ),
    );
  }

  IconData _iconFor(SyncStatus status) {
    switch (status) {
      case SyncStatus.success:
        return Icons.check_circle;
      case SyncStatus.error:
        return Icons.error;
      case SyncStatus.syncing:
        return Icons.sync;
      case SyncStatus.conflict:
        return Icons.warning;
      case SyncStatus.offline:
        return Icons.wifi_off;
      case SyncStatus.idle:
        return Icons.schedule;
    }
  }
}

/// Offline demo remote used when Supabase credentials are not supplied.
class _DemoRemoteDatabase implements RemoteDatabase {
  final Map<String, Map<String, Map<String, dynamic>>> _tables = {};
  final StreamController<RemoteChange> _changes =
      StreamController<RemoteChange>.broadcast();

  @override
  bool get isConnected => true;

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
    final rows = _tables[tableName]?.values.where((r) {
      final updated = (r['updated_at'] as num?)?.toInt() ?? 0;
      return updated > since.millisecondsSinceEpoch;
    }).toList();
    if (rows == null) return [];
    return rows
        .skip(offset)
        .take(limit)
        .map(Map<String, dynamic>.from)
        .toList();
  }

  @override
  Future<String> insert(
    String tableName,
    Map<String, dynamic> data, {
    String? idempotencyKey,
  }) async {
    final id = (data['id'] ?? idempotencyKey).toString();
    final now = DateTime.now().millisecondsSinceEpoch;
    _tables.putIfAbsent(tableName, () => {})[id] = {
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
    final table = _tables[tableName];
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
    return _tables[tableName]?.remove(remoteId) == null ? 0 : 1;
  }

  @override
  Future<Map<String, dynamic>?> getById(
    String tableName,
    String remoteId, {
    List<String>? columns,
  }) async {
    final row = _tables[tableName]?[remoteId];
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
    final row = await getById(tableName, remoteId ?? localId);
    if (row == null) return null;
    final remoteUpdatedAt = DateTime.fromMillisecondsSinceEpoch(
      (row['updated_at'] as num).toInt(),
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
      remoteData: row,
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
  }) => _changes.stream;

  @override
  Future<void> unsubscribe(String channelName) async {}

  @override
  Future<void> dispose() async {
    await _changes.close();
  }
}
