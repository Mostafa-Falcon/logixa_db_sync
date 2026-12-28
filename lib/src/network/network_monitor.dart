import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';

/// Connectivity state observed by [NetworkMonitor].
enum NetworkStatus {
  /// Active network interface with verified reachability.
  connected,

  /// No usable network interface or failed reachability probe.
  disconnected,

  /// Connectivity has not been evaluated yet.
  unknown,
}

/// Monitors device connectivity and broadcasts status transitions.
///
/// Pass [reachabilityProbe] to distinguish a connected network interface from
/// actual internet access (for example a captive portal or LAN without WAN).
///
/// The monitor never lets a platform channel failure escape to the caller:
/// if the `connectivity_plus` plugin throws (some Windows machines fail to
/// subscribe to `INetworkListManagerEvents` with `E_INVALIDARG`), the error is
/// swallowed, a warning is recorded in [lastError], and connectivity is then
/// derived solely from [reachabilityProbe] with periodic re-probing so the
/// app keeps syncing without noisy framework exceptions.
class NetworkMonitor {
  /// Creates a connectivity monitor with an optional internet reachability probe.
  NetworkMonitor({
    this.reachabilityProbe,
    this.reachabilityTimeout = const Duration(seconds: 3),
    this.checkConnectivity,
    this.connectivityStream,
    this.probeInterval = const Duration(seconds: 20),
    this.onError,
  });

  /// Optional probe returning true when the remote endpoint is reachable.
  final Future<bool> Function()? reachabilityProbe;

  /// Timeout applied to [reachabilityProbe].
  final Duration reachabilityTimeout;

  /// Optional override for the initial connectivity check (useful in tests).
  final Future<List<ConnectivityResult>> Function()? checkConnectivity;

  /// Optional override for the connectivity change stream (useful in tests).
  final Stream<List<ConnectivityResult>>? connectivityStream;

  /// Interval of the probe-only fallback used when the native connectivity
  /// stream is unavailable (non-positive disables periodic re-probing).
  final Duration probeInterval;

  /// Optional callback notified once when the native connectivity source
  /// fails; receives the platform error for logging/diagnostics.
  final void Function(Object error)? onError;

  final Connectivity _connectivity = Connectivity();
  final StreamController<NetworkStatus> _statusController =
      StreamController<NetworkStatus>.broadcast();
  StreamSubscription<List<ConnectivityResult>>? _subscription;
  Timer? _probeTimer;

  NetworkStatus _currentStatus = NetworkStatus.unknown;
  bool _started = false;
  bool _probeOnly = false;
  bool _probing = false;
  Object? _lastError;

  /// Broadcast stream of connectivity changes.
  Stream<NetworkStatus> get statusStream => _statusController.stream;

  /// Most recently observed connectivity status.
  NetworkStatus get currentStatus => _currentStatus;

  /// First error reported by the native connectivity plugin, if any.
  ///
  /// When non-null the monitor runs in probe-only mode and keeps evaluating
  /// [reachabilityProbe] on [probeInterval].
  Object? get lastError => _lastError;

  /// Whether connectivity is currently derived only from [reachabilityProbe]
  /// because the native connectivity stream failed to start.
  bool get isProbeOnly => _probeOnly;

  /// Starts monitoring; calling this repeatedly is a no-op.
  Future<void> start() async {
    if (_started) return;
    _started = true;
    _lastError = null;
    _probeOnly = false;

    var initial = const <ConnectivityResult>[];
    try {
      initial =
          await (checkConnectivity?.call() ??
              _connectivity.checkConnectivity());
    } on Object catch (error) {
      // فشل القناة الأصلية (مثل connectivity_plus على ويندوز) لا يجب أن يوقف
      // التهيئة: نسجل الخطأ ونكمل في وضع الاعتماد على probe فقط.
      _recordConnectivityError(error);
    }
    await _updateStatus(initial);

    try {
      _subscription =
          (connectivityStream ?? _connectivity.onConnectivityChanged).listen(
            _updateStatus,
            onError: (Object error, StackTrace stackTrace) {
              // أخطاء بث التوصيل تُلتقط هنا بدل أن تُعرض كأخطاء غير معالجة
              // في مكتبة الخدمات (services library) الخاصة بـ Flutter.
              _recordConnectivityError(error);
            },
            cancelOnError: false,
          );
    } on Object catch (error) {
      _recordConnectivityError(error);
    }
  }

  /// Stops monitoring without closing the broadcast stream so it can restart.
  Future<void> stop() async {
    _probeTimer?.cancel();
    _probeTimer = null;
    await _subscription?.cancel();
    _subscription = null;
    _started = false;
    _probeOnly = false;
    _probing = false;
    _setStatus(NetworkStatus.unknown);
  }

  /// Stops monitoring and closes the underlying stream controller.
  Future<void> dispose() async {
    await stop();
    if (!_statusController.isClosed) {
      await _statusController.close();
    }
  }

  /// Switches to probe-only mode and starts periodic re-probing (idempotent).
  void _recordConnectivityError(Object error) {
    final firstError = _lastError == null;
    _lastError ??= error;
    if (firstError) {
      try {
        onError?.call(error);
      } on Object {
        // لا نسمح لخطأ في معالج الإبلاغ أن يعطل المراقبة.
      }
    }
    if (!_probeOnly) {
      _probeOnly = true;
      _ensureProbeTimer();
    }
  }

  void _ensureProbeTimer() {
    final probe = reachabilityProbe;
    if (_probeTimer != null ||
        probe == null ||
        probeInterval <= Duration.zero ||
        !_started) {
      return;
    }
    _probeTimer = Timer.periodic(probeInterval, (_) => unawaited(_probeNow()));
  }

  /// Evaluates [reachabilityProbe] alone and publishes the resulting status.
  Future<void> _probeNow() async {
    final probe = reachabilityProbe;
    if (probe == null || _probing || _statusController.isClosed) return;
    _probing = true;
    try {
      final reachable = await _runProbe(probe);
      _setStatus(
        reachable ? NetworkStatus.connected : NetworkStatus.disconnected,
      );
    } finally {
      _probing = false;
    }
  }

  Future<void> _updateStatus(List<ConnectivityResult> results) async {
    final hasInterface =
        results.isNotEmpty &&
        results.any((result) => result != ConnectivityResult.none);
    final probe = reachabilityProbe;
    final bool reachable;
    if (probe == null) {
      reachable = hasInterface;
    } else if (_probeOnly) {
      // في وضع probe-only لا نعتمد على نتيجة الواجهة الأصلية إطلاقًا.
      reachable = await _runProbe(probe);
    } else {
      reachable = hasInterface && await _runProbe(probe);
    }
    _setStatus(
      reachable ? NetworkStatus.connected : NetworkStatus.disconnected,
    );
  }

  Future<bool> _runProbe(Future<bool> Function() probe) async {
    try {
      return await probe().timeout(
        reachabilityTimeout,
        onTimeout: () => false,
      );
    } on Object {
      return false;
    }
  }

  void _setStatus(NetworkStatus next) {
    if (_currentStatus == next || _statusController.isClosed) return;
    _currentStatus = next;
    _statusController.add(next);
  }
}
