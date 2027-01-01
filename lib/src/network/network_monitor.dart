import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter/foundation.dart';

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
    this.failureThreshold = 2,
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

  /// Number of consecutive reachability failures required before the monitor
  /// reports `disconnected`.
  ///
  /// A single transient hiccup (a slow DNS answer, a momentary router reset)
  /// must not flip a healthy workstation into "offline", so the monitor needs
  /// [failureThreshold] consecutive failures before it declares disconnection.
  /// Set to `1` to disable the hysteresis.
  final int failureThreshold;

  final Connectivity _connectivity = Connectivity();
  final StreamController<NetworkStatus> _statusController =
      StreamController<NetworkStatus>.broadcast();
  StreamSubscription<List<ConnectivityResult>>? _subscription;
  Timer? _probeTimer;
  Timer? _fastProbeTimer;
  int _fastProbeStep = 0;

  /// Number of probes in the fast burst run right after probe-only mode is
  /// entered (or after a successful probe when the app resumes) before falling
  /// back to [probeInterval]. Keeps first-minute recovery at ≤ 15s instead of
  /// waiting a full [probeInterval] for the first re-check.
  static const int _fastProbeMaxAttempts = 4;

  /// Delays of the short burst of probes run right after probe-only mode is
  /// entered or right after a probe succeeded (e.g. app resumed). They restore
  /// connectivity quickly without hammering the endpoint forever.
  static const List<Duration> _fastProbeDelays = <Duration>[
    Duration(seconds: 2),
    Duration(seconds: 4),
    Duration(seconds: 8),
    Duration(seconds: 15),
  ];

  NetworkStatus _currentStatus = NetworkStatus.unknown;
  bool _started = false;
  bool _probeOnly = false;
  bool _probing = false;
  int _consecutiveFailures = 0;
  Object? _lastError;

  /// Whether the last reachability probe succeeded; `null` until a probe ran.
  ///
  /// Lets callers tell apart "offline because the network is really down" from
  /// "offline long ago whose status was never re-evaluated" (probe-only mode).
  bool? get lastProbeReachable => _lastProbeReachable;
  bool? _lastProbeReachable;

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

  /// Runs [reachabilityProbe] immediately and publishes the resulting status,
  /// bypassing [probeInterval] (used on startup, on app resume, or when the
  /// user asks to retry). No-op when no probe is configured or already probing.
  Future<void> probeNow() => _probeNow();

  /// Starts monitoring; calling this repeatedly is a no-op.
  Future<void> start() async {
    if (_started) return;
    _started = true;
    _lastError = null;
    _probeOnly = false;
    _consecutiveFailures = 0;
    _lastProbeReachable = null;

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

    final skipNativeStreamOnWindows =
        connectivityStream == null &&
        !kIsWeb &&
        defaultTargetPlatform == TargetPlatform.windows;

    if (skipNativeStreamOnWindows) {
      // `connectivity_plus`'s Windows EventChannel (`NetworkManager::StartListen`)
      // logs an unhandled PlatformException(-2147024809) inside the Flutter
      // services layer on many Windows setups; fall back cleanly to probe-only.
      _probeOnly = true;
      _ensureProbeTimer();
    } else {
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

    // بعد فشل مصدر التوصيل الأصلي لا يوجد حدث يوقظنا عند عودة الإنترنت،
    // فنبدأ بسلسلة استطلاع متسارعة (2/4/8/15/20 ث) بدل انتظار 20 ث ثابتة.
    if (_probeOnly) {
      _scheduleFastProbe();
    }
  }

  /// Stops monitoring without closing the broadcast stream so it can restart.
  Future<void> stop() async {
    _probeTimer?.cancel();
    _probeTimer = null;
    _fastProbeTimer?.cancel();
    _fastProbeTimer = null;
    _fastProbeStep = 0;
    await _subscription?.cancel();
    _subscription = null;
    _started = false;
    _probeOnly = false;
    _probing = false;
    _consecutiveFailures = 0;
    _lastProbeReachable = null;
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
      _lastProbeReachable = reachable;
      _publishReachability(reachable);
    } finally {
      _probing = false;
    }
  }

  /// Schedules a single follow-up probe after [delay] (cancels any pending one).
  void _scheduleFastProbeStep(Duration delay) {
    _fastProbeTimer?.cancel();
    _fastProbeTimer = Timer(delay, () {
      _fastProbeTimer = null;
      if (!_started || _probing || _statusController.isClosed) return;
      unawaited(
        _probeNow().then((_) {
          if (!_started) return;
          if (_lastProbeReachable ?? false) {
            // نجح الاستطلاع: أوقف التسارع (العودة للاستطلاع الدوري العادي).
            _fastProbeStep = 0;
            return;
          }
          _scheduleNextFastProbe();
        }),
      );
    });
  }

  /// Advances the fast-probe burst until [_fastProbeMaxAttempts] is reached,
  /// then falls back to [probeInterval] via the periodic timer.
  void _scheduleNextFastProbe() {
    if (_fastProbeStep >= _fastProbeDelays.length ||
        _fastProbeStep >= _fastProbeMaxAttempts) {
      _fastProbeStep = 0;
      return;
    }
    final delay = _fastProbeDelays[_fastProbeStep];
    _fastProbeStep++;
    _scheduleFastProbeStep(probeInterval < delay ? probeInterval : delay);
  }

  /// Starts a fresh burst of fast probes (used at monitor start in probe-only
  /// mode and when the app resumes from the background).
  void _scheduleFastProbe() {
    if (!_started || reachabilityProbe == null) return;
    if (probeInterval <= Duration.zero) return;
    _fastProbeStep = 0;
    _scheduleNextFastProbe();
  }

  /// Requests an immediate probe and re-arms the fast burst if still offline.
  ///
  /// Call from lifecycle events (app resume) or from a user "retry" action to
  /// get a fresh status right away instead of waiting for [probeInterval].
  Future<void> retryNow() async {
    if (!_started) return;
    await _probeNow();
    if (!(_lastProbeReachable ?? true) && _probeOnly) {
      _scheduleFastProbe();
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
    _publishReachability(reachable);
  }

  /// ينشر حالة الاتصال مع «تخلفية» (hysteresis): لا نُعلن انقطاع الشبكة إلا
  /// بعد [failureThreshold] فشل متتالٍ، حتى لا تتحول لحظة بطء مؤقتة إلى
  /// شارة «أوفلاين» خاطئة.
  void _publishReachability(bool reachable) {
    if (reachable) {
      _consecutiveFailures = 0;
      _setStatus(NetworkStatus.connected);
      return;
    }
    _consecutiveFailures++;
    if (_consecutiveFailures >= failureThreshold) {
      _setStatus(NetworkStatus.disconnected);
    }
    // قبل بلوغ العتبة نحتفظ بالحالة السابقة (متصل/غير معروف) بدل إعلان
    // انقطاع مبكر خاطئ.
  }

  Future<bool> _runProbe(Future<bool> Function() probe) async {
    try {
      return await probe().timeout(reachabilityTimeout, onTimeout: () => false);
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
