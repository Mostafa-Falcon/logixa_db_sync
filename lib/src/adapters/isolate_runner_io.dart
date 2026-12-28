import 'dart:isolate';

/// Runs [fn] with [arg] on a background isolate on native Dart platforms.
Future<R> runOffThread<P, R>(R Function(P) fn, P arg) =>
    Isolate.run(() => fn(arg));
