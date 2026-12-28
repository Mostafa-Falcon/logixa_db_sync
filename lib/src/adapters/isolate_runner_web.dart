/// Web fallback that executes [fn] synchronously on the current event turn.
Future<R> runOffThread<P, R>(R Function(P) fn, P arg) async => fn(arg);
