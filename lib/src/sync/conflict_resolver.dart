import 'package:logixa_db_sync/src/models/conflict.dart';

/// Strategy selector for replication conflicts.
// Abstract interface retained for DI and testability.
// ignore: one_member_abstracts
abstract interface class ConflictResolver {
  /// Returns the strategy to apply to [conflict].
  ConflictResolution resolve(Conflict conflict);
}

/// Resolves every conflict using the configured [defaultStrategy].
class DefaultConflictResolver implements ConflictResolver {
  /// Creates a resolver with an explicit default strategy.
  DefaultConflictResolver({
    this.defaultStrategy = ConflictResolution.lastWriteWins,
  });

  /// Strategy applied to all conflicts.
  final ConflictResolution defaultStrategy;

  @override
  ConflictResolution resolve(Conflict conflict) => defaultStrategy;
}

/// Delegates conflict resolution to a caller-supplied function.
class CustomConflictResolver implements ConflictResolver {
  /// Creates a resolver using [resolveFn].
  CustomConflictResolver(this.resolveFn);

  /// Function consulted for every conflict.
  final ConflictResolution Function(Conflict conflict) resolveFn;

  @override
  ConflictResolution resolve(Conflict conflict) => resolveFn(conflict);
}

/// Field-level merge helper for [ConflictResolution.merge].
abstract final class ConflictMerger {
  static const Set<String> _metadataKeys = {
    'id',
    'updated_at',
    'created_at',
    'deleted_at',
  };

  /// Merges [local] into [remote], preferring non-null local values and always
  /// preferring [localPriorityFields] from the local copy.
  static Map<String, dynamic> merge({
    required Map<String, dynamic> local,
    required Map<String, dynamic> remote,
    Set<String>? localPriorityFields,
  }) {
    final result = Map<String, dynamic>.from(remote);
    final priority = localPriorityFields ?? const <String>{};
    for (final entry in local.entries) {
      if (entry.key.startsWith('_') || _metadataKeys.contains(entry.key)) {
        continue;
      }
      if (priority.contains(entry.key) ||
          !result.containsKey(entry.key) ||
          result[entry.key] == null) {
        result[entry.key] = entry.value;
      }
    }
    return result;
  }
}
