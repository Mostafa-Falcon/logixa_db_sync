import 'package:logixa_db_sync/src/remote/remote_database.dart';
import 'package:meta/meta.dart';

/// Persisted position of an incremental pull.
///
/// A pull is a keyset scan ordered by `(changeTime, recordId)`, where
/// `changeTime` is [remoteRowChangeTime] (`max(updated_at, deleted_at)`). The
/// cursor stores both halves of the last row that was consumed, so a pull can
/// resume exactly after it — across pages and across app restarts — instead
/// of restarting from a bare timestamp.
///
/// [recordId] is optional for backward compatibility with cursors written by
/// older versions, which only stored a timestamp. When it is `null` the
/// engine re-reads every row whose change time equals [changeTime]; that is
/// safe (re-applying an unchanged row is a no-op) and never skips a row.
@immutable
class SyncCursor {
  /// Creates a pull cursor positioned at `(changeTime, recordId)`.
  const SyncCursor({required this.changeTime, this.recordId});

  /// Change time (`max(updated_at, deleted_at)`) of the last consumed row.
  final DateTime changeTime;

  /// Primary key of the last consumed row, or `null` for a timestamp-only
  /// cursor produced by an older release.
  final String? recordId;

  /// Whether this cursor carries the id tie-break half of the keyset.
  bool get hasRecordId => recordId != null && recordId!.isNotEmpty;

  /// Whether [other] describes a strictly earlier position than this cursor.
  ///
  /// Ordering is the same as the remote page order: change time first, then
  /// the id tie-break. A cursor without an id sorts before one with an id at
  /// the same timestamp, because the timestamp-only cursor has not consumed
  /// any row at that instant yet.
  bool isAfter(SyncCursor other) {
    // Compare in UTC: the remote change time is UTC while a legacy cursor
    // parsed from an epoch value is local, and `DateTime.compareTo` also
    // compares the UTC flag.
    final byTime = changeTime.toUtc().compareTo(other.changeTime.toUtc());
    if (byTime != 0) return byTime > 0;
    if (recordId == other.recordId) return false;
    if (recordId == null) return false;
    if (other.recordId == null) return true;
    return recordId!.compareTo(other.recordId!) > 0;
  }

  /// Returns a copy with [recordId] replaced; [changeTime] is kept unless
  /// supplied.
  SyncCursor copyWith({DateTime? changeTime, String? recordId}) => SyncCursor(
    changeTime: changeTime ?? this.changeTime,
    recordId: recordId ?? this.recordId,
  );

  @override
  bool operator ==(Object other) =>
      other is SyncCursor &&
      other.changeTime.microsecondsSinceEpoch ==
          changeTime.microsecondsSinceEpoch &&
      other.recordId == recordId;

  @override
  int get hashCode => Object.hash(changeTime.microsecondsSinceEpoch, recordId);

  @override
  String toString() =>
      'SyncCursor(${changeTime.toUtc().toIso8601String()}, $recordId)';
}
