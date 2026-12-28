/// Type of a remote change delivered through realtime subscriptions.
enum RemoteChangeType {
  /// A row was inserted on the remote database.
  insert,

  /// A row was updated on the remote database.
  update,

  /// A row was deleted on the remote database.
  delete,
}

/// A single row-level change received from the remote database in realtime.
class RemoteChange {
  /// Creates a realtime change record.
  const RemoteChange({
    required this.tableName,
    required this.type,
    required this.recordId,
    required this.timestamp,
    this.data,
  });

  /// Name of the table that changed.
  final String tableName;

  /// Kind of change that occurred.
  final RemoteChangeType type;

  /// Primary key of the affected remote row.
  final String recordId;

  /// Row payload for inserts and updates, or the old row for deletes.
  final Map<String, dynamic>? data;

  /// Time at which the change was observed.
  final DateTime timestamp;

  @override
  String toString() =>
      'RemoteChange(table: $tableName, type: $type, id: $recordId)';
}
