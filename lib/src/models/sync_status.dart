/// Current lifecycle state of a synchronization session.
enum SyncStatus {
  /// No synchronization is currently running.
  idle,

  /// A synchronization pass is in progress.
  syncing,

  /// The last synchronization pass completed without errors.
  success,

  /// The last synchronization pass failed.
  error,

  /// One or more conflicts require attention.
  conflict,

  /// Synchronization is paused because the device is offline.
  offline,
}
