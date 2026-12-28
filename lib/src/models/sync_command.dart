import 'dart:convert';

/// A durable queued RPC or custom offline business command.
///
/// Used for atomic multi-table server transactions (for example RPC calls)
/// that must execute in FIFO order when connectivity is available.
class SyncCommand {
  /// Creates a queued command.
  const SyncCommand({
    required this.id,
    required this.commandName,
    required this.createdAt,
    this.params = const <String, dynamic>{},
    this.idempotencyKey,
    this.retryCount = 0,
    this.lastError,
    this.notBefore,
  });

  /// Restores a command from a serialized JSON map.
  factory SyncCommand.fromJson(Map<String, dynamic> json) {
    final rawParams = json['params'];
    return SyncCommand(
      id: json['id'].toString(),
      commandName: json['commandName'].toString(),
      params: rawParams is Map
          ? Map<String, dynamic>.from(rawParams)
          : const <String, dynamic>{},
      idempotencyKey: json['idempotencyKey']?.toString(),
      retryCount: (json['retryCount'] as num?)?.toInt() ?? 0,
      lastError: json['lastError']?.toString(),
      notBefore: json['notBefore'] == null
          ? null
          : DateTime.fromMicrosecondsSinceEpoch(
              (json['notBefore'] as num).toInt(),
            ),
      createdAt: DateTime.fromMicrosecondsSinceEpoch(
        (json['createdAt'] as num).toInt(),
      ),
    );
  }

  /// Unique identifier of this queued command.
  final String id;

  /// Remote RPC name or registered local handler key.
  final String commandName;

  /// JSON-serializable command parameters.
  final Map<String, dynamic> params;

  /// Optional idempotency token forwarded to the executor.
  final String? idempotencyKey;

  /// Number of failed attempts so far.
  final int retryCount;

  /// Error message from the last failed attempt.
  final String? lastError;

  /// Earliest time at which this command may be retried.
  final DateTime? notBefore;

  /// Creation timestamp preserving FIFO execution order.
  final DateTime createdAt;

  /// Whether this command is eligible to execute at [now].
  bool canExecuteAt(DateTime now) =>
      notBefore == null || !now.isBefore(notBefore!);

  /// Serializes this command to a JSON map.
  Map<String, dynamic> toJson() => {
    'id': id,
    'commandName': commandName,
    'params': params,
    if (idempotencyKey != null) 'idempotencyKey': idempotencyKey,
    'retryCount': retryCount,
    if (lastError != null) 'lastError': lastError,
    if (notBefore != null) 'notBefore': notBefore!.microsecondsSinceEpoch,
    'createdAt': createdAt.microsecondsSinceEpoch,
  };

  /// Encodes this command as a JSON string.
  String encode() => jsonEncode(toJson());

  /// Returns a copy with updated parameters.
  SyncCommand copyWithParams(Map<String, dynamic> params) {
    return SyncCommand(
      id: id,
      commandName: commandName,
      params: params,
      idempotencyKey: idempotencyKey,
      retryCount: retryCount,
      lastError: lastError,
      notBefore: notBefore,
      createdAt: createdAt,
    );
  }

  /// Returns a copy with updated retry metadata.
  SyncCommand copyWith({
    int? retryCount,
    String? lastError,
    DateTime? notBefore,
    bool clearNotBefore = false,
  }) {
    return SyncCommand(
      id: id,
      commandName: commandName,
      params: params,
      idempotencyKey: idempotencyKey,
      retryCount: retryCount ?? this.retryCount,
      lastError: lastError ?? this.lastError,
      notBefore: clearNotBefore ? null : (notBefore ?? this.notBefore),
      createdAt: createdAt,
    );
  }
}
