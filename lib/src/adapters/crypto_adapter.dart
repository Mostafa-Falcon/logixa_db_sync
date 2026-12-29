import 'dart:convert';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:encrypt/encrypt.dart' as enc;
import 'package:logixa_db_sync/src/adapters/isolate_runner_io.dart'
    if (dart.library.js_interop) 'isolate_runner_web.dart';

/// Interface for encrypting and decrypting persisted sync metadata.
abstract interface class CryptoAdapter {
  /// Encrypts [plainText] and returns a self-contained encoded string.
  Future<String> encrypt(String plainText);

  /// Decrypts a string produced by [encrypt].
  Future<String> decrypt(String encryptedText);

  /// Derives fixed-length key material from [password] and [salt].
  Future<String> deriveKey(String password, String salt);
}

class _Pbkdf2Params {
  const _Pbkdf2Params(this.password, this.salt, this.iterations);

  final String password;
  final List<int> salt;
  final int iterations;
}

List<int> _derivePbkdf2Bytes(_Pbkdf2Params params) {
  const keyLength = 32;
  const hmacLength = 32;
  final passwordBytes = utf8.encode(params.password);
  final blockCount = (keyLength / hmacLength).ceil();
  final result = <int>[];
  for (var block = 1; block <= blockCount; block++) {
    final saltBlock = <int>[...params.salt, 0, 0, 0, block];
    var u = Hmac(sha256, passwordBytes).convert(saltBlock).bytes;
    final t = List<int>.from(u);
    for (var i = 1; i < params.iterations; i++) {
      u = Hmac(sha256, passwordBytes).convert(u).bytes;
      for (var j = 0; j < t.length; j++) {
        t[j] ^= u[j];
      }
    }
    result.addAll(t);
  }
  return result.sublist(0, keyLength);
}

/// AES-256-GCM implementation of [CryptoAdapter].
///
/// The encryption key is stretched once per adapter instance using
/// PBKDF2-HMAC-SHA256, while every encryption uses a fresh 12-byte GCM nonce.
/// Encoded format: `iv:ciphertext`.
///
/// Security note: never rely on the legacy constant salt. When no `salt` is
/// supplied the adapter derives a fresh random per-install salt and exposes it
/// through [salt] so callers can persist it alongside their ciphertext. Pass
/// that persisted value back on the next launch to re-derive the same key.
class AesGcmCryptoAdapter implements CryptoAdapter {
  /// Creates an AES-GCM adapter from a secret password or passphrase.
  ///
  /// Prefer [AesGcmCryptoAdapter.create] in UI isolates so key stretching runs
  /// off the main thread.
  ///
  /// When [salt] is omitted a cryptographically random salt is generated for
  /// this instance. Read it back from [salt] and persist it: a later instance
  /// cannot derive the same key without it.
  AesGcmCryptoAdapter({
    required String secretKey,
    String? salt,
    int iterations = _defaultIterations,
  }) : this._withSalt(
         secretKey: secretKey,
         salt: salt ?? generateSalt(),
         iterations: iterations,
       );

  AesGcmCryptoAdapter._withSalt({
    required String secretKey,
    required String salt,
    required int iterations,
  }) : salt = salt,
       _iterations = _validateIterations(iterations),
       _key = enc.Key(
         Uint8List.fromList(
           _derivePbkdf2Bytes(
             _Pbkdf2Params(
               secretKey,
               utf8.encode(salt),
               _validateIterations(iterations),
             ),
           ),
         ),
       );

  /// Creates an AES-GCM adapter directly from a 32-byte (256-bit) key.
  AesGcmCryptoAdapter.fromRawKey(Uint8List keyBytes)
    : salt = '',
      _iterations = _defaultIterations,
      _key = enc.Key(_validateRawKey(keyBytes));

  /// Creates an AES-GCM adapter asynchronously, running PBKDF2 on a worker
  /// isolate via `Isolate.run` on native targets to avoid blocking the UI thread.
  ///
  /// When [salt] is omitted a cryptographically random salt is generated; read
  /// it back from [salt] and persist it for the next launch.
  static Future<AesGcmCryptoAdapter> create({
    required String secretKey,
    String? salt,
    int iterations = _defaultIterations,
  }) async {
    final validIterations = _validateIterations(iterations);
    final resolvedSalt = salt ?? generateSalt();
    final bytes = await runOffThread(
      _derivePbkdf2Bytes,
      _Pbkdf2Params(secretKey, utf8.encode(resolvedSalt), validIterations),
    );
    final adapter = AesGcmCryptoAdapter.fromRawKey(Uint8List.fromList(bytes))
      ..salt = resolvedSalt;
    return adapter;
  }

  /// Generates a 16-byte random salt encoded as base64Url (22 characters).
  static String generateSalt() =>
      base64Url.encode(enc.IV.fromSecureRandom(16).bytes);

  /// Legacy fixed salt kept only for [decryptWithLegacySalt] compatibility.
  ///
  /// Never use this for new encryption: it is identical on every install and
  /// therefore provides no protection against precomputed rainbow tables.
  static const String legacySalt = 'logixa_db_sync_v2';
  static const int _defaultIterations = 100000;
  static const int _keyLength = 32;

  /// Salt used to derive this instance's key.
  ///
  /// Empty for adapters built with the raw-key constructor, which does not run
  /// key stretching.
  String salt;
  final int _iterations;
  final enc.Key _key;

  static int _validateIterations(int iterations) {
    if (iterations <= 0) {
      throw ArgumentError.value(
        iterations,
        'iterations',
        'PBKDF2 iterations must be positive',
      );
    }
    return iterations;
  }

  static Uint8List _validateRawKey(Uint8List keyBytes) {
    if (keyBytes.length != _keyLength) {
      throw ArgumentError.value(
        keyBytes.length,
        'keyBytes.length',
        'AES-256 requires a $_keyLength-byte key',
      );
    }
    return Uint8List.fromList(keyBytes);
  }

  @override
  Future<String> encrypt(String plainText) async {
    final iv = enc.IV.fromSecureRandom(12);
    final ciphertext = base64Url.encode(
      _encrypter.encrypt(plainText, iv: iv).bytes,
    );
    return '${base64Url.encode(iv.bytes)}:$ciphertext';
  }

  @override
  Future<String> decrypt(String encryptedText) async {
    final parts = encryptedText.split(':');
    if (parts.length != 2) {
      throw const FormatException('Invalid AES-GCM payload format');
    }
    final iv = enc.IV(base64Url.decode(parts[0]));
    return _encrypter.decrypt64(parts[1], iv: iv);
  }

  /// Decrypts payloads that were produced by an earlier version of this
  /// adapter which used the fixed [legacySalt].
  ///
  /// Only intended for one-off migration reads; call [encrypt] with the
  /// current instance afterwards to re-seal the data under the random salt.
  Future<String> decryptWithLegacySalt(
    String encryptedText, {
    required String secretKey,
    int iterations = _defaultIterations,
  }) async {
    final legacyKey = enc.Key(
      Uint8List.fromList(
        _derivePbkdf2Bytes(
          _Pbkdf2Params(
            secretKey,
            utf8.encode(legacySalt),
            _validateIterations(iterations),
          ),
        ),
      ),
    );
    final parts = encryptedText.split(':');
    if (parts.length != 2) {
      throw const FormatException('Invalid AES-GCM payload format');
    }
    final iv = enc.IV(base64Url.decode(parts[0]));
    return enc.Encrypter(enc.AES(legacyKey, mode: enc.AESMode.gcm))
        .decrypt64(parts[1], iv: iv);
  }

  @override
  Future<String> deriveKey(String password, String salt) async {
    final bytes = await runOffThread(
      _derivePbkdf2Bytes,
      _Pbkdf2Params(password, utf8.encode(salt), _iterations),
    );
    return base64Url.encode(bytes);
  }

  enc.Encrypter get _encrypter =>
      enc.Encrypter(enc.AES(_key, mode: enc.AESMode.gcm));
}
