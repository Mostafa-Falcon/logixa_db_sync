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
class AesGcmCryptoAdapter implements CryptoAdapter {
  /// Creates an AES-GCM adapter from a secret password or passphrase.
  ///
  /// Prefer [AesGcmCryptoAdapter.create] in UI isolates so key stretching runs
  /// off the main thread.
  AesGcmCryptoAdapter({
    required String secretKey,
    String salt = _defaultSalt,
    int iterations = _defaultIterations,
  }) : _iterations = _validateIterations(iterations),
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
    : _iterations = _defaultIterations,
      _key = enc.Key(_validateRawKey(keyBytes));

  /// Creates an AES-GCM adapter asynchronously, running PBKDF2 on a worker
  /// isolate via `Isolate.run` on native targets to avoid blocking the UI thread.
  static Future<AesGcmCryptoAdapter> create({
    required String secretKey,
    String salt = _defaultSalt,
    int iterations = _defaultIterations,
  }) async {
    final validIterations = _validateIterations(iterations);
    final bytes = await runOffThread(
      _derivePbkdf2Bytes,
      _Pbkdf2Params(secretKey, utf8.encode(salt), validIterations),
    );
    return AesGcmCryptoAdapter.fromRawKey(Uint8List.fromList(bytes));
  }

  static const String _defaultSalt = 'logixa_db_sync_v2';
  static const int _defaultIterations = 100000;
  static const int _keyLength = 32;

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
