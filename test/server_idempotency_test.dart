import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:supabase_flutter/supabase_flutter.dart';

/// Verifies that the upload protocol the engine speaks to Supabase is
/// **idempotent on the server**, so a lost acknowledgement (the server wrote
/// the row but the response never reached the client) cannot run a write twice.
///
/// The engine sends the local row id as both the `id` column and the
/// `idempotencyKey`. Updates are addressed by the primary key
/// (`PATCH ... ?id=eq.<remoteId>`), which PostgREST executes at most once per
/// row. A server with a `UNIQUE` primary key on `id` therefore either applies
/// the write once or rejects the retry with a duplicate-key error, which the
/// engine resolves by adopting the existing row (`getById`) instead of
/// inserting a second copy.
///
/// Note: `logixa_db_sync` is a client library and cannot enforce server-side
/// idempotency on its own. RPC-style business commands need the same contract
/// in their SQL function (for example `insert ... on conflict do nothing
/// returning id` keyed on `command.idempotencyKey`).
void main() {
  group('Supabase upload wire contract is server-side idempotent', () {
    late HttpServer server;
    late SupabaseClient client;
    late List<({String method, Uri uri, String body})> requests;

    /// Simulated table with a primary-key constraint on `id`.
    late Map<String, Map<String, dynamic>> rows;
    late Object? nextResponse;
    late int nextStatus;

    Map<String, String> headersOf(HttpRequest request) {
      final headers = <String, String>{};
      request.headers.forEach((name, values) {
        headers[name.toLowerCase()] = values.join(',');
      });
      return headers;
    }

    setUp(() async {
      requests = [];
      rows = {};
      nextResponse = null;
      nextStatus = HttpStatus.created;
      server = (await HttpServer.bind(InternetAddress.loopbackIPv4, 0))
        ..listen((request) async {
          final body = await utf8.decoder.bind(request).join();
          requests.add((method: request.method, uri: request.uri, body: body));
          final path = request.uri.path;
          request.response.headers.contentType = ContentType.json;
          if (path == '/auth/v1/token') {
            request.response
              ..statusCode = HttpStatus.ok
              ..write(
                jsonEncode({
                  'access_token': 'test-jwt',
                  'token_type': 'bearer',
                  'expires_in': 3600,
                  'expires_at':
                      DateTime.now().millisecondsSinceEpoch ~/ 1000 + 3600,
                  'refresh_token': 'refresh',
                  'user': {
                    'id': '00000000-0000-0000-0000-000000000001',
                    'aud': 'authenticated',
                    'role': 'authenticated',
                    'email': 'test@example.com',
                  },
                }),
              );
            await request.response.close();
            return;
          }
          if (request.method == 'POST' && path == '/rest/v1/tasks') {
            // `.select('id').single()` asks PostgREST for the inserted row as
            // one object; accept `Prefer: return=representation` via the
            // `Accept` header (text/csv is not used here, JSON is).
            final accept = headersOf(request)['accept'] ?? '';
            final single = accept.contains('vnd.pgrst.object');
            final payload = jsonDecode(body) as Map<String, dynamic>;
            final id = payload['id']?.toString();
            // Primary-key uniqueness: a duplicate insert is a 409, exactly like
            // Postgres `unique_violation` on a retried insert.
            if (id != null && rows.containsKey(id)) {
              request.response
                ..statusCode = HttpStatus.conflict
                ..write(
                  jsonEncode({
                    'code': '23505',
                    'message': 'duplicate key value violates unique constraint',
                  }),
                );
              await request.response.close();
              return;
            }
            final stored = {
              ...payload,
              'id': id ?? 'server_generated_${rows.length}',
            };
            rows[stored['id']! as String] = stored;
            request.response
              ..statusCode = nextStatus
              ..write(
                jsonEncode(
                  single
                      ? {'id': stored['id']}
                      : [
                          {'id': stored['id']},
                        ],
                ),
              );
            await request.response.close();
            return;
          }
          if (request.method == 'PATCH' && path == '/rest/v1/tasks') {
            final id = request.uri.queryParameters['id']?.replaceFirst(
              'eq.',
              '',
            );
            final payload = jsonDecode(body) as Map<String, dynamic>;
            final existing = id == null ? null : rows[id];
            if (existing == null) {
              request.response
                ..statusCode = HttpStatus.ok
                ..write(jsonEncode([]));
            } else {
              existing.addAll(payload);
              request.response
                ..statusCode = HttpStatus.ok
                ..write(
                  jsonEncode([
                    {'id': id},
                  ]),
                );
            }
            await request.response.close();
            return;
          }
          // GET /rest/v1/tasks?id=eq.<row> is `getById` (maybeSingle): answer
          // with the stored row or a JSON null, like PostgREST does.
          final queryId = request.uri.queryParameters['id']?.replaceFirst(
            'eq.',
            '',
          );
          if (request.method == 'GET' && queryId != null) {
            request.response
              ..statusCode = HttpStatus.ok
              ..write(jsonEncode(rows[queryId]));
            await request.response.close();
            return;
          }
          request.response
            ..statusCode = HttpStatus.ok
            ..write(jsonEncode(nextResponse ?? []));
          await request.response.close();
        });
      client = SupabaseClient(
        'http://127.0.0.1:${server.port}',
        'test-anon-key',
      );
    });

    tearDown(() async {
      await client.dispose();
      await server.close(force: true);
    });

    test(
      'a retried insert of the same local id is rejected, not duplicated',
      () async {
        final remote = SupabaseRemote(client);
        addTearDown(remote.dispose);

        // First attempt: the server stores the row and answers 201.
        final firstId = await remote.insert('tasks', {
          'title': 'Offline task',
          'updated_at': 1700000000000,
        }, idempotencyKey: 'local-1');
        expect(firstId, 'local-1');
        expect(rows.keys, ['local-1']);

        // Simulated lost response: the client retries the exact same insert.
        // The primary key rejects it (409); the row count stays at one.
        await expectLater(
          remote.insert('tasks', {
            'title': 'Offline task',
            'updated_at': 1700000000000,
          }, idempotencyKey: 'local-1'),
          throwsA(isA<PostgrestException>()),
        );
        expect(rows, hasLength(1));
        expect(rows['local-1']!['title'], 'Offline task');

        // The recovery path: read the existing row and adopt its id.
        final adopted = await remote.getById('tasks', 'local-1');
        expect(adopted, isNotNull);
        expect(adopted!['id'], 'local-1');
      },
    );

    test(
      'a retried update is addressed by primary key and applies once',
      () async {
        final remote = SupabaseRemote(client);
        addTearDown(remote.dispose);

        rows['local-2'] = {
          'id': 'local-2',
          'title': 'v1',
          'updated_at': 1700000000000,
        };
        // First PATCH (lost acknowledgement on the wire).
        final first = await remote.update('tasks', 'local-2', {
          'title': 'v2',
          'updated_at': 1700000001000,
        }, idempotencyKey: 'local-2');
        expect(first, 1);
        // Retry of the same write: same target row, same result.
        final retry = await remote.update('tasks', 'local-2', {
          'title': 'v2',
          'updated_at': 1700000001000,
        }, idempotencyKey: 'local-2');
        expect(retry, 1);
        expect(rows, hasLength(1));
        expect(rows['local-2']!['title'], 'v2');
        // Both calls used PATCH ?id=eq.local-2.
        final patches = requests.where((r) => r.method == 'PATCH').toList();
        expect(patches, hasLength(2));
        expect(
          patches.every((r) => r.uri.queryParameters['id'] == 'eq.local-2'),
          isTrue,
        );
      },
    );

    test('an update against a vanished row reports 0 affected rows', () async {
      final remote = SupabaseRemote(client);
      addTearDown(remote.dispose);

      final affected = await remote.update('tasks', 'missing', {'title': 'v2'});
      expect(affected, 0);
      expect(rows, isEmpty);
    });
  });
}
