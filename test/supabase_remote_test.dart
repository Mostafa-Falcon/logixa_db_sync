import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:supabase_flutter/supabase_flutter.dart';

void main() {
  group('SupabaseRemote HTTP wire contract', () {
    late HttpServer server;
    late SupabaseClient client;
    late List<
      ({String method, Uri uri, Map<String, String> headers, String body})
    >
    requests;
    late Object? nextResponse;
    late int nextStatus;

    setUp(() async {
      requests = [];
      nextResponse = <Map<String, dynamic>>[];
      nextStatus = HttpStatus.ok;
      server = (await HttpServer.bind(InternetAddress.loopbackIPv4, 0))
        ..listen((req) async {
          final body = await utf8.decoder.bind(req).join();
          final headers = <String, String>{};
          req.headers.forEach((name, values) {
            headers[name.toLowerCase()] = values.join(',');
          });
          requests.add((
            method: req.method,
            uri: req.uri,
            headers: headers,
            body: body,
          ));
          req.response
            ..statusCode = nextStatus
            ..headers.contentType = ContentType.json
            ..write(jsonEncode(nextResponse));
          await req.response.close();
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

    test('getChangesAfter sends keyset filter, order, and columns', () async {
      nextResponse = [
        {
          'id': 't2',
          'title': 'Task 2',
          'updated_at': '2026-12-28T10:00:00.000000Z',
        },
      ];
      final remote = SupabaseRemote(client);
      addTearDown(remote.dispose);
      await remote.connect();

      final since = DateTime.utc(2026, 12, 28, 10);
      final rows = await remote.getChangesAfter(
        'tasks',
        since,
        limit: 25,
        afterId: 't1',
        columns: const ['id', 'title', 'updated_at'],
      );

      expect(rows, hasLength(1));
      expect(rows.single['id'], 't2');
      final req = requests.single;
      expect(req.method, 'GET');
      expect(req.uri.path, '/rest/v1/tasks');
      expect(req.uri.queryParameters['select'], 'id,title,updated_at');
      expect(req.uri.queryParameters['limit'], '25');
      expect(
        req.uri.queryParameters['or'],
        '(deleted_at.gt."2026-12-28T10:00:00.000Z",'
        'and(deleted_at.eq."2026-12-28T10:00:00.000Z",id.gt."t1"))',
      );
      expect(
        req.uri.queryParameters['order'],
        'deleted_at.asc.nullslast,id.asc.nullslast',
      );
    });

    test('getChangesSince orders by deleted_at so soft deletes win', () async {
      nextResponse = <Map<String, dynamic>>[];
      final remote = SupabaseRemote(client);
      addTearDown(remote.dispose);
      await remote.connect();

      await remote.getChangesSince(
        'tasks',
        DateTime.utc(2026, 12, 28, 10),
        limit: 50,
      );

      final req = requests.single;
      expect(
        req.uri.queryParameters['or'],
        '(updated_at.gt."2026-12-28T10:00:00.000Z",'
        'deleted_at.gt."2026-12-28T10:00:00.000Z")',
      );
      expect(
        req.uri.queryParameters['order'],
        'deleted_at.asc.nullslast,id.asc.nullslast',
      );
    });

    test('insert converts epoch-ms timestamps to UTC ISO-8601', () async {
      nextResponse = {'id': 'local_1'};
      final remote = SupabaseRemote(client);
      addTearDown(remote.dispose);

      final ms = DateTime.utc(2026, 12, 28, 12, 30).millisecondsSinceEpoch;
      final id = await remote.insert('tasks', {
        'title': 'Offline task',
        'updated_at': ms,
        '_is_deleted': false,
      }, idempotencyKey: 'local_1');

      expect(id, 'local_1');
      final req = requests.single;
      expect(req.method, 'POST');
      final payload = jsonDecode(req.body) as Map<String, dynamic>;
      expect(payload['id'], 'local_1');
      expect(payload['updated_at'], '2026-12-28T12:30:00.000Z');
      expect(payload.containsKey('_is_deleted'), isFalse);
    });

    test('delete supports hard and soft delete modes', () async {
      nextResponse = [
        {'id': 'row_1'},
      ];
      final hardRemote = SupabaseRemote(client);
      addTearDown(hardRemote.dispose);
      expect(await hardRemote.delete('tasks', 'row_1'), 1);
      expect(requests.last.method, 'DELETE');

      final softRemote = SupabaseRemote(
        client,
        deleteMode: RemoteDeleteMode.soft,
      );
      addTearDown(softRemote.dispose);
      expect(await softRemote.delete('tasks', 'row_1'), 1);
      expect(requests.last.method, 'PATCH');
      final body = jsonDecode(requests.last.body) as Map<String, dynamic>;
      expect(DateTime.tryParse(body['deleted_at'].toString()), isNotNull);
    });

    test(
      'upsertBatch and executeRpc use PostgREST upsert & rpc endpoints',
      () async {
        nextResponse = [
          {'id': 'a'},
          {'id': 'b'},
        ];
        final remote = SupabaseRemote(client);
        addTearDown(remote.dispose);

        final ids = await remote.upsertBatch('tasks', const [
          {'id': 'a', 'title': 'A'},
          {'id': 'b', 'title': 'B'},
        ]);
        expect(ids, ['a', 'b']);
        expect(requests.last.uri.path, '/rest/v1/tasks');
        expect(requests.last.uri.queryParameters['on_conflict'], 'id');

        nextResponse = {'order_id': 'ord_99'};
        final rpcResult = await remote.executeRpc(
          'create_order_transaction',
          params: {'customer_id': 'c1', 'total': 150},
        );
        expect(rpcResult, {'order_id': 'ord_99'});
        expect(requests.last.uri.path, '/rest/v1/rpc/create_order_transaction');
      },
    );

    test('getById returns null when PostgREST yields null', () async {
      nextResponse = null;
      final remote = SupabaseRemote(client);
      addTearDown(remote.dispose);

      final row = await remote.getById('tasks', 'missing');
      expect(row, isNull);
    });
  });
}
