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

    /// Optional per-branch responses keyed by the `deleted_at` scope filter
    /// (`is.null` for live rows, `not.is.null` for soft-deleted rows).
    Map<String, Object?>? branchResponses;
    late int nextStatus;

    setUp(() async {
      requests = [];
      nextResponse = <Map<String, dynamic>>[];
      branchResponses = null;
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
          final branch = branchResponses == null
              ? null
              : req.uri.queryParameters['deleted_at'] == 'is.null'
              ? branchResponses!['live']
              : branchResponses!['deleted'];
          req.response
            ..statusCode = nextStatus
            ..headers.contentType = ContentType.json
            ..write(jsonEncode(branch ?? nextResponse));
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

    test(
      'getChangesAfter pages both branches of max(updated_at, deleted_at)',
      () async {
        // Live branch: one live row; deleted branch: one tombstone. The merge
        // must order them by their effective change time, not by branch.
        branchResponses = {
          'live': [
            {
              'id': 't2',
              'title': 'Task 2',
              'updated_at': '2026-12-28T10:00:00.000000Z',
            },
          ],
          'deleted': [
            {
              'id': 't0',
              'title': 'Deleted task',
              'updated_at': '2026-12-28T09:00:00.000000Z',
              'deleted_at': '2026-12-28T09:30:00.000000Z',
            },
          ],
        };
        final remote = SupabaseRemote(client);
        addTearDown(remote.dispose);
        await remote.connect();

        final since = DateTime.utc(2026, 12, 28, 10);
        final rows = await remote.getChangesAfter(
          'tasks',
          since,
          limit: 25,
          afterId: 't1',
          columns: const ['id', 'title', 'updated_at', 'deleted_at'],
        );

        // The tombstone (09:30) sorts before the live row (10:00).
        expect(rows.map((r) => r['id']), ['t0', 't2']);
        expect(requests, hasLength(2));

        // Branch 1: live rows (deleted_at IS NULL), ordered by updated_at, id.
        final live = requests[0];
        expect(live.method, 'GET');
        expect(live.uri.path, '/rest/v1/tasks');
        expect(
          live.uri.queryParameters['select'],
          'id,title,updated_at,deleted_at',
        );
        expect(live.uri.queryParameters['limit'], '25');
        expect(live.uri.queryParameters['deleted_at'], 'is.null');
        expect(
          live.uri.queryParameters['or'],
          '(updated_at.gt."2026-12-28T10:00:00.000Z",'
          'and(updated_at.eq."2026-12-28T10:00:00.000Z",id.gt."t1"))',
        );
        expect(
          live.uri.queryParameters['order'],
          'updated_at.asc.nullslast,id.asc.nullslast',
        );

        // Branch 2: soft-deleted rows (deleted_at IS NOT NULL), ordered by
        // deleted_at, id.
        final deleted = requests[1];
        expect(deleted.uri.queryParameters['deleted_at'], 'not.is.null');
        expect(
          deleted.uri.queryParameters['or'],
          '(deleted_at.gt."2026-12-28T10:00:00.000Z",'
          'and(deleted_at.eq."2026-12-28T10:00:00.000Z",id.gt."t1"))',
        );
        expect(
          deleted.uri.queryParameters['order'],
          'deleted_at.asc.nullslast,id.asc.nullslast',
        );
      },
    );

    test(
      'getChangesAfter without afterId filters each branch by > since',
      () async {
        nextResponse = <Map<String, dynamic>>[];
        final remote = SupabaseRemote(client);
        addTearDown(remote.dispose);
        await remote.connect();

        await remote.getChangesAfter(
          'tasks',
          DateTime.utc(2026, 12, 28, 10),
          limit: 10,
        );

        expect(requests, hasLength(2));
        expect(requests[0].uri.queryParameters['deleted_at'], 'is.null');
        expect(
          requests[0].uri.queryParameters['or'],
          '(updated_at.gt."2026-12-28T10:00:00.000Z")',
        );
        expect(requests[0].uri.queryParameters['or'], isNotNull);
        expect(requests[1].uri.queryParameters['deleted_at'], 'not.is.null');
        expect(
          requests[1].uri.queryParameters['or'],
          '(deleted_at.gt."2026-12-28T10:00:00.000Z")',
        );
        expect(
          requests[1].uri.queryParameters['order'],
          'deleted_at.asc.nullslast,id.asc.nullslast',
        );
      },
    );

    test(
      'getChangesSince orders by updated_at and matches both timestamps',
      () async {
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
          'updated_at.asc.nullslast,id.asc.nullslast',
        );
      },
    );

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
      final deletedAt = DateTime.tryParse(body['deleted_at'].toString());
      expect(deletedAt, isNotNull);
      // The tombstone must also bump updated_at so `max(updated_at, deleted_at)`
      // orders it by its delete time even without a DB trigger.
      final updatedAt = DateTime.tryParse(body['updated_at'].toString());
      expect(updatedAt, isNotNull);
      expect(updatedAt!.isAtSameMomentAs(deletedAt!), isTrue);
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
