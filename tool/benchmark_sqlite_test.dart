// Micro-benchmarks for logixa_db_sync local write paths.
//
// Run with: flutter test tool/benchmark_sqlite_test.dart
// (Flutter test gives us the sqflite FFI database factory on Windows/Linux.)
//
// Measures:
// 1. `insert` in a loop vs `putAll` for 500 rows (SQLite FFI, in-memory).
// 2. Dirty-row enumeration speed for a clean vs dirty table.
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:logixa_db_sync/logixa_db_sync.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart';

void main() {
  setUpAll(sqfliteFfiInit);

  Future<SQLiteLocalDatabase> openDb() async {
    final db = SQLiteLocalDatabase(
      databaseName: 'bench',
      databaseFactory: databaseFactoryFfi,
      databasePath: ':memory:',
    );
    await db.open();
    await db.createTable('tasks', const ['title TEXT', 'done INTEGER']);
    return db;
  }

  test('benchmark: insert loop vs putAll', () async {
    const count = 500;
    final db = await openDb();
    addTearDown(db.close);

    final swLoop = Stopwatch()..start();
    for (var i = 0; i < count; i++) {
      await db.insert('tasks', {'id': 'loop_$i', 'title': 'Row $i', 'done': 0});
    }
    swLoop.stop();

    final swBatch = Stopwatch()..start();
    await db.putAll('tasks', [
      for (var i = 0; i < count; i++)
        {'id': 'batch_$i', 'title': 'Row $i', 'done': 0},
    ]);
    swBatch.stop();

    final loopUsPerRow = swLoop.elapsedMicroseconds / count;
    final batchUsPerRow = swBatch.elapsedMicroseconds / count;
    stdout
      ..writeln(
        'insert loop : ${swLoop.elapsedMilliseconds} ms '
        '(${loopUsPerRow.toStringAsFixed(1)} us/row)',
      )
      ..writeln(
        'putAll batch: ${swBatch.elapsedMilliseconds} ms '
        '(${batchUsPerRow.toStringAsFixed(1)} us/row)',
      )
      ..writeln(
        'speedup     : ${(loopUsPerRow / batchUsPerRow).toStringAsFixed(2)}x',
      );

    // Sanity: both paths produced all rows.
    expect(await db.getAll('tasks'), hasLength(count * 2));
  });

  test('benchmark: pending-change enumeration', () async {
    final db = await openDb();
    addTearDown(db.close);
    await db.putAll('tasks', [
      for (var i = 0; i < 500; i++) {'id': 'p_$i', 'title': 'Row $i'},
    ]);

    final tracker = ChangeTracker(db);
    final sw = Stopwatch()..start();
    final pending = await tracker.getPendingChanges('tasks');
    sw.stop();
    stdout.writeln(
      'getPendingChanges (500 dirty rows): ${sw.elapsedMilliseconds} ms, '
      'returned ${pending.length}',
    );
    expect(pending, hasLength(500));
  });
}
