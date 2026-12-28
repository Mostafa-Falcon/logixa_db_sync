import 'dart:io';

import 'package:path_provider/path_provider.dart' as provider;

/// Returns the platform-specific directory for application databases.
Future<String> defaultDatabaseDirectory() async {
  final directory = await provider.getApplicationSupportDirectory();
  await Directory(directory.path).create(recursive: true);
  return directory.path;
}
