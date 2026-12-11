import 'dart:async';

import 'package:flutter_secure_storage/flutter_secure_storage.dart';

/// Narrow storage interface makes account namespace behaviour locally testable.
abstract interface class OutboxKeyValueStorage {
  Future<String?> read(String key);
  Future<void> write(String key, String value);
}

class SecureOutboxKeyValueStorage implements OutboxKeyValueStorage {
  SecureOutboxKeyValueStorage([FlutterSecureStorage? storage])
      : _storage = storage ?? const FlutterSecureStorage();

  final FlutterSecureStorage _storage;

  @override
  Future<String?> read(String key) => _storage.read(key: key);

  @override
  Future<void> write(String key, String value) =>
      _storage.write(key: key, value: value);
}

/// Each operation receives the captured user ID and always resolves the same
/// account namespace even if Supabase Auth changes while an await is pending.
class AccountScopedOutboxStore {
  AccountScopedOutboxStore(this._storage);

  final OutboxKeyValueStorage _storage;

  // Repository/store instances may be recreated while still sharing the same
  // secure-storage backend. Keep the per-account queue process-wide so their
  // read-modify-write operations cannot overwrite one another.
  static final Map<String, Future<void>> _updateTails = {};

  String keyForUser(String userId) => 'pearl_outbox_$userId';

  Future<String?> readForUser(String userId) =>
      _storage.read(keyForUser(userId));

  Future<void> writeForUser(String userId, String value) =>
      _storage.write(keyForUser(userId), value);

  /// Serializes read-modify-write operations for one account. A plain read then
  /// write can otherwise overwrite another send or a concurrent flush result.
  Future<void> updateForUser(
    String userId,
    FutureOr<String?> Function(String? currentValue) update,
  ) {
    final key = keyForUser(userId);
    final previous = _updateTails[key] ?? Future<void>.value();
    final operation = previous.then((_) async {
      final currentValue = await _storage.read(key);
      final nextValue = await update(currentValue);
      if (nextValue != null) await _storage.write(key, nextValue);
    });
    // Keep the queue usable after a failed operation while still returning the
    // original failure to its caller.
    late final Future<void> settled;
    settled = operation.then<void>(
      (_) {},
      onError: (Object _, StackTrace __) {},
    );
    _updateTails[key] = settled;
    return operation.whenComplete(() {
      if (identical(_updateTails[key], settled)) _updateTails.remove(key);
    });
  }
}
