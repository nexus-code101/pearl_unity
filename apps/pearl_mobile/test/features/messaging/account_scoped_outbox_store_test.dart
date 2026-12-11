import 'dart:convert';

import 'package:flutter_test/flutter_test.dart';
import 'package:pearl_mobile/features/messaging/data/account_scoped_outbox_store.dart';

class MemoryOutboxStorage implements OutboxKeyValueStorage {
  final Map<String, String> values = {};

  @override
  Future<String?> read(String key) async => values[key];

  @override
  Future<void> write(String key, String value) async {
    values[key] = value;
  }
}

void main() {
  group('AccountScopedOutboxStore', () {
    late MemoryOutboxStorage backing;
    late AccountScopedOutboxStore store;

    setUp(() {
      backing = MemoryOutboxStorage();
      store = AccountScopedOutboxStore(backing);
    });

    test('keeps two users in different storage namespaces', () async {
      await store.writeForUser('user-a', '[{"body":"A-only"}]');
      await store.writeForUser('user-b', '[{"body":"B-only"}]');

      expect(await store.readForUser('user-a'), '[{"body":"A-only"}]');
      expect(await store.readForUser('user-b'), '[{"body":"B-only"}]');
      expect(store.keyForUser('user-a'), isNot(store.keyForUser('user-b')));
    });

    test(
      'serializes concurrent queue additions without losing either update',
      () async {
        final secondStore = AccountScopedOutboxStore(backing);

        Future<void> append(AccountScopedOutboxStore target, String id) =>
            target.updateForUser('user-a', (raw) async {
          final items = raw == null
              ? <Map<String, dynamic>>[]
              : List<Map<String, dynamic>>.from(jsonDecode(raw) as List);
          // Yield between read and write to expose a non-atomic implementation,
          // including when the operations come from separate store instances.
          await Future<void>.delayed(Duration.zero);
          items.add({'client_message_id': id});
          return jsonEncode(items);
        });

        await Future.wait([
          append(store, 'message-a'),
          append(secondStore, 'message-b'),
        ]);

        final items = List<Map<String, dynamic>>.from(
          jsonDecode((await store.readForUser('user-a'))!) as List,
        );
        expect(
          items.map((item) => item['client_message_id']),
          unorderedEquals(['message-a', 'message-b']),
        );
      },
    );

    test('flush acknowledgement preserves messages enqueued during the flush',
        () async {
      await store.writeForUser(
        'user-a',
        '[{"client_message_id":"already-sent"}]',
      );

      final acknowledge = store.updateForUser('user-a', (raw) {
        final items = List<Map<String, dynamic>>.from(jsonDecode(raw!) as List)
          ..removeWhere((item) => item['client_message_id'] == 'already-sent');
        return jsonEncode(items);
      });
      final enqueue = store.updateForUser('user-a', (raw) {
        final items = raw == null
            ? <Map<String, dynamic>>[]
            : List<Map<String, dynamic>>.from(jsonDecode(raw) as List);
        items.add({'client_message_id': 'arrived-during-flush'});
        return jsonEncode(items);
      });

      await Future.wait([acknowledge, enqueue]);

      final items = List<Map<String, dynamic>>.from(
        jsonDecode((await store.readForUser('user-a'))!) as List,
      );
      expect(items, [
        {'client_message_id': 'arrived-during-flush'},
      ]);
    });

    test(
      'updates the captured account after a switch without touching the active account',
      () async {
        await store.writeForUser(
          'user-a',
          '[{"client_message_id":"pending-a"}]',
        );
        const activeAccount = 'user-b';

        await store.updateForUser('user-a', (raw) async {
          await Future<void>.delayed(Duration.zero);
          return raw;
        });

        expect(await store.readForUser(activeAccount), isNull);
        expect(
          await store.readForUser('user-a'),
          '[{"client_message_id":"pending-a"}]',
        );
      },
    );

    test('a failed update does not block later account updates', () async {
      await expectLater(
        store.updateForUser(
          'user-a',
          (_) => throw StateError('storage update failed'),
        ),
        throwsStateError,
      );

      await store.updateForUser(
        'user-a',
        (_) => '[{"client_message_id":"next"}]',
      );

      expect(
        await store.readForUser('user-a'),
        '[{"client_message_id":"next"}]',
      );
    });

    test('write-back stays with the captured account after account switch',
        () async {
      const capturedAccount = 'user-a';
      var activeAccount = capturedAccount;
      await store.writeForUser(capturedAccount, '[{"body":"pending-A"}]');

      // Simulate an await boundary: Auth switches while the flush is in flight.
      activeAccount = 'user-b';
      await store.writeForUser(
        capturedAccount,
        '[{"body":"still-pending-A"}]',
      );

      expect(activeAccount, 'user-b');
      expect(
        await store.readForUser('user-a'),
        '[{"body":"still-pending-A"}]',
      );
      expect(await store.readForUser('user-b'), isNull);
    });
  });
}
