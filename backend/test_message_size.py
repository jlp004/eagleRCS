# Tests for the message size limit in reliable.py
# Run from repo root -> python backend/test_message_size.py

import unittest

from message import Message
from reliable import MAX_FRAME_BYTES, MessageTooLong, ReliableChannel


# stands in for Transport, records what would have been sent
class FakeTransport:
    def __init__(self):
        self.on_receive = None
        self.sent = []

    def send(self, peer_id, data):
        self.sent.append((peer_id, data))
        return True


class MessageSizeTests(unittest.TestCase):
    def setUp(self):
        self.transport = FakeTransport()
        self.channel = ReliableChannel("alice", self.transport, on_message=lambda peer_id, message: None)

    def test_normal_message_is_allowed(self):
        message = Message(sender_id="alice", body="hello")
        self.assertFalse(self.channel.is_too_large(message))

    def test_one_thousand_characters_fit_even_in_a_group(self):
        message = Message(sender_id="alice", body="a" * 1000, group_id="g" * 36)
        self.assertFalse(self.channel.is_too_large(message))
        self.assertLessEqual(len(message.encode()), MAX_FRAME_BYTES)

    def test_fifteen_hundred_characters_do_not_fit(self):
        message = Message(sender_id="alice", body="a" * 1500)
        self.assertTrue(self.channel.is_too_large(message))

    def test_emoji_take_more_space(self):
        # each emoji becomes a 12 byte escape in JSON, so 300 of them are too big
        message = Message(sender_id="alice", body="\U0001F600" * 300)
        self.assertTrue(self.channel.is_too_large(message))

    def test_send_message_refuses_and_sends_nothing(self):
        message = Message(sender_id="alice", body="a" * 1500)

        with self.assertRaises(MessageTooLong):
            self.channel.send_message("bob", message)

        self.assertEqual(self.transport.sent, [])
        self.assertEqual(self.channel.retry_tracker.pending_messages, {})

    def test_send_group_refuses_and_sends_nothing(self):
        message = Message(sender_id="alice", body="a" * 1500, group_id="g1")

        with self.assertRaises(MessageTooLong):
            self.channel.send_group(["bob", "carol"], message)

        self.assertEqual(self.transport.sent, [])
        self.assertEqual(self.channel.retry_tracker.pending_messages, {})

    def test_message_under_the_limit_still_sends(self):
        message = Message(sender_id="alice", body="a" * 1000)
        self.channel.send_message("bob", message)
        self.assertEqual(len(self.transport.sent), 1)


if __name__ == "__main__":
    unittest.main()
