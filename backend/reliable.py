# Reliability layer, built on top of Transport
# Adds ACKs, retries, duplicate filtering, read receipts and group announcements for UDP chat

# Usage
#   channel = ReliableChannel(my_peer_id, transport, on_message, on_gave_up, on_read, on_delivered,
#                             session_log=SessionLogger(my_peer_id), on_group_added=on_group_added)
#   channel.start()
#   channel.send_message(peer_id, Message(...))
#   channel.send_group([peer_ids], Message(...))
#   channel.send_read_receipt(peer_id, msg_id)
#   group_id = channel.create_group(group_name, invited_members)
#   channel.close()

# Callbacks, all optional except on_message
#   on_message(peer_id, message) -> new chat message arrived
#   on_gave_up(msg_id, peer_id) -> retries ran out
#   on_read(peer_id, msg_id) -> peer opened our message
#   on_delivered(msg_id, peer_id) -> peer ACKed our message
#   on_group_added(group_id, group_name, members) -> someone added us to a group
# Callbacks run on background threads, UI should queue the data and draw on its own thread

# msg_types "ack", "read" and "group" are handled here, they never reach on_message
# sender_id in a frame must equal the peer id Transport has for that address

from collections import deque
import threading
import time

from groups import GROUP_TYPE, make_group_message, parse_group_message
from message import Message, decode_message
from retransmission import RetransmissionManager

TIMER_INTERVAL = 0.5 # seconds between checks for unACKed messages
ACK_TYPE = "ack" # msg_type value for ACK frames
READ_TYPE = "read" # msg_type value for read receipts

# how many delivered (peer_id, msg_id) pairs to remember for duplicate filtering
MAX_DELIVERED = 5000

# biggest frame we send, keeps each UDP packet inside one network packet (1500 minus headers, with margin)
# roughly 1000 plain characters of chat text, less for emoji or non-English text
MAX_FRAME_BYTES = 1400


# raised when a message would not fit in one packet, nothing is sent or tracked
class MessageTooLong(ValueError):
    pass


class ReliableChannel:
    def __init__(self, my_peer_id, transport, on_message, on_gave_up=None, on_read=None,
                 on_delivered=None, session_log=None, on_group_added=None):
        self.my_peer_id = my_peer_id # goes in ACKs we send
        self.transport = transport # does the real UDP sending

        # callbacks given by caller
        self.on_message = on_message
        self.on_gave_up = on_gave_up
        self.on_read = on_read
        self.on_delivered = on_delivered
        self.on_group_added = on_group_added

        self.session_log = session_log

        self.retry_tracker = RetransmissionManager() # sent but not yet ACKed messages

        # listener thread and timer thread both touch the tracker, lock stops crashes
        self.tracker_lock = threading.Lock()

        # (peer_id, msg_id) pairs already given to the UI, blocks duplicates
        self.delivered_keys = set()

        # same pairs in arrival order, used to drop the oldest when full
        self.delivered_order = deque()

        self.running = False # timer loop runs while True

        self.transport.on_receive = self._on_frame_received # transport calls this for every received frame

    # start background retry timer thread
    def start(self):
        self.running = True

        timer_thread = threading.Thread(target=self._timer_loop, daemon=True)
        timer_thread.start()

    # stop timer loop
    def close(self):
        self.running = False

    # True when the message would not fit in one packet, UIs check this before recording the message
    def is_too_large(self, message: Message) -> bool:
        return len(message.encode()) > MAX_FRAME_BYTES

    # send one message to one peer and track it until ACKed, raises MessageTooLong if it will not fit
    def send_message(self, peer_id, message: Message):
        frame = message.encode()

        if len(frame) > MAX_FRAME_BYTES:
            raise MessageTooLong(f"frame is {len(frame)} bytes, limit is {MAX_FRAME_BYTES}")

        self._track(message, peer_id, frame)

        # sent outside the lock so a slow network call never blocks it
        self.transport.send(peer_id, frame)
        self._log("SENT", peer_id, message)

    # send one message to many peers, each tracked separately, raises MessageTooLong if it will not fit
    def send_group(self, peer_ids, message: Message):
        # encoded once, all recipients share the same msg_id and frame
        frame = message.encode()

        if len(frame) > MAX_FRAME_BYTES:
            raise MessageTooLong(f"frame is {len(frame)} bytes, limit is {MAX_FRAME_BYTES}")

        for peer_id in peer_ids:
            self._track(message, peer_id, frame)

        for peer_id in peer_ids:
            self.transport.send(peer_id, frame)
            self._log("SENT", peer_id, message)

    # tell peer we opened their message, peer_id is the original sender
    def send_read_receipt(self, peer_id, msg_id):
        receipt = Message(msg_type=READ_TYPE, sender_id=self.my_peer_id, ref_id=msg_id)
        self.send_message(peer_id, receipt)

    # announce a new group to the other members, returns group_id
    def create_group(self, group_name, invited_members):
        group_id, group_message = make_group_message(self.my_peer_id, group_name, invited_members)

        # we already know the group, so skip ourselves and repeats
        recipients = []
        for member_id in invited_members:
            if member_id != self.my_peer_id and member_id not in recipients:
                recipients.append(member_id)

        self.send_group(recipients, group_message)
        return group_id

    # remember "sent this to this peer, no ACK yet"
    def _track(self, message: Message, peer_id, frame: bytes):
        # one entry per recipient so one peer's ACK never cancels another peer's retry
        pending_key = f"{message.msg_id}:{peer_id}"

        with self.tracker_lock:
            self.retry_tracker.track_message(pending_key, (peer_id, frame))

    # one log row for a message, does nothing when no logger was given
    def _log(self, event, peer_id, message: Message, retry=""):
        if self.session_log is not None:
            self.session_log.log(event, peer_id, message.msg_id, message.msg_type,
                                 message.group_id, retry, message.body)

    # run a callback if given, a crash inside it must not kill our threads
    def _run_callback(self, callback, *args):
        if callback is None:
            return

        try:
            callback(*args)
        except Exception as error:
            # some callables have no __name__, so fall back to a generic label
            print(f"{getattr(callback, '__name__', 'callback')} error:", error)

    # runs on the Transport listener thread for every incoming frame
    def _on_frame_received(self, peer_id, frame: bytes):
        message = decode_message(frame)

        # None means corrupt, drop it, sender will retry
        if message is None:
            return

        # frame claims a different sender than the address it came from
        if message.sender_id != peer_id:
            return

        if message.msg_type == ACK_TYPE:
            self._handle_ack(peer_id, message)
        else:
            self._handle_message(peer_id, message)

    # ACK arrived, stop retrying that message
    def _handle_ack(self, peer_id, ack_message: Message):
        if ack_message.ref_id is None:
            return

        pending_key = f"{ack_message.ref_id}:{peer_id}"

        with self.tracker_lock:
            # True only the first time, duplicate ACKs return False
            was_pending = self.retry_tracker.acknowledge_message(pending_key)

        if not was_pending:
            return

        # ACK only carries the msg_id, so other columns stay blank on DELIVERED rows
        if self.session_log is not None:
            self.session_log.log("DELIVERED", peer_id, ack_message.ref_id)

        self._run_callback(self.on_delivered, ack_message.ref_id, peer_id)

    # real message arrived, ACK it, then handle it once
    def _handle_message(self, peer_id, message: Message):
        # always ACK, even duplicates, our earlier ACK may have been lost
        ack_message = Message(msg_type=ACK_TYPE, sender_id=self.my_peer_id, ref_id=message.msg_id)
        self.transport.send(peer_id, ack_message.encode())

        if not self._is_new_message(peer_id, message):
            return

        # logged once per new message, duplicates returned above
        self._log("RECV", peer_id, message)

        if message.msg_type == READ_TYPE:
            self._handle_read_receipt(peer_id, message)
        elif message.msg_type == GROUP_TYPE:
            self._handle_group_announcement(peer_id, message)
        else:
            self._run_callback(self.on_message, peer_id, message)

    # True the first time we see this message, False for repeats
    def _is_new_message(self, peer_id, message: Message) -> bool:
        delivery_key = (peer_id, message.msg_id)

        if delivery_key in self.delivered_keys:
            return False

        self.delivered_keys.add(delivery_key)
        self.delivered_order.append(delivery_key)

        # memory full, forget the oldest pair
        if len(self.delivered_order) > MAX_DELIVERED:
            oldest_key = self.delivered_order.popleft()
            self.delivered_keys.discard(oldest_key)

        return True

    # peer opened one of our messages
    def _handle_read_receipt(self, peer_id, receipt: Message):
        if receipt.ref_id is None:
            return

        self._run_callback(self.on_read, peer_id, receipt.ref_id)

    # someone says a group exists, ignored unless sender and we are both members
    def _handle_group_announcement(self, peer_id, group_message: Message):
        group_info = parse_group_message(group_message)

        if group_info is None:
            return

        group_id, group_name, members = group_info

        if peer_id not in members or self.my_peer_id not in members:
            return

        self._run_callback(self.on_group_added, group_id, group_name, members)

    # every TIMER_INTERVAL, resend overdue messages or give up on them
    def _timer_loop(self):
        while self.running:
            time.sleep(TIMER_INTERVAL)

            frames_to_resend = []
            gave_up_keys = []

            with self.tracker_lock:
                for pending_key in self.retry_tracker.check_timeouts():
                    # returns (peer_id, frame), or None when retries ran out
                    resend_info = self.retry_tracker.retransmit_message(pending_key)

                    if resend_info is None:
                        gave_up_keys.append(pending_key)
                    else:
                        # attempt number, already counted by retransmit_message
                        retry_count = self.retry_tracker.pending_messages[pending_key]["retries"]
                        frames_to_resend.append((resend_info, retry_count))

            # network sends and callbacks happen outside the lock
            for (peer_id, frame), retry_count in frames_to_resend:
                self.transport.send(peer_id, frame)

                # our own frame decodes fine, gives type, group and text for the log row
                self._log("RETRY", peer_id, decode_message(frame), retry_count)

            for pending_key in gave_up_keys:
                # key is msg_id:peer_id, uuid has no ":" so split on the first one
                msg_id, peer_id = pending_key.split(":", 1)

                if self.session_log is not None:
                    self.session_log.log("GAVE_UP", peer_id, msg_id)

                self._run_callback(self.on_gave_up, msg_id, peer_id)
