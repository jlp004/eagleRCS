# Reliability layer, built on top of Transport
# Adds ACKs, retries, duplicate filtering, read receipts and group announcements for UDP chat messages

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
#   on_message(peer_id, message) -> called once per new chat message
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

class ReliableChannel:
    def __init__(self, my_peer_id, transport, on_message, on_gave_up=None, on_read=None, on_delivered=None,
                 session_log=None, on_group_added=None):
        self.my_peer_id = my_peer_id # own peer id, goes in ACKs we send
        self.transport = transport # Transport object that does real UDP sending

        # callbacks given by caller
        self.on_message = on_message
        self.on_gave_up = on_gave_up
        self.on_read = on_read
        self.on_delivered = on_delivered
        self.on_group_added = on_group_added

        self.session_log = session_log

        # stores pending messages, so sent but not yet ACKed
        self.retry_tracker = RetransmissionManager()

        # listener thread and timer thread both touch tracker, lock stops crashes
        self.tracker_lock = threading.Lock()

        # (peer_id, msg_id) already given to UI, blocks duplicates
        self.delivered = set()

        # same pairs in arrival order, used to drop oldest when set is full
        self.delivered_order = deque()

        self.running = False # timer loop runs while True

        # when bytes arrive, transport should call _on_frame_received
        self.transport.on_receive = self._on_frame_received

    # start background retry timer thread
    def start(self):
        self.running = True

        timer_thread = threading.Thread(target=self._timer_loop, daemon=True)
        timer_thread.start()

    # stop timer loop
    def close(self):
        self.running = False

    # one log row for a message, does nothing when no logger was given
    def _log(self, event, peer_id, message: Message, retry=""):
        if self.session_log is not None:
            self.session_log.log(event, peer_id, message.msg_id, message.msg_type,
                                 message.group_id, retry, message.body)

    # send one message to one peer and track it until ACKed
    def send_message(self, peer_id, message: Message):
        frame = message.encode()

        self._track(message, peer_id, frame)

        # send outside lock so slow network call does not block it
        self.transport.send(peer_id, frame)
        self._log("SENT", peer_id, message)

    # send one message to many peers, each tracked separately
    def send_group(self, peer_ids, message: Message):
        # encode once, all recipients share same msg_id and frame
        frame = message.encode()

        for peer_id in peer_ids:
            self._track(message, peer_id, frame)

        for peer_id in peer_ids:
            self.transport.send(peer_id, frame)
            self._log("SENT", peer_id, message)

    # tell peer we opened their message, peer_id is original sender, msg_id is their msg
    def send_read_receipt(self, peer_id, msg_id):
        receipt = Message(msg_type=READ_TYPE, sender_id=self.my_peer_id, ref_id=msg_id)
        self.send_message(peer_id, receipt)

    # announce a new group to the other members, returns group_id
    def create_group(self, group_name, invited_members):
        group_id, message = make_group_message(self.my_peer_id, group_name, invited_members)

        # we already know the group, so skip ourselves and repeats
        recipients = []
        for member_id in invited_members:
            if member_id != self.my_peer_id and member_id not in recipients:
                recipients.append(member_id)

        self.send_group(recipients, message)
        return group_id

    # write note "sent this to this peer, no ACK yet"
    def _track(self, message: Message, peer_id, frame: bytes):
        # one note per recipient so one peer ACK does not cancel another peer retry
        pending_key = f"{message.msg_id}:{peer_id}"

        with self.tracker_lock:
            # note stores where to resend and what to resend
            self.retry_tracker.track_message(pending_key, (peer_id, frame))

    # runs on Transport listener thread for every incoming frame
    def _on_frame_received(self, peer_id, frame: bytes):
        message = decode_message(frame)

        # None means corrupt, drop it, sender will retry
        if message is None:
            return

        # frame claims different sender than address it came from, drop
        if message.sender_id != peer_id:
            return

        if message.msg_type == ACK_TYPE:
            self._handle_ack(peer_id, message)
        else:
            self._handle_message(peer_id, message)

    # ACK arrived -> cross out the note so retries stop
    def _handle_ack(self, peer_id, ack_message: Message):
        if ack_message.ref_id is None:
            return

        pending_key = f"{ack_message.ref_id}:{peer_id}"

        with self.tracker_lock:
            # True only first time, duplicate ACKs return False
            was_pending = self.retry_tracker.acknowledge_message(pending_key)

        # ACK only carries the msg_id, so the other columns stay blank on DELIVERED rows
        if was_pending and self.session_log is not None:
            self.session_log.log("DELIVERED", peer_id, ack_message.ref_id)

        # outside lock, same rule as other callbacks
        if was_pending and self.on_delivered is not None:
            try:
                self.on_delivered(ack_message.ref_id, peer_id)
            except Exception as error:
                print("on_delivered error:", error)

    # real message arrived -> ACK it, then deliver once
    def _handle_message(self, peer_id, message: Message):
        # always ACK even duplicates, our earlier ACK may have been lost
        ack_message = Message(msg_type=ACK_TYPE, sender_id=self.my_peer_id, ref_id=message.msg_id)
        self.transport.send(peer_id, ack_message.encode())

        delivery_key = (peer_id, message.msg_id)

        # already delivered once, skip UI callback
        if delivery_key in self.delivered:
            return

        self.delivered.add(delivery_key)
        self.delivered_order.append(delivery_key)

        # set full -> forget oldest pair
        if len(self.delivered_order) > MAX_DELIVERED:
            oldest_key = self.delivered_order.popleft()
            self.delivered.discard(oldest_key)

        # logged once per new message, duplicates were skipped above
        self._log("RECV", peer_id, message)

        # read receipt
        if message.msg_type == READ_TYPE:
            if self.on_read is not None and message.ref_id is not None:
                try:
                    self.on_read(peer_id, message.ref_id)
                except Exception as error:
                    print("on_read error:", error)
            return

        # group announcement, ignored unless sender and we are both members
        if message.msg_type == GROUP_TYPE:
            group_info = parse_group_message(message)
            if group_info is None:
                return

            group_id, group_name, members = group_info
            if peer_id not in members or self.my_peer_id not in members:
                return

            if self.on_group_added is not None:
                try:
                    self.on_group_added(group_id, group_name, members)
                except Exception as error:
                    print("on_group_added error:", error)
            return

        # normal chat messages
        if self.on_message is not None:
            try:
                self.on_message(peer_id, message)
            except Exception as error:
                print("on_message error:", error)

    # every TIMER_INTERVAL -> resend overdue messages or give up on them
    def _timer_loop(self):
        while self.running:
            time.sleep(TIMER_INTERVAL)

            frames_to_resend = []
            gave_up_keys = []

            with self.tracker_lock:
                for pending_key in self.retry_tracker.check_timeouts():
                    # returns (peer_id, frame) or None when retries ran out
                    peer_and_frame = self.retry_tracker.retransmit_message(pending_key)

                    if peer_and_frame is None:
                        gave_up_keys.append(pending_key)
                    else:
                        # attempt number, already counted by retransmit_message
                        retry = self.retry_tracker.pending_messages[pending_key]["retries"]
                        frames_to_resend.append((peer_and_frame, retry))

            # outside lock so network sends and callbacks never hold it
            for (peer_id, frame), retry in frames_to_resend:
                self.transport.send(peer_id, frame)
                # our own frame, decodes fine, gives type/group/text for the log row
                self._log("RETRY", peer_id, decode_message(frame), retry)

            for pending_key in gave_up_keys:
                # key is msg_id:peer_id, uuid has no ":" so split on first one
                msg_id, peer_id = pending_key.split(":", 1)

                if self.session_log is not None:
                    self.session_log.log("GAVE_UP", peer_id, msg_id)

                if self.on_gave_up is None:
                    continue

                try:
                    self.on_gave_up(msg_id, peer_id)
                except Exception as error:
                    print("on_gave_up error:", error)