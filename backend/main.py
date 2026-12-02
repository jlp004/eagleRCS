# CLI entry point for testing ReliableChannel over UDP in a terminal, pre-UI

# Run, one command per line, one terminal per peer
#   python main.py <my_peer_id> <my_port> [peer_id:ip:port ...]

# Example, two terminals on one computer
#   Terminal 1: python backend/main.py alice 5000 bob:127.0.0.1:5001
#   Terminal 2: python backend/main.py bob 5001 alice:127.0.0.1:5000

# Chat, type <peer_id>: <message> to send to that peer
#   /peers lists who you can message, /help shows commands, /quit exits
#   Terminal 1: bob: hi
#   Terminal 2: alice: hey

# Read receipts
# incoming messages wait unread, you see "1 new message from {name}". When read, it returns [{name} read]

# Chat history
#   every message sent or received is kept per peer, in memory only (gone on /quit)
#   /open {name} shows the whole conversation, your messages show sent / delivered / read / failed

# **Note, 127.0.0.1 is localhost, real demo should use each computer's actual LAN IP

import sys
import threading
import time
from message import Message
from reliable import ReliableChannel
from session_logger import SessionLogger
from transport import Transport

# shared between listener thread (callbacks), timer thread (on_gave_up) and main thread (input loop)
state_lock = threading.Lock()

# peer_id = list of entries in arrival order, both directions, one list per person
# each element is structured as {"msg_id", "outgoing", "body", "time", "status" (outgoing only), "unread" (incoming only)}
history = {}

# msg_id -> entry for messages WE sent, so ACKs and receipts can find them fast
sent_index = {}

# status only moves forward, a late ACK never turns "read" back into "delivered"
STATUS_RANK = {"failed": -1, "sent": 0, "delivered": 1, "read": 2}

# take input, split into usable pieces for remaining program
def parse_args():
    if len(sys.argv) < 3:
        print("Usage: python main.py <my_peer_id> <my_port> [peer_id:ip:port ...]")
        sys.exit(1)

    my_peer_id = sys.argv[1] # local peer name from CLI

    # port must be a number, tell user instead of crashing
    if not sys.argv[2].isdigit():
        print(f"Bad port '{sys.argv[2]}', expected a number like 5000")
        sys.exit(1)

    my_port = int(sys.argv[2]) # local UDP port to bind
    peers = [] # list of (peer_id, ip, int(port)) tuples

    for peer_arg in sys.argv[3:]:
        parts = peer_arg.split(":") # split name:ip:port on colons

        # wrong shape or non-number port, tell user instead of crashing
        if len(parts) != 3 or not parts[2].isdigit():
            print(f"Bad peer '{peer_arg}', expected peer_id:ip:port")
            sys.exit(1)

        peer_id, ip, port_str = parts
        peers.append((peer_id, ip, int(port_str)))

    return my_peer_id, my_port, peers

# list of commands, shown at startup and on /help
def print_help():
    print("Commands")
    print("  <other_peer_id>: <message>  send message to that peer")
    print("  /open <peer_id>             show chat history with peer, sends read receipts")
    print("  /unread                     list peers with unread messages")
    print("  /peers                      list peers you can message")
    print("  /help                       show this list")
    print("  /quit                       exit")

# move one of our sent messages to a new status, returns entry if it changed, else None
# caller must hold state_lock
def _update_status(msg_id, new_status):
    entry = sent_index.get(msg_id)

    # not one of our chat messages ignore
    if entry is None:
        return None

    if new_status == "failed":
        # only fail if nothing ever came back
        if entry["status"] != "sent":
            return None
    elif STATUS_RANK[new_status] <= STATUS_RANK[entry["status"]]:
        return None

    entry["status"] = new_status
    return entry

# runs on listener thread
def on_message(peer_id, message):
    # hold message as unread, only notify, receipt goes out when user opens it
    # sorry if this functionality messes up the frontend, we can def undo it
    # just did it since it seemed to flood the frontend terminal
    entry = {
        "msg_id": message.msg_id,
        "outgoing": False,
        "body": message.body,
        "time": message.timestamp,
        "unread": True,
    }

    with state_lock:
        history.setdefault(peer_id, []).append(entry)
        count = sum(1 for e in history[peer_id] if e.get("unread"))

    plural = "message" if count == 1 else "messages"
    print(f"{count} new {plural} from {peer_id} (/open {peer_id})")

# runs on listener thread, peer ACKed one of our messages
def on_delivered(msg_id, peer_id):
    # quiet, status shows up next time the chat is opened
    with state_lock:
        _update_status(msg_id, "delivered")

# runs on listener thread, peer opened one of our messages
def on_read(peer_id, msg_id):
    with state_lock:
        entry = _update_status(msg_id, "read")

    #ignore if it doesnt return right or its been read or something goes wrong basically
    if entry is None:
        return

    print(f"[{peer_id} read] {entry['body']}")

# runs on timer thread
def on_gave_up(msg_id, peer_id):
    with state_lock:
        entry = _update_status(msg_id, "failed")

    # if a read receipt fails, or it was already delivered, then just dont say anything
    if entry is None:
        return

    print(f"not delivered to {peer_id}: {entry['body']}")

# print whole conversation with peer, then send a read receipt for each unread one
def open_chat(channel, peer_id):
    with state_lock:
        entries = history.get(peer_id, [])

        # copy so printing happens outside the lock
        snapshot = [dict(e) for e in entries]

        # mark read now, so a second /open does not resend receipts
        newly_read = []
        for e in entries:
            if e.get("unread"):
                e["unread"] = False
                newly_read.append(e["msg_id"])

    if not snapshot:
        print(f"No messages with {peer_id} yet")
        return

    print(f"--- chat with {peer_id} ---")

    for e in snapshot:
        clock = time.strftime("%H:%M", time.localtime(e["time"]))

        if e["outgoing"]:
            print(f"{clock} [me] {e['body']}  ({e['status']})")
        else:
            new_tag = "  <- new" if e.get("unread") else ""
            print(f"{clock} [{peer_id}] {e['body']}{new_tag}")

    print("---")

    # network sends outside lock
    for msg_id in newly_read:
        channel.send_read_receipt(peer_id, msg_id)

def main():
    my_peer_id, my_port, peers = parse_args() # read local identity and peer list

    # one .log file for this session, named after this user
    session_log = SessionLogger(my_peer_id)

    # create UDP socket wrapper
    transport = Transport(my_peer_id)
    for peer_id, ip, port in peers:
        transport.add_peer(peer_id, ip, port) # register known peers before starting

    transport.start(my_port) # bind port and start background listener thread

    # wrap transport with ACKs/retries
    channel = ReliableChannel(my_peer_id, transport, on_message, on_gave_up, on_read, on_delivered,
                              session_log=session_log)

    channel.start() # start background retransmission timer thread

    print(f"Logged in as {my_peer_id} on port {my_port}")
    print(f"Logging to {session_log.path}")
    print_help()

    try:
        while True:
            # Ctrl+D or closed input ends the loop like /quit
            try:
                line = input()
            except EOFError:
                break

            if line == "/quit":
                break

            # list peers we can currently send to
            if line == "/peers":
                if not transport.peer_to_addr:
                    print("No peers yet")

                for peer_id, (ip, port) in sorted(transport.peer_to_addr.items()):
                    print(f"{peer_id} {ip}:{port}")

                continue

            # open a chat
            if line.startswith("/open"):
                target = line[len("/open"):].strip()

                if not target:
                    print("Usage: /open <peer_id>")
                else:
                    open_chat(channel, target)

                continue

            #list who has unread messages waiting
            if line == "/unread":
                with state_lock:
                    counts = {}
                    for peer, entries in history.items():
                        count = sum(1 for e in entries if e.get("unread"))
                        if count:
                            counts[peer] = count

                if not counts:
                    print("No unread messages")

                for peer_id, count in sorted(counts.items()):
                    print(f"{peer_id}: {count} unread")

                continue

            # show commands again
            if line == "/help":
                print_help()
                continue

            if ":" not in line:
                print("Not a command or message, type /help to see commands")
                continue

            # split once so text may contain ":"
            target, text = line.split(":", 1)
            target = target.strip()
            text = text.strip()

            if target not in transport.peer_to_addr:
                print(f"Unknown peer '{target}'. Known peers: {sorted(transport.peer_to_addr)}")
                continue

            message = Message(sender_id=my_peer_id, body=text)

            # frame must fit in one UDP packet, tell the user instead of failing silently
            if channel.is_too_large(message):
                print("Message too long, shorten it (about 1000 characters max)")
                continue

            entry = {
                "msg_id": message.msg_id,
                "outgoing": True,
                "body": text,
                "time": message.timestamp,
                "status": "sent",
            }

            # record before sending, ACK or receipt could arrive before send returns
            with state_lock:
                history.setdefault(target, []).append(entry)
                sent_index[message.msg_id] = entry

            channel.send_message(target, message)
    finally: # shut down cleanly, including using Ctrl+C to force
        channel.close()
        transport.close()
        session_log.close()

if __name__ == "__main__":
    main()
