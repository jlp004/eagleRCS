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

# **Note, 127.0.0.1 is localhost, real demo should use each computer's actual LAN IP

import sys
from message import Message
from reliable import ReliableChannel
from transport import Transport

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
    print("  /peers                      list peers you can message")
    print("  /help                       show this list")
    print("  /quit                       exit")

# runs on listener thread
def on_message(peer_id, message):
    # show incoming message on terminal
    print(f"[{peer_id}] {message.body}")

# runs on timer thread
def on_gave_up(msg_id, peer_id):
    # alert when retries run out
    print(f"not delivered to {peer_id} (msg {msg_id})")

def main():
    my_peer_id, my_port, peers = parse_args() # read local identity and peer list

    # create UDP socket wrapper
    transport = Transport(my_peer_id)
    for peer_id, ip, port in peers:
        transport.add_peer(peer_id, ip, port) # register known peers before starting

    transport.start(my_port) # bind port and start background listener thread

    # wrap transport with ACKs/retries
    channel = ReliableChannel(my_peer_id, transport, on_message, on_gave_up)

    channel.start() # start background retransmission timer thread

    print(f"Logged in as {my_peer_id} on port {my_port}")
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

            channel.send_message(target, Message(sender_id=my_peer_id, body=text))
    finally: # shut down cleanly, including using Ctrl+C to force
        channel.close()
        transport.close()

if __name__ == "__main__":
    main()