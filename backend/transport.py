# This file is the UDP transport layer for the P2P chat. It allows messages to be sent and
# received by moving raw bytes between named peers. Other modules can call
# send() or broadcast() and plug a function into on_receive as needed.
# This layer sends raw bytes with no message format of its own; higher layers define any format.

import socket # To open connections
import sys # To tell Windows from other systems
import threading # For background process

# Frames up to this size go by UDP, bigger ones go over a short TCP connection
# 1400 keeps a UDP packet inside one network packet (1500 minus headers, with margin)
MAX_UDP_BYTES = 1400

# Biggest TCP frame we accept, above anything ReliableChannel will send, stops absurd lengths
MAX_TCP_BYTES = 70000

# Seconds for a TCP connect and for each TCP read
TCP_TIMEOUT = 5

# Every peer is a network endpoint consisting of a UDP socket, an address book, and a
# listener thread
class Transport:
    def __init__(self, my_id):
        self.my_id = my_id # local peer identifier, for ref by caller

        # Single IPv4 UDP socket for both sending and receiving so peers see bound port as 
        # sender address, matching what add_peer stored
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        # Two dicts because every incoming packet needs address -> name lookup (receive path),
        # every send needs name -> address
        # Keep both -> each lookup instant, add_peer/remove_peer are only places interacting
        # with these
        self.peer_to_addr = {} # map name to address
        self.addr_to_peer = {} # map address to name

        self.tcp_socket = None # listens for large frames, same port number as the UDP socket

        self.on_receive = None # callback; store function when UDP packet or TCP frame arrives
        self.running = False # True while the listener loop should keep running

    def start(self, port):
        # bind to all local interfaces so other computers can reach this peer, not just this machine
        self.sock.bind(("0.0.0.0", port))
        self.sock.settimeout(0.5) # wake up every 0.5s to recheck self.running
        self.running = True # mark listener as active
        
        # daemon=True lets program exit even if close() forgotten
        listener_thread = threading.Thread(target=self._listen, daemon=True) # background receive thread
        listener_thread.start() # begin listening loop

        self._start_tcp(port) # large frames arrive here

    def close(self):
        self.running = False # stop listener loop
        self.sock.close() # close socket and free port

        if self.tcp_socket is not None:
            self.tcp_socket.close() # free the TCP port too

    # add_peer and remove_peer both update dictionaries to keep lookups synced whenever peer 
    # joins or leaves chat
    def add_peer(self, peer_id, ip, port):
        self.peer_to_addr[peer_id] = (ip, port) # save peer_id -> address
        self.addr_to_peer[(ip, port)] = peer_id # save address -> peer_id

    def remove_peer(self, peer_id):
        # remove name from peer_to_addr, keep address to remove from addr_to_peer
        addr = self.peer_to_addr.pop(peer_id, None)

        if addr is not None: # only if peer actually existed
            self.addr_to_peer.pop(addr, None) # remove reverse entry using prev address

    # Returns True if OS accepted bytes, False if peer is unknown or send failed
    # UDP doesn't guarantee delivery, so True doesn't mean peer received anything (at 
    # least at this stage)
    def send(self, peer_id, data) -> bool:
        if peer_id not in self.peer_to_addr: # unknown peer id
            return False

        # too big for one UDP packet, TCP carries it
        # separate thread so a slow or dead peer never blocks the caller
        # a failed TCP send is not reported, ReliableChannel resends when no ACK comes back
        if len(data) > MAX_UDP_BYTES:
            tcp_thread = threading.Thread(target=self._tcp_send,
                                          args=(self.peer_to_addr[peer_id], data), daemon=True)
            tcp_thread.start()
            return True

        try:
            self.sock.sendto(data, self.peer_to_addr[peer_id]) # send raw bytes to peer address
        except OSError: # OS rejected send
            return False
        return True # handed off to OS socket

    # Loops over send() -> group chat can reuse
    # Returns failed peer_ids -> retransmission knows what to retry
    def broadcast(self, peer_ids, data):
        failed = [] # track peer_ids that failed to send
        for peer_id in peer_ids:
            if not self.send(peer_id, data): # send failed
                failed.append(peer_id)
        return failed # return list of failed peer_ids

    # Starts with _ (means it's internal), nothing outside this class should call it
    def _listen(self):
        while self.running: # keep receiving while active

            # Windows specific issue with sending to a port where there is no listener
            # Avoid ConnectionResetError

            try: # attempt to receive
                # 2048-byte buffer should fit most chat messages
                # Msgs small for now to avoid oversized datagrams
                data, addr = self.sock.recvfrom(2048) # wait for one letter
            
            except ConnectionResetError: # Windows reports last send hit closed port
                continue # ignore it and keep listening
            except socket.timeout: # no packet within 0.5s, check before OSError since timeout is OSError
                continue # recheck self.running
            except OSError: # socket closed or oversized packet, checked after ConnectionResetError/socket.timeout
                if self.running: # keep listening if still running
                    continue
                break # exit listener loop on shutdown

            peer_id = self.addr_to_peer.get(addr) # look up sender name

            if peer_id is None: # drop unknown senders, basic allowlist
                # Not real authentication since UDP source addresses can be forged, to be fixed
                continue

            if self.on_receive is not None: # only call if handler registered
                # a bug in it must not kill listening
                # UI code may need to hand off to own/separate thread
                try:
                    self.on_receive(peer_id, data) # provide message
                except Exception as e: # if code crashes
                    print("on_receive error:", e) # log, keep listening

    # TCP listener, large frames only, same port number as UDP (the two port spaces are separate)
    def _start_tcp(self, port):
        self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

        # lets a quick restart reuse the port, skipped on Windows where it would allow port sharing
        if sys.platform != "win32":
            self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        try:
            self.tcp_socket.bind(("0.0.0.0", port))
        except OSError as error:
            print(f"Large messages cannot be received, TCP port {port} is busy ({error})")
            self.tcp_socket.close()
            self.tcp_socket = None
            return

        self.tcp_socket.listen()
        self.tcp_socket.settimeout(0.5) # wake every 0.5s to recheck self.running

        accept_thread = threading.Thread(target=self._tcp_accept_loop, daemon=True)
        accept_thread.start()

    # one thread per incoming connection, so a slow sender cannot block the others
    def _tcp_accept_loop(self):
        while self.running:
            try:
                connection, address = self.tcp_socket.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            handler = threading.Thread(target=self._tcp_handle_connection,
                                       args=(connection, address[0]), daemon=True)
            handler.start()

    # TCP frame layout -> [1 byte name length][sender name][4 byte data length][data]
    # TCP source ports are random, so the sender names itself and we check its IP instead
    def _tcp_handle_connection(self, connection, remote_ip):
        try:
            with connection:
                connection.settimeout(TCP_TIMEOUT)

                name_length = self._tcp_read_exact(connection, 1)[0]
                name = self._tcp_read_exact(connection, name_length).decode("utf-8")

                data_length = int.from_bytes(self._tcp_read_exact(connection, 4), "big")

                # absurd length, drop without reading
                if data_length > MAX_TCP_BYTES:
                    return

                data = self._tcp_read_exact(connection, data_length)
        except (OSError, UnicodeDecodeError):
            return

        # same allowlist idea as UDP, only known peers, and the IP must match the one we have for them
        known_address = self.peer_to_addr.get(name)

        if known_address is None or known_address[0] != remote_ip:
            return

        if self.on_receive is not None:
            try:
                self.on_receive(name, data) # same callback as UDP, higher layers cannot tell the difference
            except Exception as error:
                print("on_receive error:", error)

    # read exactly this many bytes, TCP may hand them over in pieces, raises OSError if the sender stops early
    def _tcp_read_exact(self, connection, count):
        received = b""

        while len(received) < count:
            chunk = connection.recv(count - len(received))

            if not chunk:
                raise ConnectionError("connection closed before the full frame arrived")

            received += chunk

        return received

    # open a connection, send one frame, close
    def _tcp_send(self, address, data):
        name = self.my_id.encode("utf-8")
        header = bytes([len(name)]) + name + len(data).to_bytes(4, "big")

        try:
            with socket.create_connection(address, timeout=TCP_TIMEOUT) as connection:
                connection.sendall(header + data)
        except OSError:
            pass # peer down or unreachable, retry timer will try again
