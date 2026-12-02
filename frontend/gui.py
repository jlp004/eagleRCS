# Run, one window per peer, same arguments as backend/main.py
#   python frontend/gui.py <my_peer_id> <my_port> [peer_id:ip:port ...]
# Example, two terminals on one computer
#   python frontend/gui.py alice 5000 bob:127.0.0.1:5001
#   python frontend/gui.py bob 5001 alice:127.0.0.1:5000
# Or if connecting to multiple peers
#   python frontend/gui.py alice 5000 bob:127.0.0.1:5001 carol:127.0.0.1:5002
#   python frontend/gui.py bob 5001 alice:127.0.0.1:5000 carol:127.0.0.1:5002
#   python frontend/gui.py carol 5002 alice:127.0.0.1:5000 bob:127.0.0.1:5001

# Extra msg_type values this UI uses (backend passes any non-"ack", non-"read" type to on_message)
#   "ping"  -> heartbeat every few seconds, used for online/offline

import os
import queue
import sys
import time
import tkinter as tk
import uuid
from tkinter import messagebox, ttk

# backend modules import each other by bare name (from crc import ...), so put backend/ on path
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "backend"))

from main import parse_args
from message import Message
from reliable import MessageTooLong, ReliableChannel
from session_logger import SessionLogger
from transport import Transport

POLL_MS = 200 # how often the UI checks for new events
PING_MS = 3000 # how often we send a heartbeat to each peer
OFFLINE_AFTER = 10 # seconds without hearing from a peer -> shown as offline


class ChatApp:
    def __init__(self, root, my_id, my_port, peers):
        self.root = root
        self.my_id = my_id
        self.inbox = queue.Queue() 

        # one .log file for this session, named after this user
        self.session_log = SessionLogger(my_id)

        
        self.transport = Transport(my_id)
        for peer_id, ip, port in peers:
            self.transport.add_peer(peer_id, ip, port)
        self.transport.start(my_port)

        self.channel = ReliableChannel(
            my_id, self.transport,
            on_message=lambda peer_id, msg: self.inbox.put(("message", peer_id, msg)),
            on_gave_up=lambda msg_id, peer_id: self.inbox.put(("failed", msg_id, peer_id)),
            on_read=lambda peer_id, msg_id: self.inbox.put(("read", msg_id, peer_id)),
            on_delivered=lambda msg_id, peer_id: self.inbox.put(("delivered", msg_id, peer_id)),
            session_log=self.session_log,
            on_group_added=self.on_group_added,
        )
        self.channel.start()

        self.peer_ids = [p[0] for p in peers]
        self.last_seen = {} # peer_id -> time we last heard anything from them
        self.sent_index = {} # msg_id of my message -> its entry, so callbacks find it fast

        # chat_key -> {"name", "members", "is_group", "messages", "unread"}
        # chat_key is "dm:<peer_id>" or "group:<group_id>"
        self.chats = {}
        self.chat_order = [] # groups first, then direct messages
        for peer_id in self.peer_ids:
            self._add_chat("dm:" + peer_id, peer_id, [peer_id], is_group=False)
        self.current = self.chat_order[0] if self.chat_order else None

        self.last_labels = None # skip redraw when nothing changed
        self.last_render = None

        self._build_ui(my_port)
        self._send_pings()
        self._poll()

# groupchats
    # tells every member about the new group, returns the group_id
    def create_group(self, name, members):
        return self.channel.create_group(name, members)
    
    def on_group_added(self, group_id, name, members):
        self.inbox.put(("group_added", group_id, name, members))

    # ---------- layout ----------

    def _build_ui(self, my_port):
        self.root.title(f"P2P Chat — {self.my_id} (port {my_port})")
        self.root.geometry("780x470")
        self.root.minsize(620, 380) # below this the input row and buttons would be cut off
        self.root.columnconfigure(1, weight=1)
        self.root.rowconfigure(0, weight=1)
        bold = ("Segoe UI", 10, "bold")

        # left side: chat list + New group button
        left = ttk.Frame(self.root, padding=(10, 10, 5, 5))
        left.grid(row=0, column=0, sticky="ns")
        ttk.Label(left, text="Chats", font=bold).pack(anchor="w")

        # packed before the list, tkinter clips the last packed widget first when space runs out
        ttk.Button(left, text="New group...", command=self._new_group_dialog).pack(side="bottom", fill="x")

        self.chat_list = tk.Listbox(left, width=26, activestyle="none", exportselection=False,
                                    font=("Segoe UI", 10), selectbackground="#0a64ad")
        self.chat_list.pack(fill="both", expand=True, pady=(4, 8))
        self.chat_list.bind("<<ListboxSelect>>", self._on_select_chat)

        # right side: header, messages, input row
        right = ttk.Frame(self.root, padding=(5, 10, 10, 5))
        right.grid(row=0, column=1, sticky="nsew")

        self.header = ttk.Label(right, font=bold)
        self.header.pack(anchor="w")

        # input row packed first (side bottom) so it is never the part that gets cut off
        bottom = ttk.Frame(right)
        bottom.pack(side="bottom", fill="x")
        self.entry = ttk.Entry(bottom)
        self.entry.pack(side="left", fill="x", expand=True)
        self.entry.bind("<Return>", self.send)
        ttk.Button(bottom, text="Send", command=self.send).pack(side="right", padx=(8, 0))

        # small default height, it grows with the window instead of demanding 24 lines
        self.text = tk.Text(right, state="disabled", wrap="word", font=("Consolas", 10),
                            padx=8, pady=8, height=10)
        self.text.pack(fill="both", expand=True, pady=(4, 8))
        self.text.tag_config("status", foreground="gray")

        # bottom status bar
        self.status_bar = ttk.Label(self.root, padding=(10, 3))
        self.status_bar.grid(row=1, column=0, columnspan=2, sticky="ew")

        self.root.protocol("WM_DELETE_WINDOW", self.close)
        self.entry.focus()

    # ---------- chats ----------

    def _add_chat(self, key, name, members, is_group):
        if key in self.chats: # already known, just update name/members
            self.chats[key]["name"] = name
            self.chats[key]["members"] = members
            return

        self.chats[key] = {"name": name, "members": members, "is_group": is_group,
                           "messages": [], "unread": 0}

        if is_group: # put after the other groups, before DMs
            group_count = sum(1 for k in self.chat_order if self.chats[k]["is_group"])
            self.chat_order.insert(group_count, key)
        else:
            self.chat_order.append(key)

    def _on_select_chat(self, event=None):
        selection = self.chat_list.curselection()
        if selection:
            self.current = self.chat_order[selection[0]]

    def _new_group_dialog(self):
        dialog = tk.Toplevel(self.root)
        dialog.title("New group")
        dialog.transient(self.root)
        frame = ttk.Frame(dialog, padding=12)
        frame.pack(fill="both", expand=True)

        ttk.Label(frame, text="Group name").pack(anchor="w")
        name_entry = ttk.Entry(frame, width=30)
        name_entry.pack(fill="x", pady=(2, 10))
        name_entry.focus()

        ttk.Label(frame, text="Members").pack(anchor="w")
        checks = {}
        for peer_id in self.peer_ids:
            checks[peer_id] = tk.BooleanVar()
            ttk.Checkbutton(frame, text=peer_id, variable=checks[peer_id]).pack(anchor="w")

        def create():
            name = name_entry.get().strip()
            members = [p for p, var in checks.items() if var.get()]
            if not name or not members:
                return # need a name and at least one member

            try:
                group_id = self.create_group(name, members) # backend hook
            except MessageTooLong:
                messagebox.showwarning("Group name too long", "Use a shorter group name.")
                return
            key = "group:" + group_id
            self._add_chat(key, name, members, is_group=True)
            self.current = key
            dialog.destroy()

        ttk.Button(frame, text="Create", command=create).pack(pady=(10, 0))

    # ---------- sending ----------

    def send(self, event=None):
        text = self.entry.get().strip()
        if not text or self.current is None:
            return

        chat = self.chats[self.current]
        group_id = self.current[len("group:"):] if chat["is_group"] else None
        message = Message(sender_id=self.my_id, body=text, group_id=group_id)

        # frame must fit in one UDP packet, warn instead of failing silently
        if self.channel.is_too_large(message):
            messagebox.showwarning("Message too long", "Shorten the message (about 1000 characters max).")
            return

        # per-peer status, filled in by on_delivered / on_read / on_gave_up
        entry = {"id": message.msg_id, "from": self.my_id, "body": text,
                 "time": message.timestamp, "mine": True, "to": list(chat["members"]),
                 "delivered": set(), "read": set(), "failed": set()}

        # record before sending, ACK could arrive before send returns
        chat["messages"].append(entry)
        self.sent_index[message.msg_id] = entry

        if chat["is_group"]:
            self.channel.send_group(chat["members"], message)
        else:
            self.channel.send_message(chat["members"][0], message)
        self.entry.delete(0, "end")

    def _send_pings(self):
        # raw transport send, no retries, a lost ping just means the next one counts
        ping = Message(msg_type="ping", sender_id=self.my_id).encode()
        for peer_id in self.peer_ids:
            self.transport.send(peer_id, ping)
        self.root.after(PING_MS, self._send_pings)

    # open chat counts as read, send a receipt once per incoming message
    def _send_read_receipts(self):
        if self.current is None:
            return
        chat = self.chats[self.current]
        chat["unread"] = 0

        for msg in chat["messages"]:
            if msg["mine"] or not msg["unread"]:
                continue
            msg["unread"] = False
            # goes back to original sender, also in groups
            self.channel.send_read_receipt(msg["from"], msg["id"])

    # ---------- receiving ----------

    def _handle(self, event, *args):
        if event == "message":
            self._handle_message(*args)
        elif event == "group_added":
            self._handle_group_added(*args)
        elif event in ("delivered", "read", "failed"):
            self._update_status(event, *args)

    def _handle_message(self, peer_id, message):
        self.last_seen[peer_id] = time.time() # any frame means they are online

        if message.msg_type != "msg":
            return # ping, or unknown type from a newer version

        if message.group_id:
            key = "group:" + message.group_id
            if key not in self.chats: # group not known yet, placeholder until on_group_added
                self._add_chat(key, "Group", [peer_id], is_group=True)
        else:
            key = "dm:" + peer_id
            if key not in self.chats:
                return # not a peer we were started with

        chat = self.chats[key]
        chat["messages"].append({"id": message.msg_id, "from": peer_id, "body": message.body,
                                 "time": message.timestamp, "mine": False, "unread": True})
        if key != self.current:
            chat["unread"] += 1

    def _handle_group_added(self, group_id, name, members):
        # only keep members we have an address for, and never ourselves
        members = [p for p in members if p != self.my_id and p in self.peer_ids]
        self._add_chat("group:" + group_id, name, members, is_group=True)

    # ignores msg_ids we did not track (read receipts, pings)
    def _update_status(self, event, msg_id, peer_id):
        entry = self.sent_index.get(msg_id)
        if entry is None:
            return

        if event == "read":
            entry["read"].add(peer_id)
            entry["delivered"].add(peer_id) # read implies delivered, even if ACK was late
        elif event == "delivered":
            entry["delivered"].add(peer_id)
        elif event == "failed" and peer_id not in entry["delivered"]:
            entry["failed"].add(peer_id) # only fail if nothing ever came back

    # ---------- status helpers ----------

    def _is_online(self, peer_id):
        return time.time() - self.last_seen.get(peer_id, 0) < OFFLINE_AFTER

    def _delivery_text(self, msg):
        total = len(msg["to"])
        read = len(msg["read"])
        delivered = len(msg["delivered"])
        failed = len(msg["failed"] - msg["delivered"])

        if total == 1: # direct message
            if read: return "✓✓ Read"
            if delivered: return "✓✓ Delivered"
            if failed: return "! Not delivered"
            return "✓ Sent"

        if read: return f"✓✓ Read by {read} of {total}"
        if failed and delivered + failed == total:
            return f"! Delivered to {delivered} of {total}"
        if delivered: return f"✓✓ Delivered to {delivered} of {total}"
        return "✓ Sent"

    # ---------- redraw loop ----------

    def _poll(self):
        while not self.inbox.empty():
            self._handle(*self.inbox.get())

        self._send_read_receipts()
        self._refresh_chat_list()
        self._refresh_messages()

        online = sum(self._is_online(p) for p in self.peer_ids)
        self.status_bar.config(text=f"Connected peers: {online} of {len(self.peer_ids)}")

        self.root.after(POLL_MS, self._poll)

    def _refresh_chat_list(self):
        labels = []
        for key in self.chat_order:
            chat = self.chats[key]
            if chat["is_group"]:
                label, color = f"{chat['name']} (group)", "black"
            elif self._is_online(chat["name"]):
                label, color = chat["name"], "black"
            else:
                label, color = f"{chat['name']} (offline)", "gray"
            if chat["unread"]:
                label += f"  ({chat['unread']} new)"
            labels.append((label, color))

        # include current chat so the highlight follows it (e.g. after creating a group)
        state = (labels, self.current)
        if state == self.last_labels:
            return
        self.last_labels = state

        self.chat_list.delete(0, "end")
        for i, (label, color) in enumerate(labels):
            self.chat_list.insert("end", label)
            self.chat_list.itemconfig(i, fg=color)
        if self.current in self.chat_order:
            self.chat_list.selection_set(self.chat_order.index(self.current))

    def _refresh_messages(self):
        if self.current is None:
            self.header.config(text="No peers given on the command line")
            return

        chat = self.chats[self.current]
        if chat["is_group"]:
            self.header.config(text=f"{chat['name']} — {', '.join(chat['members'])}")
        else:
            self.header.config(text=chat["name"])

        lines = [] # (text, tag)
        for msg in chat["messages"]:
            stamp = time.strftime("%I:%M %p", time.localtime(msg["time"])).lstrip("0")
            sender = "You" if msg["mine"] else msg["from"]
            lines.append((f"[{stamp}] {sender}: {msg['body']}\n", None))
            if msg["mine"]:
                lines.append((f"    {self._delivery_text(msg)}\n", "status"))

        render = (self.current, lines)
        if render == self.last_render:
            return # nothing changed, don't reset scroll
        self.last_render = render

        self.text.config(state="normal")
        self.text.delete("1.0", "end")
        for line, tag in lines:
            self.text.insert("end", line, tag)
        self.text.see("end")
        self.text.config(state="disabled")

    def close(self):
        self.channel.close()
        self.transport.close()
        self.session_log.close()
        self.root.destroy()


def main():
    my_id, my_port, peers = parse_args()
    root = tk.Tk()
    ChatApp(root, my_id, my_port, peers)
    root.mainloop()


if __name__ == "__main__":
    main()
