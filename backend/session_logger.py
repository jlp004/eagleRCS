import csv
from datetime import datetime
import os
import re
import threading
import time

LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")

COLUMNS = ["time", "event", "user_id", "peer_id", "msg_id", "msg_type", "group_id", "retry", "text"]


class SessionLogger:
    def __init__(self, user_id, log_dir=LOG_DIR):
        self.user_id = user_id

        os.makedirs(log_dir, exist_ok=True)

        safe_id = re.sub(r"[^A-Za-z0-9_.-]", "_", user_id) or "unknown"
        self.path = os.path.join(log_dir, f"{safe_id}_{time.strftime('%Y%m%d-%H%M%S')}.log")

        # lock keeps rows from mixing
        self.lock = threading.Lock()
        self.file = open(self.path, "w", newline="", encoding="utf-8")
        self.writer = csv.writer(self.file)
        self.writer.writerow(COLUMNS)

        self.log("SESSION_START")

    # one row, blank columns for anything not given
    def log(self, event, peer_id="", msg_id="", msg_type="", group_id="", retry="", text=""):
        if msg_type == "ping":
            return

        row = [
            datetime.now().isoformat(timespec="milliseconds"),
            event,
            self.user_id,
            peer_id,
            msg_id,
            msg_type,
            group_id or "", # None means direct message
            retry,
            text, # csv quotes commas and newlines, so any text is safe
        ]

        with self.lock:
            if self.file.closed:
                return
            self.writer.writerow(row)
            self.file.flush() # so the line survives a crash

    def close(self):
        self.log("SESSION_END")
        with self.lock:
            self.file.close()
