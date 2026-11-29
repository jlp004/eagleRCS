# Message frame for P2P chat
# Frame layout -> 4 byte CRC32 prefix + JSON payload
# Wire bytes example -> [crc 4 bytes][{"msg_id": ..., "body": ...}]
# Used by transport.send (encode) and on_receive (decode_message)

# asdict means dataclass -> dict, dataclass and field build the Message class
from dataclasses import asdict, dataclass, field
import json # dict <-> text
import time # seconds since 1970 as FLOAT
import uuid # uuid4 is random unique id

# crc.py, calculate_crc(bytes) -> int, verify_crc(bytes, crc) -> bool
from crc import calculate_crc, verify_crc


# One chat message or control frame, field names are shared API so do not rename
@dataclass
class Message:
    # default_factory means new value per message, not once at import
    # uuid4 string, ack and read messages point back at this
    msg_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    # msg_type not type, avoids hiding Python builtin
    # "msg" is normal chat, ack and read types come from Liya and Earl
    msg_type: str = "msg"

    # peer id of whoever sent it, same ids as Transport add_peer
    sender_id: str = ""

    # None means direct message, string means group chat id
    group_id: str | None = None

    # send time, seconds since 1970, set at creation
    timestamp: float = field(default_factory=time.time)

    # chat text, empty for ack and read frames
    body: str = ""

    # msg_id that an ack or read points at, None for normal messages
    ref_id: str | None = None

    # Message -> bytes, 4 byte big endian CRC then JSON payload
    def encode(self) -> bytes:
        # dataclass -> dict -> JSON text -> utf-8 bytes
        payload = json.dumps(asdict(self)).encode("utf-8")

        # CRC covers payload only, not the CRC bytes themselves
        crc_value = calculate_crc(payload)

        # 4 bytes fits any 32 bit CRC, big endian so byte order is same on every machine
        return crc_value.to_bytes(4, "big") + payload


# Bytes -> Message, None if too short, CRC mismatch or bad content
# Caller drops None frames, no ack sent so sender retransmits
def decode_message(data: bytes) -> Message | None:
    # shorter than CRC prefix means garbage
    if len(data) < 4:
        return None

    # first 4 bytes are CRC the sender computed, rest is JSON payload
    received_crc = int.from_bytes(data[:4], "big")
    payload = data[4:]

    # recompute CRC over payload, mismatch means corrupted in transit
    if not verify_crc(payload, received_crc):
        return None

    # TypeError means unknown or missing fields
    try:
        # bytes -> text -> dict
        parsed = json.loads(payload.decode("utf-8"))

        # dict -> Message, ** unpacks each key into a field
        return Message(**parsed)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return None