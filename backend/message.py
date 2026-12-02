# Message frame for P2P chat
# Frame layout -> 4 byte CRC32 prefix + payload
# Payload is plain JSON when CHAT_KEY is unset
# Payload is 12 byte nonce + AES-GCM(JSON) ciphertext and 16 byte tag when CHAT_KEY is set
# Encryption uses PyCryptodome, install with: pip install pycryptodome
# Used by transport.send (encode) and on_receive (decode_message)

# asdict means dataclass -> dict, dataclass and field build the Message class
from dataclasses import asdict, dataclass, field
import hashlib # scrypt key derivation from shared passphrase
import json # dict <-> text
import os # env var lookup and random nonce bytes
import time # seconds since 1970 as FLOAT
import uuid # uuid4 is random unique id

# crc.py, calculate_crc(bytes) -> int, verify_crc(bytes, crc) -> bool
from crc import calculate_crc, verify_crc

# fixed salt so all peers derive the same key from the same passphrase
APP_SALT = b"eagleRCS-chat-v1"

CRC_SIZE = 4 # bytes, one 32 bit CRC
NONCE_SIZE = 12 # bytes, 96 bit nonce is the AES-GCM standard
TAG_SIZE = 16 # bytes, authentication tag GCM adds to the ciphertext


# CHAT_KEY env var -> 32 byte AES key, None when unset or empty
# Runs once at import, so CHAT_KEY must be set before the program starts
def build_key():
    passphrase = os.environ.get("CHAT_KEY", "")

    if not passphrase:
        return None

    # imported here so peers without PyCryptodome still run unencrypted
    # also fails at startup, not on the first message, if the library is missing
    from Crypto.Cipher import AES

    # slow on purpose, so guessing the passphrase is expensive
    return hashlib.scrypt(
        passphrase.encode("utf-8"),
        salt=APP_SALT,
        n=16384,
        r=8,
        p=1,
        dklen=32,
    )


ENCRYPTION_KEY = build_key()


# True when frames are encrypted, for startup messages
def encryption_enabled() -> bool:
    return ENCRYPTION_KEY is not None


# One chat message or control frame, field names are shared API so do not rename
@dataclass
class Message:
    # default_factory means new value per message, not once at import
    # uuid4 string, ack and read messages point back at this
    msg_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    # msg_type not type, avoids hiding Python builtin
    # "msg" is normal chat, "ack", "read" and "group" are control types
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

    # Message -> bytes, CRC then payload
    def encode(self) -> bytes:
        # dataclass -> dict -> JSON text -> utf-8 bytes
        payload = json.dumps(asdict(self)).encode("utf-8")

        if ENCRYPTION_KEY is not None:
            from Crypto.Cipher import AES

            # fresh random nonce every message, GCM breaks if one repeats
            nonce = os.urandom(NONCE_SIZE)

            # PyCryptodome cipher objects are single use, so build one per message
            cipher = AES.new(ENCRYPTION_KEY, AES.MODE_GCM, nonce=nonce)
            ciphertext, tag = cipher.encrypt_and_digest(payload)

            payload = nonce + ciphertext + tag

        # CRC covers the payload, not the CRC bytes themselves
        crc_number = calculate_crc(payload)

        # big endian so byte order is the same on every machine
        return crc_number.to_bytes(CRC_SIZE, "big") + payload


# Bytes -> Message, None if frame is too short, corrupt, undecryptable or malformed
# Caller drops None, no ACK goes out so the sender retries
def decode_message(data: bytes) -> Message | None:
    if len(data) < CRC_SIZE:
        return None

    # first bytes are the CRC the sender computed, rest is payload
    received_crc = int.from_bytes(data[:CRC_SIZE], "big")
    payload = data[CRC_SIZE:]

    # mismatch means the frame got damaged in transit
    if not verify_crc(payload, received_crc):
        return None

    if ENCRYPTION_KEY is not None:
        from Crypto.Cipher import AES

        # frame too short to hold a nonce and a tag
        if len(payload) < NONCE_SIZE + TAG_SIZE:
            return None

        # layout is nonce, then ciphertext, then tag on the end
        nonce = payload[:NONCE_SIZE]
        ciphertext = payload[NONCE_SIZE:-TAG_SIZE]
        tag = payload[-TAG_SIZE:]

        cipher = AES.new(ENCRYPTION_KEY, AES.MODE_GCM, nonce=nonce)

        try:
            # wrong key, wrong nonce or any changed byte raises ValueError
            payload = cipher.decrypt_and_verify(ciphertext, tag)
        except ValueError:
            return None

    try:
        # bytes -> text -> dict
        parsed = json.loads(payload.decode("utf-8"))

        # dict -> Message, TypeError means unknown or missing fields
        return Message(**parsed)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return None
