# Group creation helpers for P2P chat
# A "group" message tells members a group exists
# Message fields are:
#   msg_type "group", group_id
#   body is JSON {"name": ..., "members": [...]}

import json
import uuid

from message import Message

# msg_type value for group creation messages
GROUP_TYPE = "group"


# invited_members + creator -> (group_id, Message to send to every invited member)
def make_group_message(creator_id, group_name, invited_members):
    # new random id, same id on every member's screen
    group_id = str(uuid.uuid4())

    # keep order, skip repeats
    unique_members = []
    for member_id in invited_members:
        if member_id not in unique_members:
            unique_members.append(member_id)

    # creator is a member too, add if missing
    if creator_id not in unique_members:
        unique_members.append(creator_id)

    # dict -> JSON text, goes in Message body
    group_info = {"name": group_name, "members": unique_members}
    body_text = json.dumps(group_info)

    message = Message(
        msg_type=GROUP_TYPE,
        sender_id=creator_id,
        group_id=group_id,
        body=body_text,
    )

    return group_id, message


# Message -> (group_id, group_name, members), None if not a valid group message
# Never raises, bad input from network must not crash listener thread
def parse_group_message(message: Message):
    if message.msg_type != GROUP_TYPE:
        return None

    # empty or missing id means not a real group
    if not message.group_id:
        return None

    # JSON text -> dict, bad text means drop
    try:
        group_info = json.loads(message.body)
    except (json.JSONDecodeError, TypeError):
        return None

    # valid JSON can still be a list or number
    if not isinstance(group_info, dict):
        return None

    group_name = group_info.get("name")

    # name must be text
    if not isinstance(group_name, str):
        return None

    members = group_info.get("members")

    # members must be a list
    if not isinstance(members, list):
        return None

    # every member id must be text
    for member_id in members:
        if not isinstance(member_id, str):
            return None

    return message.group_id, group_name, members