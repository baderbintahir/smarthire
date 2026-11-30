"""Conversations and messages (Appendix E.11): two collections, so a long conversation is many small documents,
never one document with an ever-growing array (MongoDB documents are capped at 16 MB)."""

from datetime import UTC, datetime

from pymongo import ASCENDING, DESCENDING, IndexModel
from smarthire_common.models import new_id
from smarthire_common.mongo import get_db


async def ensure_indexes() -> None:
    db = get_db()
    await db["conversations"].create_indexes([IndexModel([("user_id", ASCENDING), ("updated_at", DESCENDING)],
                                                         name="ix_user_updated")])
    await db["messages"].create_indexes([IndexModel([("conversation_id", ASCENDING), ("created_at", ASCENDING)],
                                                    name="ix_conversation_created")])
    await db["assistant_jobs"].create_indexes([IndexModel([("user_id", ASCENDING), ("created_at", DESCENDING)],
                                                          name="ix_user_created")])


async def start(user_id: str, role: str, agent: str, title: str) -> str:
    now = datetime.now(UTC)
    conversation_id = str(new_id())
    await get_db()["conversations"].insert_one({"_id": conversation_id, "user_id": user_id, "role": role,
                                                "agent": agent, "title": title[:100], "created_at": now,
                                                "updated_at": now})
    return conversation_id


async def get_own(conversation_id: str, user_id: str, agent: str) -> dict | None:
    """Only the owner's conversation with the same agent; anyone else gets None (-> 404)."""
    return await get_db()["conversations"].find_one({"_id": conversation_id, "user_id": user_id, "agent": agent})


async def history(conversation_id: str, limit: int) -> list[dict]:
    """The last `limit` messages, oldest first, as model turns (user first, roles alternating)."""
    cursor = get_db()["messages"].find({"conversation_id": conversation_id}).sort("created_at", DESCENDING).limit(limit)
    turns = [{"role": "user" if m["sender"] == "user" else "assistant", "content": m["content"]}
             async for m in cursor][::-1]
    while turns and turns[0]["role"] != "user":
        turns.pop(0)
    return [t for n, t in enumerate(turns) if n == 0 or t["role"] != turns[n - 1]["role"]]


async def add_message(conversation_id: str, sender: str, content: str, *, tokens_in: int = 0, tokens_out: int = 0) -> str:
    now = datetime.now(UTC)
    message_id = str(new_id())
    await get_db()["messages"].insert_one({"_id": message_id, "conversation_id": conversation_id, "sender": sender,
                                           "content": content, "tokens_in": tokens_in, "tokens_out": tokens_out,
                                           "created_at": now})
    await get_db()["conversations"].update_one({"_id": conversation_id}, {"$set": {"updated_at": now}})
    return message_id


async def list_own(user_id: str, limit: int = 20) -> list[dict]:
    cursor = get_db()["conversations"].find({"user_id": user_id}).sort("updated_at", DESCENDING).limit(limit)
    return [{"id": c["_id"], "agent": c["agent"], "title": c["title"], "updated_at": c["updated_at"]} async for c in cursor]


async def messages_of(conversation_id: str) -> list[dict]:
    cursor = get_db()["messages"].find({"conversation_id": conversation_id}).sort("created_at", ASCENDING)
    return [{"id": m["_id"], "sender": m["sender"], "content": m["content"], "created_at": m["created_at"]}
            async for m in cursor]
