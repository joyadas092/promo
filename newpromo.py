import asyncio
import json
import logging
import os
import re
import signal
import time
from datetime import datetime, timezone
from typing import Any

from dotenv import load_dotenv
from telethon import Button, TelegramClient, events
from telethon.errors import (
    ChatWriteForbiddenError,
    FloodWaitError,
    InputUserDeactivatedError,
    PeerIdInvalidError,
    UserDeactivatedBanError,
    UserDeactivatedError,
    UserIdInvalidError,
    UserIsBlockedError,
)

try:
    from motor.motor_asyncio import AsyncIOMotorClient
except Exception:
    AsyncIOMotorClient = None


load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("promobots")


# ===== ENV / CONFIG =====
API_ID = int(os.getenv("API_ID", "0") or 0)
API_HASH = os.getenv("API_HASH", "").strip()

BOT_TOKEN_1 = os.getenv("BOT_TOKEN_1", "").strip()
BOT_TOKEN_2 = os.getenv("BOT_TOKEN_2", "").strip()

SOURCE_CHANNEL = int(os.getenv("SOURCE_CHANNEL", "3925843831"))
# Telethon/Bot-API represent channel chat_id as -100<internal_id>; used to
# recognize live updates from SOURCE_CHANNEL for peer self-heal.
SOURCE_CHANNEL_CHAT_ID = int(f"-100{SOURCE_CHANNEL}")

MONGO_URI = os.getenv("MONGO_URI", "").strip()
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "promobots").strip()
MONGO_USERS_COLLECTION = os.getenv("MONGO_USERS_COLLECTION", "promo_users").strip()


def parse_owner_ids() -> set[int]:
    ids: set[int] = set()
    single = os.getenv("OWNER_CHAT_ID", "").strip()
    if single.lstrip("-").isdigit():
        ids.add(int(single))
    raw = os.getenv("OWNER_CHAT_IDS", "").strip()
    for part in re.split(r"[,;\s]+", raw):
        part = part.strip()
        if part.lstrip("-").isdigit():
            ids.add(int(part))
    return ids


OWNER_CHAT_IDS = parse_owner_ids()

DELETE_TRIGGERS = ("Livegram", "You cannot forward someone")

# Errors that mean the user is gone for good - safe to drop from DB.
USER_GONE_ERRORS = (
    UserIsBlockedError,
    InputUserDeactivatedError,
    UserDeactivatedError,
    UserDeactivatedBanError,
    PeerIdInvalidError,
    UserIdInvalidError,
    ChatWriteForbiddenError,
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def safe_field(value: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", value.strip().lstrip("@"))
    return cleaned or "unknown_bot"


def command_name(text: str) -> str:
    first = (text or "").split(maxsplit=1)[0].lower()
    if not first.startswith("/"):
        return ""
    return first[1:].split("@", 1)[0]


def command_payload(text: str) -> str:
    parts = (text or "").split(maxsplit=1)
    return parts[1].strip() if len(parts) > 1 else ""


def parse_message_sets(env_name: str, default: dict[int, int]) -> dict[int, int]:
    raw = os.getenv(env_name, "").strip()
    if not raw:
        return default
    try:
        data = json.loads(raw)
        return {int(k): int(v) for k, v in data.items()}
    except Exception:
        logger.warning("Invalid %s JSON, falling back to default sets.", env_name)
        return default


# Bot 1: rotating promo message sets (defaults match the original single-bot behavior).
MESSAGE_SETS_1 = parse_message_sets("MESSAGE_SETS_1", {1: 2, 2: 3, 3: 4, 4: 5})
# Bot 2: its own rotating message sets, edit via MESSAGE_SETS_2 env (JSON) or below.
MESSAGE_SETS_2 = parse_message_sets("MESSAGE_SETS_2", {1: 6, 2: 7, 3: 8, 4: 9})

COUNTER_FILE_1 = os.getenv("COUNTER_FILE_1", "counter_bot1.json")
COUNTER_FILE_2 = os.getenv("COUNTER_FILE_2", "counter_bot2.json")


def cancel_keyboard(job_id: str) -> list:
    return [[Button.inline("🛑 Cancel Broadcast", f"cancel_broadcast:{job_id}".encode())]]


def broadcast_text(stats: dict[str, int], running: bool = True) -> str:
    status = "🚀 Broadcast running" if running else "✅ Broadcast finished"
    if stats.get("cancelled"):
        status = "🛑 Broadcast cancelled"
    elapsed = max(1, int(time.time() - stats["started_at"]))
    speed = stats["done"] / elapsed
    return (
        f"{status}\n\n"
        f"👥 Total: {stats['total']}\n"
        f"📨 Done: {stats['done']}\n"
        f"✅ Sent: {stats['sent']}\n"
        f"❌ Failed: {stats['failed']}\n"
        f"🗑 Deleted: {stats['deleted']}\n"
        f"⚡ Speed: {speed:.1f}/sec"
    )


# ===== MONGO (shared across both bots, users keyed by bot_key like diskfun.py) =====
mongo_client = None
mongo_db = None
users_col = None


async def init_mongo() -> None:
    global mongo_client, mongo_db, users_col
    if not MONGO_URI:
        logger.warning("MONGO_URI is empty. Users will be kept only in memory (per bot).")
        return
    if AsyncIOMotorClient is None:
        logger.warning("motor is not installed. Users will be kept only in memory (per bot).")
        return

    mongo_client = AsyncIOMotorClient(MONGO_URI)
    mongo_db = mongo_client[MONGO_DB_NAME]
    users_col = mongo_db[MONGO_USERS_COLLECTION]
    await users_col.create_index("user_id", unique=True)
    await users_col.create_index("bot_keys")
    logger.info("MongoDB connected: %s.%s", MONGO_DB_NAME, MONGO_USERS_COLLECTION)


# ===== PER-BOT WORKER =====
class PromoBot:
    def __init__(self, label: str, bot_token: str, message_sets: dict[int, int], counter_file: str, session_name: str):
        self.label = label
        self.bot_token = bot_token
        self.message_sets = message_sets
        self.counter_file = counter_file
        self.client = TelegramClient(session_name, API_ID, API_HASH)

        self.source_entity = None
        self.bot_key = ""
        self.bot_key_safe = ""
        self.bot_username = ""
        self.bot_id = 0

        self.memory_users: set[int] = set()
        self.broadcast_jobs: dict[str, dict[str, Any]] = {}

    # ---------------- COUNTER ----------------
    def get_next_set(self) -> int:
        keys = sorted(self.message_sets.keys())

        index = 0
        if os.path.exists(self.counter_file):
            try:
                with open(self.counter_file, "r") as f:
                    index = json.load(f).get("index", 0)
            except Exception:
                index = 0

        current_set = keys[index % len(keys)]
        index = (index + 1) % len(keys)

        with open(self.counter_file, "w") as f:
            json.dump({"index": index}, f)

        return current_set

    async def send_rotating_set(self, chat_id: int) -> None:
        if self.source_entity is None:
            logger.warning("[%s] Source channel not resolved yet, skipping send to %s", self.label, chat_id)
            await self.client.send_message(chat_id, "⏳ Bot is warming up, please try again in a moment.")
            return
        set_no = self.get_next_set()
        await self.client.forward_messages(chat_id, self.message_sets[set_no], self.source_entity)
        logger.info("[%s] Sent rotating set %s to %s", self.label, set_no, chat_id)

    async def send_fixed_set(self, chat_id: int, set_no: int) -> None:
        if self.source_entity is None:
            logger.warning("[%s] Source channel not resolved yet, skipping send to %s", self.label, chat_id)
            await self.client.send_message(chat_id, "⏳ Bot is warming up, please try again in a moment.")
            return
        await self.client.forward_messages(chat_id, self.message_sets[set_no], self.source_entity)
        logger.info("[%s] Sent set %s to %s", self.label, set_no, chat_id)

    # ---------------- USER STORAGE ----------------
    async def save_user(self, user_id: int, username: str = "", first_name: str = "", last_name: str = "") -> None:
        if not user_id:
            return
        if users_col is None:
            self.memory_users.add(int(user_id))
            return

        now = utc_now()
        await users_col.update_one(
            {"user_id": int(user_id)},
            {
                "$set": {
                    "user_id": int(user_id),
                    "username": username,
                    "first_name": first_name,
                    "last_name": last_name,
                    "updated_at": now,
                    f"bots.{self.bot_key_safe}.bot_key": self.bot_key,
                    f"bots.{self.bot_key_safe}.bot_username": self.bot_username,
                    f"bots.{self.bot_key_safe}.bot_id": self.bot_id,
                    f"bots.{self.bot_key_safe}.last_seen_at": now,
                },
                "$setOnInsert": {"created_at": now},
                "$addToSet": {"bot_keys": self.bot_key},
            },
            upsert=True,
        )

    async def save_user_from_event(self, event) -> None:
        try:
            sender = await event.get_sender()
        except Exception:
            sender = None
        if sender is None:
            return
        await self.save_user(
            sender.id,
            username=getattr(sender, "username", None) or "",
            first_name=getattr(sender, "first_name", None) or "",
            last_name=getattr(sender, "last_name", None) or "",
        )

    async def remove_user(self, user_id: int) -> None:
        if users_col is None:
            self.memory_users.discard(int(user_id))
            return

        await users_col.update_one(
            {"user_id": int(user_id)},
            {
                "$unset": {f"bots.{self.bot_key_safe}": ""},
                "$pull": {"bot_keys": self.bot_key},
                "$set": {"updated_at": utc_now()},
            },
        )
        doc = await users_col.find_one({"user_id": int(user_id)}, {"bot_keys": 1})
        if doc and not doc.get("bot_keys"):
            await users_col.delete_one({"user_id": int(user_id)})

    async def count_users(self) -> int:
        if users_col is None:
            return len(self.memory_users)
        return await users_col.count_documents({f"bots.{self.bot_key_safe}.last_seen_at": {"$exists": True}})

    async def iter_users(self):
        if users_col is None:
            for user_id in list(self.memory_users):
                yield user_id
            return

        query = {f"bots.{self.bot_key_safe}.last_seen_at": {"$exists": True}}
        page_size = 500
        last_id = None
        while True:
            page_query = dict(query)
            if last_id is not None:
                page_query["_id"] = {"$gt": last_id}
            docs = await (
                users_col.find(page_query, {"_id": 1, "user_id": 1})
                .sort("_id", 1)
                .limit(page_size)
                .to_list(length=page_size)
            )
            if not docs:
                return
            for doc in docs:
                last_id = doc["_id"]
                yield int(doc["user_id"])
            if len(docs) < page_size:
                return

    def should_delete_user_after_failure(self, exc: Exception) -> bool:
        return isinstance(exc, USER_GONE_ERRORS)

    # ---------------- BROADCAST ----------------
    async def copy_or_send_broadcast(self, target_user_id: int, source: dict) -> None:
        if source["type"] == "copy":
            await self.client.send_message(target_user_id, source["message"])
            return
        await self.client.send_message(target_user_id, source["text"])

    async def run_broadcast(self, admin_chat_id: int, status_message_id: int, source: dict) -> None:
        job_id = str(status_message_id)
        cancel_event = asyncio.Event()
        stats = {
            "started_at": int(time.time()),
            "total": await self.count_users(),
            "done": 0,
            "sent": 0,
            "failed": 0,
            "deleted": 0,
            "cancelled": 0,
        }
        self.broadcast_jobs[job_id] = {"cancel": cancel_event, "stats": stats}

        last_edit = 0.0
        try:
            try:
                await self.client.edit_message(admin_chat_id, status_message_id, buttons=cancel_keyboard(job_id))
            except Exception:
                pass

            async for user_id in self.iter_users():
                if cancel_event.is_set():
                    stats["cancelled"] = 1
                    break

                try:
                    await self.copy_or_send_broadcast(user_id, source)
                    stats["sent"] += 1
                except FloodWaitError as exc:
                    await asyncio.sleep(exc.seconds)
                    try:
                        await self.copy_or_send_broadcast(user_id, source)
                        stats["sent"] += 1
                    except Exception as retry_exc:
                        stats["failed"] += 1
                        if self.should_delete_user_after_failure(retry_exc):
                            await self.remove_user(user_id)
                            stats["deleted"] += 1
                except Exception as exc:
                    stats["failed"] += 1
                    if self.should_delete_user_after_failure(exc):
                        await self.remove_user(user_id)
                        stats["deleted"] += 1

                stats["done"] += 1
                now = time.time()
                if now - last_edit >= 2 or stats["done"] == stats["total"]:
                    last_edit = now
                    try:
                        await self.client.edit_message(
                            admin_chat_id,
                            status_message_id,
                            broadcast_text(stats, running=True),
                            buttons=cancel_keyboard(job_id),
                        )
                    except Exception:
                        pass

                await asyncio.sleep(0.04)
        finally:
            self.broadcast_jobs.pop(job_id, None)
            try:
                await self.client.edit_message(admin_chat_id, status_message_id, broadcast_text(stats, running=False))
            except Exception:
                pass

    async def start_broadcast(self, event) -> None:
        chat_id = event.chat_id
        user_id = event.sender_id
        if user_id not in OWNER_CHAT_IDS:
            return

        if self.broadcast_jobs:
            await self.client.send_message(chat_id, "⚠️ Broadcast already running.")
            return

        reply_msg = await event.get_reply_message() if event.is_reply else None
        payload = command_payload(event.raw_text or "")
        if reply_msg:
            source = {"type": "copy", "message": reply_msg}
        elif payload:
            source = {"type": "text", "text": payload}
        else:
            await self.client.send_message(chat_id, "📣 Reply to a post with /broadcast, or use /broadcast your message.")
            return

        total = await self.count_users()
        status = await self.client.send_message(
            chat_id,
            f"🚀 Broadcast starting\n\n🤖 Bot: @{self.bot_username or self.bot_key}\n👥 Users: {total}",
            buttons=cancel_keyboard("pending"),
        )
        asyncio.create_task(self.run_broadcast(chat_id, status.id, source))

    async def handle_callback(self, event) -> None:
        data = (event.data or b"").decode()
        if not data.startswith("cancel_broadcast:"):
            return

        if event.sender_id not in OWNER_CHAT_IDS:
            try:
                await event.answer("Only admin can cancel.", alert=True)
            except Exception:
                pass
            return

        job_id = data.split(":", 1)[1]
        if job_id == "pending":
            try:
                await event.answer("Starting...")
            except Exception:
                pass
            return

        job = self.broadcast_jobs.get(job_id)
        if job:
            job["cancel"].set()
            try:
                await event.answer("🛑 Cancelling...")
            except Exception:
                pass
        else:
            try:
                await event.answer("No active broadcast.")
            except Exception:
                pass

    # ---------------- MESSAGE HANDLER ----------------
    async def handle_message(self, event) -> None:
        if not event.is_private:
            return

        text = (event.raw_text or "").strip()

        if any(trigger in text for trigger in DELETE_TRIGGERS):
            try:
                await event.delete()
                logger.info("[%s] Deleted unwanted message", self.label)
            except Exception as exc:
                logger.warning("[%s] Delete error: %s", self.label, exc)
            return

        if event.sender and getattr(event.sender, "bot", False):
            return

        cmd = command_name(text)

        if cmd == "broadcast":
            await self.start_broadcast(event)
            return

        if cmd == "stats" and event.sender_id in OWNER_CHAT_IDS:
            await self.client.send_message(
                event.chat_id,
                f"📊 Users for @{self.bot_username or self.bot_key}: {await self.count_users()}",
            )
            return

        if cmd == "status" and event.sender_id in OWNER_CHAT_IDS:
            await self.client.send_message(
                event.chat_id,
                f"📊 Users started for @{self.bot_username or self.bot_key}: {await self.count_users()}",
            )
            return

        if cmd == "start":
            await self.save_user_from_event(event)

            payload = command_payload(text)
            if payload.isdigit():
                set_no = int(payload)
                if set_no in self.message_sets:
                    await self.send_fixed_set(event.chat_id, set_no)
                    return

            await self.send_rotating_set(event.chat_id)
            return

        # All other private messages -> rotate too (matches original behavior).
        await self.save_user_from_event(event)
        await self.send_rotating_set(event.chat_id)

    # ---------------- SETUP ----------------
    async def resolve_identity(self) -> None:
        me = await self.client.get_me()
        self.bot_username = me.username or ""
        self.bot_id = int(me.id)
        self.bot_key = self.bot_username or str(self.bot_id)
        self.bot_key_safe = safe_field(self.bot_key)
        logger.info("[%s] Identity: @%s (%s), db key=%s", self.label, self.bot_username, self.bot_id, self.bot_key_safe)

    def register_handlers(self) -> None:
        @self.client.on(events.NewMessage())
        async def _on_message(event):
            try:
                if self.source_entity is None and event.chat_id == SOURCE_CHANNEL_CHAT_ID:
                    try:
                        self.source_entity = await event.get_chat()
                        logger.info("[%s] Source channel entity captured from live update.", self.label)
                    except Exception as exc:
                        logger.warning("[%s] Could not capture source channel from live update: %s", self.label, exc)
                    return

                await self.handle_message(event)
            except USER_GONE_ERRORS:
                if event.sender_id:
                    await self.remove_user(event.sender_id)
                    logger.info("[%s] Removed blocked/deactivated user %s", self.label, event.sender_id)
            except Exception:
                logger.exception("[%s] Unhandled message error", self.label)

        @self.client.on(events.CallbackQuery())
        async def _on_callback(event):
            try:
                await self.handle_callback(event)
            except Exception:
                logger.exception("[%s] Unhandled callback error", self.label)

    async def startup(self) -> None:
        await self.client.start(bot_token=self.bot_token)
        await self.resolve_identity()

        for attempt in range(5):
            try:
                self.source_entity = await self.client.get_entity(SOURCE_CHANNEL)
                break
            except Exception as exc:
                logger.warning("[%s] Source channel resolve attempt %s/5 failed: %s", self.label, attempt + 1, exc)
                await asyncio.sleep(2 * (attempt + 1))

        self.register_handlers()
        logger.info("[%s] Bot started successfully (@%s).", self.label, self.bot_username)

    async def run(self) -> None:
        await self.client.run_until_disconnected()


# ===== MAIN =====
async def main() -> None:
    if not API_ID or not API_HASH:
        raise RuntimeError("API_ID and API_HASH are required in .env")
    if not BOT_TOKEN_1 or not BOT_TOKEN_2:
        raise RuntimeError("BOT_TOKEN_1 and BOT_TOKEN_2 are required in .env")

    await init_mongo()

    bot1 = PromoBot("bot1", BOT_TOKEN_1, MESSAGE_SETS_1, COUNTER_FILE_1, "promo_bot1")
    bot2 = PromoBot("bot2", BOT_TOKEN_2, MESSAGE_SETS_2, COUNTER_FILE_2, "promo_bot2")

    stopping = asyncio.Event()

    def _request_stop() -> None:
        if not stopping.is_set():
            stopping.set()
            asyncio.create_task(_graceful_stop())

    async def _graceful_stop() -> None:
        logger.info("Shutdown signal received.")
        await asyncio.gather(bot1.client.disconnect(), bot2.client.disconnect(), return_exceptions=True)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except (NotImplementedError, RuntimeError):
            pass  # e.g. Windows, which lacks add_signal_handler support

    await asyncio.gather(bot1.startup(), bot2.startup())

    logger.info("Both promo bots running...")

    try:
        await asyncio.gather(bot1.run(), bot2.run())
    finally:
        if mongo_client:
            mongo_client.close()


if __name__ == "__main__":
    asyncio.run(main())
