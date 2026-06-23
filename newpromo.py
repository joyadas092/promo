import os
import json

from telethon import TelegramClient, events
from dotenv import load_dotenv

# ---------------- ENV ----------------

load_dotenv()

API_ID = int(os.getenv("API_ID"))
API_HASH = os.getenv("API_HASH")
BOT_TOKEN = os.getenv("BOT_TOKEN")

# ---------------- CONFIG ----------------

# Use channel username if possible
SOURCE_CHANNEL = 3925843831

# Message sets
MESSAGE_SETS = {
    1: 2,
    2: 3,
    3: 4,
    4: 5,
}

COUNTER_FILE = "counter.json"

# ---------------- CLIENT ----------------

# Creates promo_bot.session automatically
bot = TelegramClient(
    "promo_bot",
    API_ID,
    API_HASH
)

source_entity = None

# ---------------- COUNTER ----------------

def get_next_set():
    """
    Rotation:
    1 -> 2 -> 3 -> 4 -> 1 ...
    """

    if not os.path.exists(COUNTER_FILE):
        current = 1
    else:
        try:
            with open(COUNTER_FILE, "r") as f:
                current = json.load(f).get("current", 1)
        except Exception:
            current = 1

    next_value = current + 1

    if next_value > len(MESSAGE_SETS):
        next_value = 1

    with open(COUNTER_FILE, "w") as f:
        json.dump({"current": next_value}, f)

    return current

# ---------------- STARTUP ----------------

async def startup():
    global source_entity

    await bot.start(bot_token=BOT_TOKEN)

    # Resolve channel once
    source_entity = await bot.get_entity(SOURCE_CHANNEL)

    print("Source channel resolved.")
    print("Bot started successfully.")

# ---------------- HANDLER ----------------

@bot.on(events.NewMessage())
async def handler(event):

    if not event.is_private:
        return

    text = (event.raw_text or "").strip()

    print("Received:", repr(text))

    # Delete unwanted messages
    if (
        "Livegram" in text
        or "You cannot forward someone" in text
    ):
        try:
            await event.delete()
            print("Deleted unwanted message")
        except Exception as e:
            print("Delete error:", e)

        return

    # Ignore other bots
    if event.sender and getattr(event.sender, "bot", False):
        return

    # ---------------- /start ----------------

    if text.startswith("/start"):

        parts = text.split(maxsplit=1)

        # Deep links:
        # t.me/yourbot?start=1
        # t.me/yourbot?start=2
        # t.me/yourbot?start=3
        # t.me/yourbot?start=4

        if len(parts) > 1:

            arg = parts[1].strip()

            if arg.isdigit():

                set_no = int(arg)

                if set_no in MESSAGE_SETS:

                    await bot.forward_messages(
                        event.chat_id,
                        MESSAGE_SETS[set_no],
                        source_entity
                    )

                    print(
                        f"Sent set {set_no} to {event.chat_id}"
                    )

                    return

        # Normal /start => rotate
        set_no = get_next_set()

        await bot.forward_messages(
            event.chat_id,
            MESSAGE_SETS[set_no],
            source_entity
        )

        print(
            f"Sent rotating set {set_no} to {event.chat_id}"
        )

        return

    # ---------------- ALL OTHER MESSAGES ----------------

    set_no = get_next_set()

    await bot.forward_messages(
        event.chat_id,
        MESSAGE_SETS[set_no],
        source_entity
    )

    print(
        f"Sent rotating set {set_no} to {event.chat_id}"
    )

# ---------------- MAIN ----------------

async def main():
    await startup()

    print("Telethon promo bot running...")

    await bot.run_until_disconnected()

with bot:
    bot.loop.run_until_complete(main())