import os
import asyncio
from typing import Union
import time
from collections import deque, defaultdict

from telethon import TelegramClient, events
from telethon.utils import get_peer_id
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.errors import FloodWaitError, ChannelPrivateError

try:
    # Optional .env support if python-dotenv is installed
    from dotenv import load_dotenv  # type: ignore
    load_dotenv()
except Exception:
    pass


def read_int(var_name: str) -> Union[int, None]:
    value = os.getenv(var_name, "").strip()
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        return None


API_ID = read_int("TG_API_ID")
API_HASH = os.getenv("TG_API_HASH", "").strip() or None

# Source channel to listen: can be @username, channel URL, or numeric ID
SOURCE_CHANNEL = os.getenv("TG_SOURCE", "").strip() or None

# Destination where to send the word "пост": can be @username, channel URL, or numeric ID
DESTINATION_CHANNEL = os.getenv("TG_DEST", "").strip() or None

# Optional: multiple pairs in format "src1->dst1,src2->dst2"
PAIRS_RAW = os.getenv("TG_PAIRS", "").strip() or None

# Optional: rate limit per destination per minute
RATE_PER_MIN = read_int("TG_RATE_PER_MIN") or 30

# Optional: try to auto-join public source channels
AUTO_JOIN = os.getenv("TG_AUTO_JOIN", "true").strip().lower() in {"1", "true", "yes", "y"}

# Optional: client/device metadata to look like a normal device
DEVICE_MODEL = os.getenv("TG_DEVICE_MODEL", "PC").strip() or "PC"
SYSTEM_VERSION = os.getenv("TG_SYSTEM_VERSION", "Windows 10").strip() or "Windows 10"
APP_VERSION = os.getenv("TG_APP_VERSION", "1.0").strip() or "1.0"
LANG_CODE = os.getenv("TG_LANG_CODE", "ru").strip() or "ru"
SYSTEM_LANG_CODE = os.getenv("TG_SYSTEM_LANG_CODE", "ru-RU").strip() or "ru-RU"


def require_env() -> None:
    if API_ID is None or not API_HASH:
        missing: list[str] = []
        if API_ID is None:
            missing.append("TG_API_ID")
        if not API_HASH:
            missing.append("TG_API_HASH")
        raise SystemExit(
            "Missing required environment variables: " + ", ".join(missing)
        )

    # Either TG_PAIRS or (TG_SOURCE and TG_DEST) must be provided
    has_pairs = bool(PAIRS_RAW)
    has_single = bool(SOURCE_CHANNEL and DESTINATION_CHANNEL)
    if not (has_pairs or has_single):
        raise SystemExit(
            "Configure either TG_PAIRS or both TG_SOURCE and TG_DEST.\n"
            "Examples:\n"
            "  TG_PAIRS=@src1->@dst1,@src2->-1001234567890\n"
            "  TG_SOURCE=@someone_channel\n  TG_DEST=@my_channel\n"
        )


def parse_pairs() -> list[tuple[str, str]]:
    if PAIRS_RAW:
        items = [p.strip() for p in PAIRS_RAW.split(",") if p.strip()]
        pairs: list[tuple[str, str]] = []
        for item in items:
            if "->" not in item:
                continue
            src, dst = item.split("->", 1)
            src = src.strip()
            dst = dst.strip()
            if src and dst:
                pairs.append((src, dst))
        if pairs:
            return pairs
    if SOURCE_CHANNEL and DESTINATION_CHANNEL:
        return [(SOURCE_CHANNEL, DESTINATION_CHANNEL)]
    return []


async def main() -> None:
    require_env()

    session_name = os.getenv("TG_SESSION_NAME", "anon")
    client = TelegramClient(
        session_name,
        API_ID,
        API_HASH,
        device_model=DEVICE_MODEL,
        system_version=SYSTEM_VERSION,
        app_version=APP_VERSION,
        lang_code=LANG_CODE,
        system_lang_code=SYSTEM_LANG_CODE,
        connection_retries=5,
        flood_sleep_threshold=120,
        request_retries=5,
    )  # uses anon.session by default

    await client.start()

    pairs = parse_pairs()
    if not pairs:
        raise SystemExit("No valid source→destination pairs configured.")

    # Resolve entities for all pairs first
    resolved_pairs: list[tuple[object, object, str, str]] = []
    for src, dst in pairs:
        src_entity = await client.get_entity(src)
        dst_entity = await client.get_entity(dst)
        print("Resolved:", src, "->", dst, "| src_peer=", get_peer_id(src_entity), "dst_peer=", get_peer_id(dst_entity))

        if AUTO_JOIN:
            try:
                # Attempt to join public channels if not already a participant
                await client(JoinChannelRequest(src_entity))
                print("Joined source:", src)
            except ChannelPrivateError:
                print("Source is private or requires invite:", src)
            except FloodWaitError as e:
                print(f"Flood wait while joining {src}: wait {e.seconds}s")
            except Exception:
                # Ignore other join failures (already a participant, etc.)
                pass
        resolved_pairs.append((src_entity, dst_entity, src, dst))

    # Simple per-destination sliding-window rate limiter
    send_history: dict[int, deque[float]] = defaultdict(deque)

    # Register a handler per source that posts to its mapped destination
    for src_entity, dst_entity, src_label, dst_label in resolved_pairs:
        dst_peer_id = int(get_peer_id(dst_entity))

        @client.on(events.NewMessage(chats=src_entity))
        async def _make_handler(event: events.NewMessage.Event, _dst=dst_entity, _dst_peer_id=dst_peer_id, _src_label=src_label, _dst_label=dst_label):
            print(f"New message in {_src_label}: id={getattr(event.message, 'id', '?')}")
            now = time.monotonic()
            history = send_history[_dst_peer_id]
            # Drop timestamps older than 60s
            while history and now - history[0] > 60.0:
                history.popleft()
            if len(history) >= RATE_PER_MIN:
                # Sleep until the earliest timestamp exits the 60s window
                sleep_for = 60.0 - (now - history[0]) + 0.05
                await asyncio.sleep(max(0.0, sleep_for))
                # Clean again after sleep
                now = time.monotonic()
                while history and now - history[0] > 60.0:
                    history.popleft()
            history.append(time.monotonic())
            try:
                await client.send_message(_dst, "пост")
                print(f"Sent 'пост' -> {_dst_label}")
            except Exception as e:
                print(f"Failed to send to {_dst_label}: {e}")

        print("Pair:", src_label, "->", dst_label)

    print("Listening. Press Ctrl+C to stop.")
    print(f"Rate limit per destination: {RATE_PER_MIN}/min")

    await client.run_until_disconnected()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

