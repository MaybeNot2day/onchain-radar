import asyncio
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.alerting.telegram_bot import send_telegram_message
from src.utils.config import load_config


async def _main() -> None:
    config = load_config()
    token = config["env"].get("TELEGRAM_BOT_TOKEN", "")
    chat_id = config["env"].get("TELEGRAM_CHAT_ID", "")
    if not token or not chat_id:
        raise SystemExit("TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID is missing in .env")
    await send_telegram_message(token, chat_id, "On-Chain Radar Telegram test message")
    print("Telegram message sent")


if __name__ == "__main__":
    asyncio.run(_main())
