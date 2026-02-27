from __future__ import annotations

from telegram import Bot


async def send_telegram_message(bot_token: str, chat_id: str, text: str) -> None:
    bot = Bot(token=bot_token)
    await bot.send_message(
        chat_id=chat_id,
        text=text,
        parse_mode="Markdown",
        disable_web_page_preview=True,
    )
