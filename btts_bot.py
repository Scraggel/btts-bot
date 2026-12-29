"""
Telegram bot: commands and schedule only. The models live in o25_analysis.py and btts_analysis.py.

  /o25 [day]     Over 2.5 picks for one day (default today), this season's games only
  /o25lb [day]   Extra picks that only qualify with last season's games included
  /scan          Both reports for today and the next few days, same as the scheduled messages
  /btts [day]    Top 10 English matches by BTTS record (default today)
  /btts week     The same for today to Sunday
  /help          Command list
"""

import asyncio
import logging
import os
import sys
from datetime import time

from dotenv import load_dotenv
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

import btts_analysis as btts
import o25_analysis as o25

load_dotenv()
BOT_TOKEN = os.getenv("BTTS_BOT_TOKEN", "")
CHAT_ID = os.getenv("BTTS_CHAT_ID", "")

# (day, London time). Day numbers are python-telegram-bot v20+: 0 = Sunday, 2 = Tuesday, 5 = Friday.
SCHEDULE = [(2, time(14, 0, tzinfo=o25.LONDON)), (5, time(18, 0, tzinfo=o25.LONDON))]
ATTEMPTS = 3
RETRY_MINUTES = 15
MAX_MESSAGE = 4096

HELP = f"""<b>Commands</b>

/o25: Over 2.5 picks for today
/o25lb: extra picks for today that need last season's games
/scan: both reports for today and the next {o25.SCAN_DAYS_AHEAD} days
/btts: today's top 10 English matches by BTTS record (🥇 high conviction)
/btts week: the same for today to Sunday

Add a day to /o25, /o25lb or /btts: <code>tomorrow</code>, <code>saturday</code>, <code>2027-01-02</code> or <code>02-01-2027</code>

<b>Over 2.5 signals</b>
S1 Leaky Home: home side concedes a lot
S2 Strong Away: away side scores a lot, home side concedes
S3 BTTS Form: both teams' games usually see both score
S4 Home Form: both teams score often and the home side is winning points (on trial)

/scan is sent automatically on Tuesday 14:00 and Friday 18:00."""

logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)  # its INFO lines include the bot token
log = logging.getLogger("bot")


def split_message(text: str) -> list[str]:
    """Split between matches so that each part fits in one Telegram message."""
    parts = [""]
    for block in text.split("\n\n"):
        joined = f"{parts[-1]}\n\n{block}" if parts[-1] else block
        if len(joined) <= MAX_MESSAGE:
            parts[-1] = joined
        else:
            parts.append(block)
    return parts


async def send(context, chat_id, text: str) -> None:
    for part in split_message(text):
        await context.bot.send_message(chat_id, part, parse_mode="HTML")


def o25_report(start, end, lookback=False) -> str:
    return o25.format_scan(o25.scan(start, end, lookback), start, end, lookback)


def btts_report(start, end) -> str:
    return btts.format_scan(btts.scan(start, end), start, end)


async def reply_with(update, context, report, *args) -> None:
    """Run a report in the background so the bot stays responsive, then send it."""
    await update.effective_message.reply_text("⏳ Checking fixtures...")
    try:
        text = await asyncio.to_thread(report, *args)
    except Exception as error:
        log.exception("Report failed")
        text = f"❌ Could not get the data ({type(error).__name__}). Try again in a few minutes."
    await send(context, update.effective_chat.id, text)


async def day_from(update, context):
    """The day the user asked for, or None after telling them it wasn't understood."""
    try:
        return o25.parse_day(" ".join(context.args or []))
    except ValueError as error:
        await update.effective_message.reply_text(
            f"❌ {error}. Try tomorrow, saturday, 2027-01-02 or 02-01-2027.")


async def cmd_o25(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if day := await day_from(update, context):
        await reply_with(update, context, o25_report, day, day)


async def cmd_o25lb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if day := await day_from(update, context):
        await reply_with(update, context, o25_report, day, day, True)


async def cmd_btts(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if [arg.lower() for arg in context.args or []] == ["week"]:
        await reply_with(update, context, btts_report, *btts.week_window())
    elif day := await day_from(update, context):
        await reply_with(update, context, btts_report, day, day)


async def cmd_scan(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    window = o25.scan_window()
    await reply_with(update, context, o25_report, *window)
    await reply_with(update, context, o25_report, *window, True)


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.effective_message.reply_text(HELP, parse_mode="HTML")


async def scheduled_scan(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Same as /scan. Retries if the download fails or no fixtures are listed yet."""
    window = o25.scan_window()
    texts = ["❌ The scheduled scan could not get the data. Try /scan later."]
    for attempt in range(1, ATTEMPTS + 1):
        try:
            standard = await asyncio.to_thread(o25.scan, *window)
            extras = await asyncio.to_thread(o25.scan, *window, True)
            texts = [o25.format_scan(standard, *window), o25.format_scan(extras, *window, True)]
            if standard.fixtures:
                break
        except Exception:
            log.exception("Scheduled scan attempt %s failed", attempt)
        if attempt < ATTEMPTS:
            await asyncio.sleep(RETRY_MINUTES * 60)
    for text in texts:
        await send(context, CHAT_ID, text)


def main() -> None:
    if not BOT_TOKEN or not CHAT_ID:
        sys.exit("Set BTTS_BOT_TOKEN and BTTS_CHAT_ID first.")
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("o25", cmd_o25))
    app.add_handler(CommandHandler("o25lb", cmd_o25lb))
    app.add_handler(CommandHandler("scan", cmd_scan))
    app.add_handler(CommandHandler("btts", cmd_btts))
    app.add_handler(CommandHandler(["help", "start"], cmd_help))
    for day, at in SCHEDULE:
        app.job_queue.run_daily(scheduled_scan, time=at, days=(day,))
    log.info("Bot started")
    app.run_polling()


if __name__ == "__main__":
    main()