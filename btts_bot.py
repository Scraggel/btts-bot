"""
Telegram bot: commands and schedule only. The models live in o25_analysis.py and btts_analysis.py,
the bet tracker in bet_tracker.py and the website in website.py.

  /o25 [day]     Over 2.5 picks for one day (default today), this season's games only
  /o25lb [day]   Extra picks that only qualify with last season's games included
  /scan          Both reports for today and the next few days, same as the scheduled messages
  /btts [day]    Top 10 English matches by BTTS record (default today)
  /btts week     The same for today to Sunday
  /help          Command list

Bet tracker, for the owner only:
  /bet cambridge 1.75 10 s4   Log a bet: match, odds, pounds, signals
  /pnl [s4] [dec]             Profit and loss, optionally by signal or month
  /bets                       Open bets and the last 10 settled
  /won 12, /lost 12, /void 12 Enter or correct a result (several numbers at once is fine)
  /delete 12                  Remove a bet
  /export                     Every bet as a spreadsheet file

Website, for the owner only:
  /publish                    Same as /scan, and also puts it on the website. For days with early
                              kick-offs. Scheduled scans go on by themselves
  /backfill                   Copy settled bets from before the first saved scan into its P&L
"""

import asyncio
import logging
import os
import sys
from datetime import time
from functools import partial

from dotenv import load_dotenv
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes, filters

import bet_tracker as tracker
import btts_analysis as btts
import o25_analysis as o25
import website

load_dotenv()
BOT_TOKEN = os.getenv("BTTS_BOT_TOKEN", "")
CHAT_ID = os.getenv("BTTS_CHAT_ID", "")
OWNER_ID = os.getenv("BTTS_OWNER_ID") or CHAT_ID    # only needed if CHAT_ID is a group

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

/scan is sent automatically on Tuesday 14:00 and Friday 18:00.

<b>Bet tracker</b>
<code>/bet cambridge 1.75 10 s4</code>: log match, odds, pounds, signals. For an old bet, add its date and result: <code>14-11-2026 won</code>
/pnl: profit in pounds and at level stakes (1 unit a bet). Add a signal or month: <code>/pnl s4 dec</code>
/bets: open bets and the last 10 settled
<code>/won 12</code>, <code>/lost 12</code> or <code>/void 12</code>: enter a result
<code>/delete 12</code>: remove a bet
/export: every bet as a spreadsheet file

<b>Website</b>
/publish: same as /scan, and also puts it on the website. Use it before early kick-offs
/backfill: add your settled bets from before the first saved scan to its P&amp;L, without stakes. <code>/backfill undo</code> removes them"""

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


def tracker_command(action):
    """A handler that passes the text after the command to a tracker function. Owner only."""
    async def handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if str(update.effective_user.id) != OWNER_ID:
            await update.effective_message.reply_text(
                f"🔒 Only the owner can use this. Your Telegram ID is {update.effective_user.id}.")
            return
        try:
            result = await asyncio.to_thread(action, " ".join(context.args or []))
        except tracker.BetError as error:
            result = f"❌ {error}"
        except Exception as error:
            log.exception("Tracker command failed")
            result = f"❌ That didn't work ({type(error).__name__}). Check /bets before retrying."
        if isinstance(result, bytes):
            await update.effective_message.reply_document(result, filename="bets.csv")
        else:
            await send(context, update.effective_chat.id, result)
    return handler


def publish(_: str = "") -> str:
    """Update the website's results, scan now, save it there and return both reports."""
    website.update_results()
    window = o25.scan_window()
    standard, extras = o25.scan(*window), o25.scan(*window, True)
    if not standard.fixtures:
        return "No fixtures are listed yet, so nothing was published."
    website.save_scan(*window, standard, extras)
    return "\n\n".join([o25.format_scan(standard, *window), o25.format_scan(extras, *window, True),
                        "🌐 This scan is now on the website."])


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.effective_message.reply_text(HELP, parse_mode="HTML")


async def scheduled_scan(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Update the website's P&L, then the same as /scan, with retries if there is no data yet."""
    try:
        await asyncio.to_thread(website.update_results)
    except Exception:                  # the next scan will try these results again
        log.exception("Could not update the website results")
    window = o25.scan_window()
    texts = ["❌ The scheduled scan could not get the data. Try /scan later."]
    for attempt in range(1, ATTEMPTS + 1):
        try:
            standard = await asyncio.to_thread(o25.scan, *window)
            extras = await asyncio.to_thread(o25.scan, *window, True)
            texts = [o25.format_scan(standard, *window), o25.format_scan(extras, *window, True)]
            if standard.fixtures:
                try:
                    await asyncio.to_thread(website.save_scan, *window, standard, extras)
                except Exception:      # the Telegram messages still go out
                    log.exception("Could not save the scan for the website")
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
    # New messages only: editing an old /bet message must not log it a second time.
    for name, action in {
        "bet": tracker.add_bet, "pnl": tracker.pnl, "bets": tracker.list_bets,
        "won": partial(tracker.settle, "won"), "lost": partial(tracker.settle, "lost"),
        "void": partial(tracker.settle, "void"), "delete": tracker.delete_bet,
        "export": tracker.export_csv,
        "publish": publish, "backfill": website.backfill,
    }.items():
        app.add_handler(CommandHandler(name, tracker_command(action), filters.UpdateType.MESSAGE))
    for day, at in SCHEDULE:
        app.job_queue.run_daily(scheduled_scan, time=at, days=(day,))
    website.start(BOT_TOKEN)
    log.info("Bot started")
    app.run_polling()


if __name__ == "__main__":
    main()