"""
Bet tracker: stores the bets you log and reports profit and loss. You enter every result yourself.

A bet records the match as you typed it, market, odds taken, pounds staked and the signals behind
it. The unit size is saved with each bet, so changing it later does not rewrite old results.

Bets live in one SQLite file. On Railway it must sit on a volume, or every deploy would erase it.
"""

import csv
import io
import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import date
from html import escape
from pathlib import Path

from o25_analysis import day_label, parse_day, today

SIGNALS = ("S1", "S2", "S3", "S4", "GOLD", "NONE")
MARKETS = {"o2.5": "Over 2.5", "btts": "BTTS"}
RESULTS = ("won", "lost", "void")
DEFAULT_UNIT = 1000        # pence

BET_HELP = ("Use: <code>/bet match odds stake signals</code>\n"
            "For example <code>/bet cambridge 1.75 10 s4</code>\n"
            "Signals: s1, s2, s3, s4, gold or none. Gold is logged as BTTS and the rest as over "
            "2.5, unless you add <code>btts</code> or <code>o2.5</code>.\n"
            "For an old bet, add its date and result: "
            "<code>/bet cambridge 1.75 10 s2 14-11-2026 won</code>")


class BetError(ValueError):
    """A problem to show the user as it is."""


# ── Storage ──────────────────────────────────────────────────────────────────

def db_path() -> Path:
    volume = os.getenv("RAILWAY_VOLUME_MOUNT_PATH")
    on_railway = os.getenv("RAILWAY_PROJECT_ID") or os.getenv("RAILWAY_ENVIRONMENT_NAME")
    if on_railway and not volume:
        raise BetError("Railway has no volume attached, so bets would be lost on the next deploy. "
                       "Add a volume to this service, then try again.")
    return Path(volume or Path(__file__).parent) / "bets.db"


@contextmanager
def database():
    db = sqlite3.connect(db_path(), timeout=10)
    db.row_factory = sqlite3.Row
    try:
        db.execute("""CREATE TABLE IF NOT EXISTS tracked_bets (
            id INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT NOT NULL, match TEXT NOT NULL,
            market TEXT NOT NULL, signals TEXT NOT NULL, odds REAL NOT NULL,
            stake INTEGER NOT NULL, unit INTEGER NOT NULL, result TEXT)""")
        db.execute("CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value INTEGER)")
        with db:               # commit, or roll back on an error
            yield db
    finally:
        db.close()


def profit(bet) -> int:
    """Pence won or lost. Open and void bets are 0."""
    if bet["result"] == "won":
        return round(bet["stake"] * (bet["odds"] - 1))
    return -bet["stake"] if bet["result"] == "lost" else 0


def pounds(pence: int, sign: bool = False) -> str:
    mark = "-" if pence < 0 else "+" if sign and pence else ""
    return f"{mark}£{abs(pence) / 100:,.2f}"


def current_unit(db) -> int:
    row = db.execute("SELECT value FROM settings WHERE name = 'unit'").fetchone()
    return row["value"] if row else DEFAULT_UNIT


def set_unit(text: str) -> str:
    with database() as db:
        if text:
            db.execute("INSERT OR REPLACE INTO settings VALUES ('unit', ?)", (to_pence(text),))
        return f"1 unit = {pounds(current_unit(db))}" + (" for new bets" if text else "")


# ── Reading a bet ────────────────────────────────────────────────────────────

def to_pence(text: str) -> int:
    match = re.fullmatch(r"£?(\d{1,6}(?:\.\d{1,2})?)", text)
    pence = round(float(match[1]) * 100) if match else 0
    if not pence:
        raise BetError(f"'{escape(text)}' is not an amount in pounds.")
    return pence


def parse_bet(text: str) -> dict:
    """'cambridge 1.75 10 s4' as its parts. Odds come before the stake, unless the stake has a £."""
    text = re.sub(r"\b(?:over|o)\s*2\.5\b", "o2.5", text.replace(",", " "), flags=re.I)
    signals, numbers, match, market, stake = [], [], [], None, None
    day, result = today(), None
    for word in text.split():
        if word.upper() in SIGNALS:
            signals.append(word.upper())
        elif word.lower() in MARKETS:
            market = word.lower()
        elif word.lower() in RESULTS:
            result = word.lower()
        elif re.fullmatch(r"\d+[-/]\d+[-/]\d+", word):
            try:
                day = parse_day(word)
            except ValueError:
                raise BetError(f"'{word}' is not a date I can read. Use 14-11-2026.") from None
        elif word.startswith("£"):
            stake = word
        elif re.fullmatch(r"\d+(\.\d+)?", word):
            numbers.append(word)
        else:
            match.append(word)
    if stake is None and len(numbers) == 2:
        stake = numbers.pop()
    if not match or not signals or stake is None or len(numbers) != 1:
        raise BetError(BET_HELP)
    signals = sorted(set(signals), key=SIGNALS.index)
    if "NONE" in signals and len(signals) > 1:
        raise BetError("Use either none or the signals, not both.")
    odds = float(numbers[0])
    if not 1 < odds <= 100:
        raise BetError(f"Odds of {odds:g} don't look right. Put the odds before the stake.")
    name = " ".join(match)
    return {"match": name.title() if name.islower() else name, "odds": odds,
            "stake": to_pence(stake), "signals": "+".join(signals), "day": day.isoformat(),
            "result": result,
            "market": market or ("btts" if signals == ["GOLD"] else "o2.5")}


# ── Commands ─────────────────────────────────────────────────────────────────

def describe(bet) -> str:
    signals = "+".join(s.title() if len(s) > 2 else s for s in bet["signals"].split("+"))
    return (f"#{bet['id']} <b>{escape(bet['match'])}</b>, "
            f"{day_label(date.fromisoformat(bet['day']))} {bet['day'][:4]}\n"
            f"{MARKETS[bet['market']]} at {bet['odds']:.2f} · "
            f"{pounds(bet['stake'])} ({bet['stake'] / bet['unit']:.2f}u) · {signals}")


def outcome(bet) -> str:
    icon = {"won": "✅", "lost": "❌", "void": "➖"}[bet["result"]]
    return f"{icon} {bet['result'].title()}: {pounds(profit(bet), sign=True)}"


def add_bet(text: str) -> str:
    bet = parse_bet(text)
    with database() as db:
        bet["unit"] = current_unit(db)
        bet_id = db.execute(f"INSERT INTO tracked_bets ({', '.join(bet)}) "
                            f"VALUES (:{', :'.join(bet)})", bet).lastrowid
        saved = get_bet(db, str(bet_id))
    if saved["result"]:
        return f"📝 Bet saved\n{describe(saved)}\n{outcome(saved)}"
    returns = saved["stake"] + round(saved["stake"] * (saved["odds"] - 1))
    return (f"📝 Bet saved\n{describe(saved)}\nReturns {pounds(returns)}\n"
            f"After full time: <code>/won {bet_id}</code> or <code>/lost {bet_id}</code>")


def get_bet(db, text: str):
    number = text.lstrip("#")
    bet = (db.execute("SELECT * FROM tracked_bets WHERE id = ?", (int(number),)).fetchone()
           if re.fullmatch(r"[0-9]{1,9}", number) else None)
    if bet is None:
        raise BetError(f"There is no bet '{escape(text)}'. /bets shows the numbers.")
    return bet


def delete_bet(text: str) -> str:
    with database() as db:
        bet = get_bet(db, text)
        db.execute("DELETE FROM tracked_bets WHERE id = ?", (bet["id"],))
    return f"🗑 Deleted\n{describe(bet)}"


def settle(result: str, text: str) -> str:
    """Record a result for one or more bets. Doing it again corrects an earlier one."""
    if not text.split():
        raise BetError(f"Add the bet number: <code>/{result} 12</code>. /bets shows the numbers.")
    with database() as db:
        done = []
        for number in dict.fromkeys(text.replace(",", " ").split()):
            bet = get_bet(db, number)
            db.execute("UPDATE tracked_bets SET result = ? WHERE id = ?", (result, bet["id"]))
            bet = get_bet(db, number)
            done.append(f"{outcome(bet)}\n{describe(bet)}")
    return "\n\n".join(done)


def totals(bets) -> str:
    """One line for a group of settled bets. Void bets are left out of everything."""
    bets = [b for b in bets if b["result"] in ("won", "lost")]
    if not bets:
        return "no settled bets"
    money, staked = sum(map(profit, bets)), sum(b["stake"] for b in bets)
    units = sum(profit(b) / b["unit"] for b in bets)
    won = sum(b["result"] == "won" for b in bets)
    return (f"<b>{pounds(money, sign=True)}</b> ({units:+.2f}u) · {won}/{len(bets)} won · "
            f"{money / staked:+.1%} on {pounds(staked)}")


def parse_month(word: str) -> str | None:
    """'dec' or '2026-12' as '2026-12'. A name means the most recent one."""
    if re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", word):
        return word
    for month in range(1, 13):
        if len(word) >= 3 and date(2000, month, 1).strftime("%B").lower().startswith(word):
            year = today().year - (month > today().month)
            return f"{year}-{month:02d}"
    return None


def pnl(text: str = "") -> str:
    """Profit and loss, optionally for signals, a market and a month (by the bet's date)."""
    signals, market, month = [], None, None
    for word in text.lower().split():
        if word.upper() in SIGNALS:
            signals.append(word.upper())
        elif word in MARKETS:
            market = word
        elif found := parse_month(word):
            month = found
        else:
            raise BetError(f"I don't recognise '{escape(word)}'. Try <code>/pnl</code>, "
                           "<code>/pnl s4</code>, <code>/pnl dec</code> or <code>/pnl s4 dec</code>")
    with database() as db:
        bets = db.execute("SELECT * FROM tracked_bets ORDER BY day, id").fetchall()
    bets = [b for b in bets if (not signals or set(signals) & set(b["signals"].split("+")))
            and (not market or b["market"] == market)
            and (not month or b["day"].startswith(month))]
    names = signals + ([MARKETS[market]] if market else []) + ([month] if month else [])
    title = f"💷 Profit and loss{': ' + ', '.join(names) if names else ''}"
    blocks = [f"<b>{title}</b>\n{totals(bets)}"]

    if not signals:
        lines = []
        for signal in SIGNALS:
            group = [b for b in bets if signal in b["signals"].split("+")]
            if group:
                lines.append(f"{signal.title()}: {totals(group)}")
        if lines:
            blocks.append("<b>By signal</b>\n" + "\n".join(lines))
        if any("+" in b["signals"] for b in bets):
            blocks[-1] += "\nA bet with two signals counts under both."
    if not month:
        months = sorted({b["day"][:7] for b in bets if b["result"] in ("won", "lost")})
        if len(months) > 1:
            blocks.append("<b>By month</b>\n" + "\n".join(
                f"{m}: {totals([b for b in bets if b['day'].startswith(m)])}"
                for m in months[-12:]))
    if waiting := [b for b in bets if b["result"] is None]:
        blocks.append(f"{len(waiting)} open, {pounds(sum(b['stake'] for b in waiting))} staked")
    return "\n\n".join(blocks)


def list_bets(_: str = "") -> str:
    with database() as db:
        waiting = db.execute("SELECT * FROM tracked_bets WHERE result IS NULL "
                             "ORDER BY day, id").fetchall()
        done = db.execute("SELECT * FROM tracked_bets WHERE result IS NOT NULL "
                          "ORDER BY day DESC, id DESC LIMIT 10").fetchall()
    if not waiting and not done:
        return f"No bets yet.\n{BET_HELP}"
    blocks = ["<b>Open bets</b>" if waiting else "<b>No open bets</b>", *map(describe, waiting)]
    if done:
        blocks.append("<b>Last 10 settled</b>")
        blocks += [f"{outcome(bet)}\n{describe(bet)}" for bet in done]
    return "\n\n".join(blocks)


def export_csv(_: str = "") -> bytes:
    with database() as db:
        bets = db.execute("SELECT * FROM tracked_bets ORDER BY day, id").fetchall()
    out = io.StringIO()
    sheet = csv.writer(out)
    sheet.writerow(["id", "date", "match", "market", "signals", "odds", "stake £", "unit £",
                    "result", "profit £", "profit units"])
    for b in bets:
        money = ["", ""]
        if b["result"]:
            money = [f"{profit(b) / 100:.2f}", f"{profit(b) / b['unit']:.2f}"]
        sheet.writerow([b["id"], b["day"], b["match"], MARKETS[b["market"]], b["signals"],
                        b["odds"], f"{b['stake'] / 100:.2f}", f"{b['unit'] / 100:.2f}",
                        b["result"] or "open", *money])
    return out.getvalue().encode("utf-8-sig")
