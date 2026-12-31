"""
Website: a password-protected, read-only site with scans, the BTTS top 10, P&L and signals.

The bot saves each scheduled scan and looks up earlier results just before it. Visits only read what
is saved, except on the BTTS tab: its buttons run the same list as /btts, and the answer is kept in
memory for an hour so that repeat visits don't download again. Scans and scores live in scans.db on the
same volume as the bets. The bet tracker is never shown here, except for bets from before the first
saved scan that the owner copies over with /backfill. Those are copied without the stake.

P&L is 1 unit on over 2.5 for each pick, at the odds when it was first scanned. A match picked by
two scans counts once. Picks that had already kicked off or had no price are left out. Every saved
pick keeps its league. Bets copied with /backfill have none.

Set SITE_PASSWORD to turn the site on. Changing it signs everyone out.
"""

import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import sys
import time
from contextlib import closing
from datetime import date, datetime, timedelta
from html import escape
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from urllib.parse import parse_qs, urlsplit

import btts_analysis as btts
from bet_tracker import database, db_path
from o25_analysis import LEAGUES, LONDON, SIGNALS, day_label, has_started, load_results, today

log = logging.getLogger("website")

SIGNED_IN_DAYS = 90
MAX_WRONG, WRONG_WINDOW = 20, 300    # wrong passwords allowed, across all visitors, per 300 seconds
VOID_AFTER = 10                      # days without a result before a pick counts as postponed
BTTS_KEEP, BTTS_RETRY = 3600, 300    # seconds to reuse a BTTS list: complete, or with gaps
CODES = {name: code for code, name in LEAGUES.items()}
SIGNAL_NOTES = {
    "S1": ("The home team let in a lot of goals at home.",
           "Looks for home teams who have been conceding regularly in their recent home games. Other "
           "signs must back this up, such as their home games and the away team's away games often "
           "finishing with 3 or more goals."),
    "S2": ("The away team score plenty and the home team concede plenty.",
           "Looks for away teams who have been scoring well in their recent away games, with most of "
           "those games going over 2.5. They must be facing a home team who have been conceding "
           "regularly at home."),
    "S3": ("Both teams to score (BTTS) has been landing often for these two.",
           "Looks at how often both teams have scored in the home team's recent home games and the "
           "away team's recent away games. As an extra check, the home team can't be strong "
           "favourites."),
    "S4": ("Goals at both ends, and a home team in good form.",
           "Looks at how often both teams have scored in the home team's last 6 home games and the "
           "away team's last 6 away games. As an extra check, the home team must have at least 12 "
           "points from those 6 games (10 in the Championship). This is a new signal, so treat it "
           "with caution."),
}


# ── Saved scans ──────────────────────────────────────────────────────────────

def connect():
    db = sqlite3.connect(db_path().with_name("scans.db"), timeout=10)
    db.execute("CREATE TABLE IF NOT EXISTS scans (day TEXT PRIMARY KEY, data TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS scores (day TEXT, home TEXT, away TEXT, "
               "home_goals INTEGER, away_goals INTEGER, PRIMARY KEY (day, home, away))")
    db.execute("CREATE TABLE IF NOT EXISTS info (name TEXT PRIMARY KEY, value TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS earlier (id INTEGER PRIMARY KEY, day TEXT, match TEXT, "
               "signals TEXT, odds REAL, result TEXT)")
    return closing(db)


def save_scan(start: date, end: date, standard, extras) -> None:
    """Keep one scan per day. A later one updates it, but never loses a pick or its first price."""
    now = datetime.now(LONDON)
    earlier = get_scan(now.date().isoformat())
    first = {}
    if earlier:
        for pick in earlier[1]["picks"] + earlier[1]["extras"]:
            first[match_key(pick)] = {"first_time": pick.get("first_time", earlier[1]["time"]),
                                      "first_odds": pick.get("first_odds") or pick["o25_odds"]}

    def plain(picks):
        picks = [{**pick, "date": pick["date"].isoformat()} for pick in picks]
        return [{**pick, **first.get(match_key(pick), {})} for pick in picks]

    groups = {"picks": plain(standard.picks), "extras": plain(extras.picks)}
    if earlier:                        # for example, a lunchtime match that has left the feed
        listed = {match_key(pick) for picks in groups.values() for pick in picks}
        for name, picks in groups.items():
            picks += [{**pick, **first[match_key(pick)]} for pick in earlier[1][name]
                      if match_key(pick) not in listed]
            picks.sort(key=lambda p: (p["date"], p["kickoff"].zfill(5), p["home"]))
    data = {"time": now.strftime("%H:%M"), "start": start.isoformat(), "end": end.isoformat(),
            "fixtures": max(standard.fixtures, earlier[1]["fixtures"] if earlier else 0), **groups,
            "warnings": list(dict.fromkeys(standard.warnings + extras.warnings))}
    with connect() as db, db:
        db.execute("INSERT OR REPLACE INTO scans VALUES (?, ?)",
                   (now.date().isoformat(), json.dumps(data)))


def list_scans() -> list[tuple[str, dict]]:
    with connect() as db:
        rows = db.execute("SELECT day, data FROM scans ORDER BY day DESC").fetchall()
    return [(day, json.loads(data)) for day, data in rows]


def get_scan(day: str | None = None) -> tuple[str, dict] | None:
    """The scan from one day, or the latest."""
    query = "SELECT day, data FROM scans " + ("WHERE day = ?" if day else "ORDER BY day DESC LIMIT 1")
    with connect() as db:
        row = db.execute(query, (day,) if day else ()).fetchone()
    return (row[0], json.loads(row[1])) if row else None


# ── Results and P&L ──────────────────────────────────────────────────────────

def match_key(pick: dict) -> tuple[str, str, str]:
    return pick["date"], pick["home"], pick["away"]


def get_scores() -> dict:
    with connect() as db:
        return {tuple(row[:3]): tuple(row[3:]) for row in db.execute("SELECT * FROM scores")}


def update_results() -> int:
    """Look up the score of every finished pick that lacks one. Returns how many were found."""
    scores, now, waiting = get_scores(), today(), {}
    for _, scan in list_scans():
        for pick in scan["picks"] + scan["extras"]:
            day = date.fromisoformat(pick["date"])
            if match_key(pick) not in scores and now - timedelta(days=60) <= day <= now:
                waiting.setdefault(CODES[pick["league"]], set()).add(match_key(pick))
    found, failed = [], False
    for code, keys in waiting.items():
        try:
            results, _ = load_results(code)
        except Exception as error:
            print(f"{code}: {error}", file=sys.stderr)
            failed = True
            continue
        days = results["Date"].dt.date.astype(str)
        for key, home, away in zip(zip(days, results["HomeTeam"], results["AwayTeam"]),
                                   results["FTHG"], results["FTAG"]):
            if key in keys:
                found.append((*key, int(home), int(away)))
    with connect() as db, db:
        db.executemany("INSERT OR REPLACE INTO scores VALUES (?, ?, ?, ?, ?)", found)
        if not failed:
            db.execute("INSERT OR REPLACE INTO info VALUES ('results', ?)",
                       (datetime.now(LONDON).strftime("%Y-%m-%d %H:%M"),))
    return len(found)


def status(pick: dict, scores: dict) -> str:
    """won, lost, open or void."""
    if score := scores.get(match_key(pick)):
        return "won" if sum(score) > 2 else "lost"
    late = today() - timedelta(days=VOID_AFTER)
    return "void" if date.fromisoformat(pick["date"]) < late else "open"


def started(day: str, scan: dict, pick: dict) -> bool:
    kickoff = "99:99" if pick["kickoff"] == "TBC" else pick["kickoff"].zfill(5)
    return (pick["date"], kickoff) <= (day, pick.get("first_time", scan["time"]))


def tracked(group: str) -> list[dict]:
    """Each match once, oldest first, with its first price and every signal that picked it."""
    seen = {}
    for day, scan in reversed(list_scans()):
        for pick in scan[group]:
            if started(day, scan, pick):
                continue
            keys = {s["key"] for s in pick["signals"]}
            pick["o25_odds"] = pick.get("first_odds") or pick["o25_odds"]
            if match_key(pick) in seen:
                old = seen[match_key(pick)]
                old["keys"] |= keys
                old["o25_odds"] = old["o25_odds"] or pick["o25_odds"]
            else:
                seen[match_key(pick)] = {**pick, "keys": keys}
    return sorted(seen.values(), key=lambda p: (p["date"], p["kickoff"], p["home"]))


def backfill(text: str = "") -> str:
    """Copy settled over 2.5 bets from before the first saved scan into the P&L, without stakes.

    Running it again replaces the earlier copy, so nothing counts twice. 'undo' removes them.
    """
    if text.strip().lower() not in ("", "undo"):
        return "Use <code>/backfill</code>, or <code>/backfill undo</code> to remove them again."
    if text.strip():
        with connect() as db, db:
            removed = db.execute("DELETE FROM earlier").rowcount
        return f"🗑 Removed {count(removed, 'earlier result')} from the website."
    with database() as db:
        bets = [dict(b) for b in db.execute("SELECT * FROM tracked_bets ORDER BY day, id")]
    scans = list_scans()
    first = scans[-1][0] if scans else (today() + timedelta(days=1)).isoformat()
    copied, skipped = [], []
    for bet in bets:
        keys = [key for key in bet["signals"].split("+") if key in SIGNALS]
        reason = ("not over 2.5" if bet["market"] != "o2.5" else "no S1 to S4 signal" if not keys
                  else "on or after the first saved scan" if bet["day"] >= first
                  else "no result yet" if bet["result"] is None
                  else "void" if bet["result"] == "void" else "")
        name = f"#{bet['id']} {escape(bet['match'])}, {day_label(date.fromisoformat(bet['day']))}"
        if reason:
            skipped.append(f"{name}: {reason}")
        else:
            copied.append((bet["id"], bet["day"], bet["match"], "+".join(keys), bet["odds"],
                           bet["result"]))
    with connect() as db, db:
        db.execute("DELETE FROM earlier")
        db.executemany("INSERT INTO earlier VALUES (?, ?, ?, ?, ?, ?)", copied)
    blocks = [f"🌐 {count(len(copied), 'earlier result')} now on the website's P&amp;L. "
              "Your stakes were not copied."]
    if copied:
        blocks.append("\n".join(f"{'✅' if won == 'won' else '❌'} #{number} {escape(match)}, "
                                f"{day_label(date.fromisoformat(day))}, {keys} at {odds:.2f}"
                                for number, day, match, keys, odds, won in copied))
    if skipped:
        blocks.append("<b>Not copied</b>\n" + "\n".join(skipped))
    return "\n\n".join(blocks)


def earlier_results() -> list[dict]:
    with connect() as db:
        rows = db.execute("SELECT day, match, signals, odds, result FROM earlier").fetchall()
    return [{"date": day, "label": match, "keys": set(keys.split("+")), "o25_odds": odds,
             "status": result} for day, match, keys, odds, result in rows]


def units(pick: dict) -> float:
    return {"won": (pick["o25_odds"] or 1) - 1, "lost": -1}.get(pick["status"], 0)


# ── Pages ────────────────────────────────────────────────────────────────────

# Press Start 2P by the Press Start 2P Project Authors (SIL Open Font License 1.1), cut down to
# English characters and built in here so that the page loads nothing from other sites.
FONT = (
    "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"
)

STYLE = "@font-face{font-family:Arcade;src:url(data:font/woff2;base64," + FONT + """)}
:root{color-scheme:dark;--back:#130d2e;--screen:#1e1748;--panel:#2b2262;--light:#5a4bb0;
--dark:#110b29;--ink:#f1eeff;--soft:#bdb5e6;--violet:#b9a2ff;--pink:#f272c8;--teal:#5cd6d8;
--amber:#f7bd6a;--red:#ff9089}
*{box-sizing:border-box}
body{margin:0;min-height:100vh;display:flex;flex-direction:column;color:var(--ink);
font:16px/1.5 system-ui,sans-serif;background:var(--back)}
.cabinet{flex:1;width:100%;max-width:730px;margin:auto;background:var(--screen);
border:solid var(--pink);border-width:0 5px;box-shadow:inset 5px 0 #7a2f8f,inset -5px 0 #7a2f8f}
header{padding:16px 16px 20px;text-align:center;background:#322a86;border-bottom:5px solid var(--pink);
font:400 1.5rem/1.2 Arcade,monospace;color:#d9f6ff;text-shadow:3px 3px 0 #1a1350}
.lights{display:flex;justify-content:center;gap:7px;margin-bottom:16px}
.lights i{width:34px;height:7px;background:var(--hue)}
nav{display:flex;gap:6px;padding:12px 18px;background:var(--dark)}
main{padding:0 22px 48px}
.card,.row,.box,nav a,button{background:var(--panel);border:2px solid;
border-color:var(--light) var(--dark) var(--dark) var(--light)}
nav a{flex:1 1 auto;padding:10px 3px;color:var(--soft);text-align:center;text-decoration:none;
font-weight:600;font-size:.93rem;border-color:var(--light) #0a0619 #0a0619 var(--light)}
nav a:hover{color:var(--ink)}
nav a[aria-current]{background:var(--teal);color:#0e2440;border-color:#a5eeee #247c8c #247c8c #a5eeee}
a{color:var(--teal)}
:focus-visible{outline:3px solid var(--amber);outline-offset:2px}
.note{border-left:4px solid var(--pink);padding-left:12px;margin:14px 0;color:var(--soft)}
h1{font:400 1.05rem/1.6 Arcade,monospace;color:var(--ink);margin:30px 0 10px}
h2{font:400 .76rem/1.6 Arcade,monospace;color:var(--pink);margin:34px 0 10px}
p{margin:6px 0}
.soft{color:var(--soft);font-size:.92rem}
.card,.row{display:block;padding:14px 16px;margin:10px 0}
.top{display:flex;justify-content:space-between;gap:12px}
.top strong{font-size:1.08rem;overflow-wrap:anywhere}
.odds{font:400 .95rem/1.75 Arcade,monospace;color:var(--amber);white-space:nowrap}
.tag{background:var(--hue);color:#241c33;padding:1px 7px;font-weight:700;font-size:.85rem;
margin-right:7px}
.tag,.box,.lights{--hue:var(--violet)}
.S1{--hue:var(--amber)}.S2{--hue:var(--pink)}.S3{--hue:var(--teal)}.S4{--hue:var(--violet)}
.won{color:var(--teal);font-weight:700}
.lost{color:var(--red);font-weight:700}
.score{text-align:center;padding:24px 12px 18px}
.big{font:400 1.55rem/1.4 Arcade,monospace;color:var(--ink)}
.big .won,.big .lost{font-weight:400}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th,td{text-align:right;padding:9px 0 9px 10px;border-bottom:1px solid #41367f;vertical-align:top}
th:first-child,td:first-child{text-align:left;padding-left:0}
th{color:var(--soft);font-size:.88rem;font-weight:600}
.row{color:var(--ink);text-decoration:none}
.row:hover{background:#372d78}
input,button{font:inherit;width:100%;padding:12px;margin-top:10px;color:var(--ink)}
input{background:var(--dark);border:2px solid;border-radius:0;
border-color:var(--dark) var(--light) var(--light) var(--dark)}
button{background:var(--teal);color:#0e2440;font-weight:700;cursor:pointer}
button:hover{background:#84e4e5}
.choices{display:flex;gap:10px;margin:18px 0}
.choices a{flex:1;padding:12px;text-align:center;text-decoration:none;font-weight:700;color:var(--ink);
background:var(--panel);border:2px solid;border-color:var(--light) var(--dark) var(--dark) var(--light)}
.choices a:hover{background:#372d78}
.choices a[aria-current]{background:var(--teal);color:#0e2440;border-color:#a5eeee #247c8c #247c8c #a5eeee}
.boxes{display:grid;grid-template-columns:repeat(auto-fit,minmax(290px,1fr));gap:12px;margin:18px 0}
.box{display:grid;position:relative;cursor:pointer}
.box input{position:absolute;width:1px;height:1px;margin:0;padding:0;opacity:0}
.box:has(:focus-visible){outline:3px solid var(--amber);outline-offset:2px}
.face,.detail{grid-area:1/1;display:flex;flex-direction:column;justify-content:center;gap:8px;
padding:18px;transition:opacity .15s}
.face{text-align:center;align-items:center}
.face b{font:400 2.4rem/1.3 Arcade,monospace;color:var(--hue)}
.detail{opacity:0;font-size:.94rem}
.box :focus-visible~.face{opacity:0}
.box :focus-visible~.detail{opacity:1}
@media(hover:hover){.box:hover .face{opacity:0}.box:hover .detail{opacity:1}}
@media(hover:none){.box :checked~.face{opacity:0}.box :checked~.detail{opacity:1}}
form{max-width:340px;margin-top:18px}
"""

BANNER = ('<header><div class="lights">'
          + "".join(f'<i class="{key}"></i>' for key in SIGNALS) + '</div>OVER 2.5</header>')
MENU = {"/": "Latest", "/scans": "Past scans", "/btts": "BTTS", "/pnl": "P&amp;L", "/signals": "Signals"}


def layout(title: str, body: str, here: str = "", menu: bool = True) -> str:
    links = "".join(f'<a href="{path}"{" aria-current=page" if path == here else ""}>{name}</a>'
                    for path, name in MENU.items())
    return (f'<!DOCTYPE html><html lang="en-GB"><head><meta charset="utf-8">'
            f'<meta name="viewport" content="width=device-width,initial-scale=1">'
            f'<meta name="theme-color" content="#322a86">'
            f'<meta name="robots" content="noindex"><title>{escape(title)}</title>'
            f'<style>{STYLE}</style></head><body><div class="cabinet">{BANNER}'
            f'{f"<nav>{links}</nav>" if menu else ""}<main>{body}</main></div></body></html>')


def tag(key: str) -> str:
    return f'<span class="tag {escape(key)}">{escape(key)}</span>'


def long_day(iso: str) -> str:
    return f"{day_label(date.fromisoformat(iso))} {iso[:4]}"


def count(number: int, noun: str) -> str:
    return f"{number} {noun}{'' if number == 1 else 's'}"


def pick_card(pick: dict, scores: dict) -> str:
    result = ""
    if score := scores.get(match_key(pick)):
        state = status(pick, scores)
        result = f'<p class="{state}">{state.title()} · finished {score[0]}-{score[1]}</p>'
    floor = min(s["floor"] for s in pick["signals"])
    odds = f"{pick['o25_odds']:.2f}" if pick["o25_odds"] else "No price"
    signals = "".join(f'<p>{tag(s["key"])}{escape(s["name"])}'
                      f'<br><span class="soft">{escape(s["detail"])}</span></p>'
                      for s in pick["signals"])
    minimum = f'<p class="soft">Only a pick at {floor:.2f} or longer</p>' if floor else ""
    return (f'<div class="card"><div class="top"><strong>{escape(pick["home"])} v '
            f'{escape(pick["away"])}</strong><span class="odds">{odds}</span></div>'
            f'<p class="soft">{escape(pick["kickoff"])} · {escape(pick["league"])}</p>'
            f'{result}{signals}{minimum}</div>')


def pick_list(picks: list[dict], scores: dict) -> str:
    parts, current = [], None
    for pick in picks:
        if pick["date"] != current:
            current = pick["date"]
            parts.append(f"<h2>{day_label(date.fromisoformat(current))}</h2>")
        parts.append(pick_card(pick, scores))
    return "".join(parts)


def scan_page(found: tuple[str, dict] | None, here: str = "/") -> str:
    if found is None:
        return layout("Latest scan", "<h1>No scans yet</h1>", here)
    (day, scan), scores = found, get_scores()
    body = [f"<h1>{long_day(day)}</h1>"
            f'<p class="soft">Scanned at {scan["time"]}, covering '
            f'{day_label(date.fromisoformat(scan["start"]))} to '
            f'{day_label(date.fromisoformat(scan["end"]))}. '
            f'{count(len(scan["picks"]), "pick")} from {count(scan["fixtures"], "fixture")}. '
            f'All are for over 2.5 goals, at the best odds when scanned.</p>']
    body += [f'<p>⚠️ {escape(warning)}</p>' for warning in scan["warnings"]]
    if scan["picks"] or scan["extras"]:
        body.append('<p class="note">Each game here has been flagged by at least one signal, so it is '
                    'worth reviewing before you decide. We have had better results by staking more on '
                    'the games we are most confident in, rather than the same on every game. The P&amp;L '
                    'page uses 1 unit on every game.</p>')
    body.append(pick_list(scan["picks"], scores) or "<p>No qualifying matches in this scan.</p>")
    if scan["extras"]:
        body.append("<h1>Look-back extras</h1><p class=\"soft\">These only qualify when last "
                    "season's games are included.</p>" + pick_list(scan["extras"], scores))
    used = sorted({s["key"] for p in scan["picks"] + scan["extras"] for s in p["signals"]})
    if used:
        body.append("<h2>What the signals mean</h2>" + "".join(
            f'<p class="soft">{tag(key)}'
            f'{escape(SIGNAL_NOTES[key][0])}</p>' for key in used if key in SIGNAL_NOTES)
                    + '<p><a href="/signals">More about the signals</a></p>')
    return layout(f"Scan {long_day(day)}", "".join(body), here)


def past_page() -> str:
    rows = "".join(
        f'<a class="row" href="/scan/{day}"><strong>{long_day(day)}</strong><br><span class="soft">'
        f'{count(len(scan["picks"]), "pick")}'
        + (f', {count(len(scan["extras"]), "look-back extra")}' if scan["extras"] else "")
        + "</span></a>" for day, scan in list_scans())
    return layout("Past scans", f"<h1>Past scans</h1>{rows or '<p>No scans yet.</p>'}", "/scans")


btts_lists, btts_lock = {}, Lock()


def btts_list(start: date, end: date) -> tuple[btts.Scan, str]:
    """The ranking and the time it was made. One download at a time, reused while it is fresh."""
    with btts_lock:
        for key in [k for k, kept in btts_lists.items() if kept[0] < time.time()]:
            del btts_lists[key]
        if (start, end) not in btts_lists:
            result = btts.scan(start, end)
            gaps = not result.fixtures or any("unavailable" in w for w in result.warnings)
            btts_lists[start, end] = (time.time() + (BTTS_RETRY if gaps else BTTS_KEEP), result,
                                      datetime.now(LONDON).strftime("%H:%M"))
        return btts_lists[start, end][1:]


def btts_card(rank: int, pick: dict) -> str:
    odds = f"{pick['home_odds']:.2f}" if pick["home_odds"] else "not available"
    started = " · kicked off" if has_started(pick) else ""
    gold = '<p><strong>🥇 High conviction</strong></p>' if pick["gold"] else ""
    return (f'<div class="card"><div class="top"><strong>{rank}. {escape(pick["home"])} v '
            f'{escape(pick["away"])}</strong><span class="odds">{pick["confidence"]:.0f}%</span></div>'
            f'<p class="soft">{day_label(pick["date"])}, {escape(pick["kickoff"])} · '
            f'{escape(pick["league"])}{started}</p>{gold}'
            f'<p>Both teams scored in {pick["home_n"]} of the home team\'s last {btts.LOOKBACK} home '
            f'games and {pick["away_n"]} of the away team\'s last {btts.LOOKBACK} away games</p>'
            f'<p class="soft">Home win odds {odds}</p></div>')


def btts_page(choice: str = "") -> str:
    links = "".join(f'<a href="/btts/{key}"{" aria-current=page" if key == choice else ""}>{name}</a>'
                    for key, name in (("today", "Today"), ("week", "Today to Sunday")))
    body = [f'<h1>BTTS top {btts.SHOW}</h1><p class="note">This just shows the latest English fixtures, '
            f'ranked by confidence that both teams will score (BTTS). These are not over 2.5 signals and '
            f'do not count in the P&amp;L.</p><div class="choices">{links}</div>']
    if not choice:
        body.append('<p class="soft">Choose which games to rank. It can take a few seconds.</p>')
        return layout("BTTS", "".join(body), "/btts")
    start, end = btts.week_window() if choice == "week" else (today(), today())
    try:
        result, made = btts_list(start, end)
    except Exception:
        log.exception("BTTS list failed")
        body.append("<p>The fixtures could not be downloaded. Please try again in a few minutes.</p>")
        return layout("BTTS", "".join(body), "/btts")
    window = day_label(start) if start == end else f"{day_label(start)} to {day_label(end)}"
    body.append(f'<h2>{window}</h2><p class="soft">{len(result.picks)} ranked from '
                f'{count(result.fixtures, "fixture")}. Checked at {made}.</p>')
    body += [f'<p>⚠️ {escape(warning)}</p>' for warning in result.warnings]
    if not result.fixtures:
        body.append("<p>No English fixtures are listed for these dates yet.</p>")
    body += [btts_card(rank, pick) for rank, pick in enumerate(result.picks[:btts.SHOW], 1)]
    if result.picks:
        body.append(f'<p class="soft">Confidence multiplies the two records together, so use it to '
                    f'compare games. It is not the chance of both teams scoring. 🥇 means at least '
                    f'{btts.HIGH_HOME} of {btts.LOOKBACK} for the home team and {btts.HIGH_AWAY} of '
                    f'{btts.LOOKBACK} for the away team, with the home team not strong favourites '
                    f'(League Two has no odds check).</p>')
    return layout("BTTS", "".join(body), "/btts")


def signed(value: float) -> str:
    if not value:
        return "0.00"
    return f'<span class="{"lost" if value < 0 else "won"}">{value:+.2f}</span>'


def pnl_table(first: str, groups: list[tuple[str, list[dict]]]) -> str:
    rows = ""
    for name, picks in groups:
        won, total = sum(p["status"] == "won" for p in picks), sum(map(units, picks))
        rows += (f"<tr><td>{escape(name)}</td><td>{won}/{len(picks)}</td><td>{signed(total)}</td>"
                 f"<td>{f'{total / len(picks):+.0%}' if picks else '-'}</td></tr>")
    return (f'<table><tr><th scope="col">{first}</th><th scope="col">Won</th>'
            f'<th scope="col">Units</th><th scope="col">Return</th></tr>{rows}</table>')


def pnl_page() -> str:
    scores = get_scores()
    with connect() as db:
        row = db.execute("SELECT value FROM info WHERE name = 'results'").fetchone()
    main, extra = ([{**p, "status": status(p, scores)} for p in tracked(group)]
                   for group in ("picks", "extras"))
    done, more = ([p for p in picks if p["status"] in ("won", "lost") and p["o25_odds"]]
                  for picks in (main, extra))
    for pick in done:
        home_goals, away_goals = scores[match_key(pick)]
        pick["label"] = f"{pick['home']} {home_goals}-{away_goals} {pick['away']}"
    earlier = earlier_results()
    done = sorted(earlier + done, key=lambda p: p["date"])      # keeps kick-off order within a day
    updated = f"Results last checked {long_day(row[0][:10])} at {row[0][11:]}." if row else ""
    body = [f'<h1>Profit and loss</h1><p class="soft">1 unit on over 2.5 goals for every pick, at '
            f'the odds when it was first scanned. {updated}</p>']
    if done:
        total, won = sum(map(units, done)), sum(p["status"] == "won" for p in done)
        body.append(f'<div class="card score"><div class="big">{signed(total)} units</div>'
                    f'<p>{won} of {len(done)} won, a return of {total / len(done):+.1%}</p></div>')
        by_signal = [(f"{key} {SIGNALS[key][0]}", [p for p in done if key in p["keys"]])
                     for key in SIGNALS]
        body.append("<h2>By signal</h2>" + pnl_table("Signal", by_signal))
        if any(len(p["keys"]) > 1 for p in done):
            body.append('<p class="soft">A pick with two signals counts under both.</p>')
        months = sorted({p["date"][:7] for p in done}, reverse=True)
        body.append("<h2>By month</h2>" + pnl_table("Month", [
            (date.fromisoformat(f"{m}-01").strftime("%b %Y"),
             [p for p in done if p["date"].startswith(m)]) for m in months]))
        leagues = {name: [p for p in done if p.get("league", "Not recorded") == name]
                   for name in [*LEAGUES.values(), "Not recorded"]}
        if len(leagues["Not recorded"]) < len(done):
            body.append("<h2>By league</h2>" + pnl_table("League", [
                group for group in leagues.items() if group[1]]))
    else:
        body.append("<p>No results yet. They will appear after the next scheduled scan once the "
                    "matches have been played.</p>")
    if more:
        body.append('<h2>Look-back extras</h2><p class="soft">Kept separate from the figures '
                    'above.</p>' + pnl_table("Group", [("All extras", more)]))
    waiting = sum(p["status"] == "open" for p in main)
    void = sum(p["status"] == "void" for p in main)
    no_price = sum(p["status"] in ("won", "lost") and not p["o25_odds"] for p in main)
    notes = [f"{count(waiting, 'pick')} waiting for a result"] if waiting else []
    notes += [f"{count(void, 'pick')} postponed or without a result"] if void else []
    notes += [f"{count(no_price, 'pick')} left out for having no price"] if no_price else []
    if notes:
        body.append(f'<p class="soft">{", ".join(notes)}.</p>')
    if done:
        rows = "".join(
            f'<tr><td>{escape(p["label"])}<br><span class="soft">'
            f'{day_label(date.fromisoformat(p["date"]))} · {"+".join(sorted(p["keys"]))}'
            f'{" · " + escape(p["league"]) if p.get("league") else ""}</span></td><td>{p["o25_odds"]:.2f}</td>'
            f'<td>{signed(units(p))}</td></tr>' for p in reversed(done[-50:]))
        body.append(f'<h2>Latest results</h2><table><tr><th scope="col">Match</th>'
                    f'<th scope="col">Odds</th><th scope="col">Units</th></tr>{rows}</table>')
    return layout("Profit and loss", "".join(body), "/pnl")


def signals_page() -> str:
    cards = ""
    for key, (name, settings, _) in SIGNALS.items():
        short, detail = SIGNAL_NOTES.get(key, ("", ""))
        leagues = ", ".join(LEAGUES[code] + (f" ({p['floor']:.2f}+)" if p["floor"] else "")
                            for code, p in settings.items())
        cards += (f'<label class="box {escape(key)}"><input type="checkbox" '
                  f'aria-label="Show the detail for {escape(name)}"><span class="face">'
                  f'<b>{escape(key)}</b><strong>{escape(name)}</strong>'
                  f'<span class="soft">{escape(short)}</span></span>'
                  f'<span class="detail"><span>{escape(detail)}</span><span class="soft">'
                  f'<strong>Leagues:</strong> {escape(leagues)}</span></span></label>')
    return layout("Signals", '<h1>What the signals mean</h1><p>Every fixture is checked against '
                  'four signals. Hover over a box for the detail, or tap it on a phone.</p>'
                  '<p class="note">The signals were built by testing ideas against several seasons of '
                  'past results. Overall they made a profit in that testing, but that is no guarantee '
                  'they will in future. We review and update the signals from time to time, so that they '
                  'keep flagging the most suitable games to consider.</p>'
                  f'<div class="boxes">{cards}</div>'
                  '<p class="soft">The number after each league is the shortest over 2.5 odds that '
                  'still count as a pick there. Leagues without a number have no minimum.</p>',
                  "/signals")


def login_page(message: str = "") -> str:
    note = f'<p role="alert"><strong>{escape(message)}</strong></p>' if message else ""
    return layout("Sign in", f'<h1>Sign in</h1>{note}<form method="post" action="/login">'
                             '<label for="password">Password</label><input id="password" '
                             'name="password" type="password" autocomplete="current-password" '
                             'required autofocus><button>See the scans</button></form>', menu=False)


# ── Server ───────────────────────────────────────────────────────────────────

class Site(BaseHTTPRequestHandler):
    timeout = 15
    password, key = b"", b""
    wrong, lock = [], Lock()

    def log_message(self, *args):
        pass

    def reply(self, status: int, page: str = "", headers: dict | None = None) -> None:
        body = page.encode()
        self.send_response(status)
        for name, value in {
            "Content-Type": "text/html; charset=utf-8", "Content-Length": str(len(body)),
            "Cache-Control": "no-store", "X-Robots-Tag": "noindex",
            "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; font-src data:; "
                                       "form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
            **(headers or {})}.items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def sign(self, expires: str) -> str:
        return hmac.new(self.key, expires.encode(), hashlib.sha256).hexdigest()

    def signed_in(self) -> bool:
        try:
            cookie = SimpleCookie(self.headers.get("Cookie", "")).get("session")
        except CookieError:
            return False
        match = re.fullmatch(r"([0-9]{10})\.([0-9a-f]{64})", cookie.value if cookie else "")
        return bool(match and hmac.compare_digest(match[2], self.sign(match[1]))
                    and int(match[1]) > time.time())

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        try:
            if path == "/health":
                self.reply(200, "ok")
            elif not self.signed_in():
                self.reply(200 if path == "/" else 401, login_page())
            elif path == "/":
                self.reply(200, scan_page(get_scan()))
            elif path == "/scans":
                self.reply(200, past_page())
            elif path in ("/btts", "/btts/today", "/btts/week"):
                self.reply(200, btts_page(path[6:]))
            elif path == "/pnl":
                self.reply(200, pnl_page())
            elif path == "/signals":
                self.reply(200, signals_page())
            elif ((match := re.fullmatch(r"/scan/([0-9]{4}-[0-9]{2}-[0-9]{2})", path))
                  and (found := get_scan(match[1]))):
                self.reply(200, scan_page(found, "/scans"))
            else:
                self.reply(404, layout("Not found", "<h1>Page not found</h1>"
                                                    "<p>Try the latest scan or past scans.</p>"))
        except OSError:
            pass                       # the visitor closed the page
        except Exception:
            log.exception("Page failed")
            self.reply(500, layout("Error", "<h1>That page didn't load</h1>"
                                            "<p>Please try again in a minute.</p>"))

    def do_POST(self) -> None:
        length = self.headers.get("Content-Length", "")
        if urlsplit(self.path).path != "/login" or not length.isdecimal() or int(length) > 2000:
            self.reply(400, login_page("That didn't work. Please try again."))
            return
        sent = parse_qs(self.rfile.read(int(length)).decode("utf-8", "replace"))
        now = time.time()
        with self.lock:
            self.wrong[:] = [t for t in self.wrong if t > now - WRONG_WINDOW]
            blocked = len(self.wrong) >= MAX_WRONG
            right = not blocked and hmac.compare_digest(
                sent.get("password", [""])[0].strip().encode(), self.password)
            if not blocked and not right:
                self.wrong.append(now)
        if blocked:
            self.reply(429, login_page("Too many wrong passwords. Try again in 5 minutes."))
        elif not right:
            self.reply(401, login_page("That password isn't right."))
        else:
            expires = str(int(now) + SIGNED_IN_DAYS * 86400)
            secure = "; Secure" if self.headers.get("X-Forwarded-Proto") == "https" else ""
            self.reply(303, headers={"Location": "/", "Set-Cookie":
                       f"session={expires}.{self.sign(expires)}; Path=/; HttpOnly; SameSite=Lax; "
                       f"Max-Age={SIGNED_IN_DAYS * 86400}{secure}"})


def start(secret: str) -> ThreadingHTTPServer | None:
    """Run the site in the background. A problem here never stops the bot."""
    password = os.getenv("SITE_PASSWORD", "").strip()
    if not password:
        log.info("Website is off: SITE_PASSWORD is not set")
        return None
    Site.password = password.encode()
    Site.key = hashlib.sha256(f"{secret}\n{password}".encode()).digest()
    try:
        server = ThreadingHTTPServer(("0.0.0.0", int(os.getenv("PORT") or 8080)), Site)
    except (OSError, ValueError):
        log.exception("Website could not start")
        return None
    Thread(target=server.serve_forever, daemon=True).start()
    log.info("Website started on port %s", server.server_port)
    return server