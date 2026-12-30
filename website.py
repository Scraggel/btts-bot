"""
Website: a password-protected, read-only site with the latest scan, past scans, P&L and signals.

The bot saves each scheduled scan and looks up earlier results just before it. A visit only reads
what is saved, so it never triggers a scan or a download. Scans and scores live in scans.db on the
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

from bet_tracker import database, db_path
from o25_analysis import LEAGUES, LONDON, SIGNALS, day_label, load_results, today

log = logging.getLogger("website")

SIGNED_IN_DAYS = 90
MAX_WRONG, WRONG_WINDOW = 20, 300    # wrong passwords allowed, across all visitors, per 300 seconds
VOID_AFTER = 10                      # days without a result before a pick counts as postponed
CODES = {name: code for code, name in LEAGUES.items()}
SIGNAL_NOTES = {
    "S1": ("The home side concedes a lot.",
           "Looks at the home side's recent home games. It must be conceding enough goals, and enough "
           "of five other signs must agree, such as both teams' games often going over 2.5."),
    "S2": ("The away side scores a lot and the home side concedes.",
           "Looks at the away side's recent away games and the home side's recent home games. The "
           "away side must be scoring well and its games often going over 2.5, while the home side "
           "is conceding."),
    "S3": ("Both teams' games usually see both score.",
           "Multiplies how often both teams scored in the home side's recent home games by the same "
           "rate for the away side's away games. The home side can't be too strong a favourite."),
    "S4": ("Both teams' games see both score, and the home side is winning points.",
           "Looks at the last 6 home games for the home side and the last 6 away games for the away "
           "side. Both teams must have scored in 4 or 5 of them, depending on the league, and the "
           "home side needs at least 10 to 12 points from a possible 18. This one is new and on "
           "trial."),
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
    """Keep one scan per day. A later one replaces it, but P&L keeps each pick's first price."""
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

    data = {"time": now.strftime("%H:%M"), "start": start.isoformat(), "end": end.isoformat(),
            "fixtures": standard.fixtures, "picks": plain(standard.picks),
            "extras": plain(extras.picks),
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
:root{color-scheme:dark;--night:#160a2c;--card:#261244;--line:#4d2b78;--ink:#fbeeff;--soft:#c9b2e6;
--amber:#ffb13d;--pink:#ff6ec7;--cyan:#5ff0e0;--violet:#c3a0ff;--red:#ff8578}
*{box-sizing:border-box}
body{margin:0;background:var(--night) linear-gradient(#1d0c3a,#160a2c 60%,#3a1040) fixed;
color:var(--ink);font:16px/1.5 system-ui,sans-serif}
main,nav{max-width:680px;margin:auto;padding:0 16px}
main{padding-bottom:48px}
.sunset{position:relative;height:190px;overflow:hidden;background:#160a2c}
.sunset svg{position:absolute;left:50%;bottom:0;width:2400px;height:190px;margin-left:-1200px}
.sunset b{position:absolute;left:0;right:0;bottom:15px;text-align:center;
font:400 1.5rem/1 Arcade,monospace;color:#fff3d6;text-shadow:3px 3px 0 #d1267f}
nav{display:flex;justify-content:space-between;border-bottom:2px solid var(--line)}
nav a{padding:13px 4px 11px;margin-bottom:-2px;color:var(--soft);text-decoration:none;font-weight:650;
border-bottom:3px solid transparent}
nav a:hover{color:var(--ink)}
nav a[aria-current]{color:var(--amber);border-color:var(--amber)}
a{color:var(--cyan)}
:focus-visible{outline:3px solid var(--cyan);outline-offset:3px}
h1{font:400 1.08rem/1.6 Arcade,monospace;color:var(--amber);margin:30px 0 10px}
h2{font:400 .78rem/1.6 Arcade,monospace;color:var(--pink);margin:34px 0 10px}
p{margin:6px 0}
.soft{color:var(--soft);font-size:.92rem}
.card,.row{display:block;background:var(--card);border:1px solid var(--line);border-radius:6px;
padding:14px 16px;margin:10px 0}
.top{display:flex;justify-content:space-between;gap:12px}
.top strong{font-size:1.08rem;overflow-wrap:anywhere}
.odds{font:400 1rem/1.7 Arcade,monospace;color:var(--amber);white-space:nowrap}
.tag{background:var(--violet);color:#1b0b33;border-radius:3px;padding:1px 7px;font-weight:750;
font-size:.85rem;margin-right:7px}
.S1{background:var(--amber)}.S2{background:var(--pink)}.S3{background:var(--cyan)}
.won{color:var(--cyan);font-weight:700}
.lost{color:var(--red);font-weight:700}
.score{text-align:center;padding:24px 12px 18px;border:2px solid var(--pink)}
.big{font:400 1.65rem/1.4 Arcade,monospace;color:var(--ink)}
.big .won,.big .lost{font-weight:400}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th,td{text-align:right;padding:9px 0 9px 10px;border-bottom:1px solid var(--line);vertical-align:top}
th:first-child,td:first-child{text-align:left;padding-left:0}
th{color:var(--soft);font-size:.88rem;font-weight:600}
.row{color:var(--ink);text-decoration:none}
.row:hover{border-color:var(--pink)}
input,button{font:inherit;width:100%;padding:12px;border-radius:6px;border:1px solid var(--violet);
margin-top:10px;background:var(--card);color:var(--ink)}
button{background:var(--amber);color:#2a0d2e;border:0;font-weight:750;cursor:pointer}
button:hover{background:#ffc66e}
.boxes{display:grid;grid-template-columns:repeat(auto-fit,minmax(290px,1fr));gap:14px;margin:18px 0}
.box{display:grid;position:relative;background:var(--card);border:2px solid var(--hue);
border-radius:6px;cursor:pointer;--hue:var(--violet)}
.box.S1{--hue:var(--amber)}.box.S2{--hue:var(--pink)}.box.S3{--hue:var(--cyan)}
.box input{position:absolute;width:1px;height:1px;margin:0;padding:0;opacity:0}
.box:has(:focus-visible){outline:3px solid var(--ink);outline-offset:3px}
.face,.detail{grid-area:1/1;display:flex;flex-direction:column;justify-content:center;gap:8px;
padding:18px;transition:opacity .15s}
.face{text-align:center;align-items:center}
.face b{font:400 2.6rem/1.3 Arcade,monospace;color:var(--hue)}
.detail{opacity:0;font-size:.94rem}
.box :focus-visible~.face{opacity:0}
.box :focus-visible~.detail{opacity:1}
@media(hover:hover){.box:hover .face{opacity:0}.box:hover .detail{opacity:1}}
@media(hover:none){.box :checked~.face{opacity:0}.box :checked~.detail{opacity:1}}
form{max-width:340px;margin-top:18px}
"""


def palm(x: int, height: int, lean: int) -> str:
    """One palm tree silhouette, standing on the horizon."""
    top, leaf = 128 - height, height * .5
    leaves = "".join(
        f"M0 0Q{dx * leaf * .55:.0f} {(dy - .55) * leaf:.0f} {dx * leaf:.0f} {dy * leaf:.0f}"
        f"Q{dx * leaf * .5:.0f} {(dy - .22) * leaf:.0f} 0 0Z"
        for dx, dy in ((-1, .3), (-.9, -.15), (-.55, .7), (-.35, -.5),
                       (.35, -.5), (.55, .7), (.9, -.15), (1, .3)))
    return (f'<path d="M{x - 3} 130Q{x} {top + height // 2} {x + lean - 1} {top}h3'
            f'Q{x + 5} {top + height // 2} {x + 4} 130Z"/>'
            f'<path transform="translate({x + lean} {top})" d="{leaves}"/>')


def sunset() -> str:
    """The banner: a striped sun setting behind a neon grid, with palms either side."""
    stripes = "".join(f'<path d="M1100 {y}h200v{size}h-200z"/>'
                      for y, size in ((72, 2), (83, 3), (94, 4), (105, 5), (117, 6)))
    across = "".join(f"M0 {y}H2400" for y in (128, 132, 138, 147, 160, 178))
    down = "".join(f"M{1200 + n * 22} 128L{1200 + n * 110} 190" for n in range(-55, 56))
    palms = "".join(palm(*tree) for tree in (
        (1052, 92, 12), (1088, 58, -8), (1346, 98, -14), (1312, 54, 8), (850, 80, 10),
        (790, 104, -12), (1560, 84, -10), (1625, 108, 12)))
    return (f'<svg viewBox="0 0 2400 190" aria-hidden="true"><defs>'
            f'<linearGradient id="sky" x2="0" y2="1"><stop stop-color="#1d0c3a"/>'
            f'<stop offset=".45" stop-color="#6a1b86"/><stop offset=".8" stop-color="#d42a80"/>'
            f'<stop offset="1" stop-color="#ff8a3c"/></linearGradient>'
            f'<linearGradient id="sun" x2="0" y2="1"><stop stop-color="#ffe07a"/>'
            f'<stop offset=".5" stop-color="#ffa02e"/><stop offset="1" stop-color="#ff3d7f"/>'
            f'</linearGradient><mask id="cut"><path fill="#fff" d="M0 0h2400v190H0z"/>{stripes}</mask>'
            f'</defs><path fill="url(#sky)" d="M0 0h2400v128H0z"/>'
            f'<circle cx="1200" cy="82" r="66" fill="url(#sun)" mask="url(#cut)"/>'
            f'<path fill="#1f0a3d" d="M0 128h2400v62H0z"/>'
            f'<path d="{across}{down}" stroke="#ff4fb4" stroke-opacity=".5" fill="none"/>'
            f'<g fill="#1a0830">{palms}</g></svg>')


BANNER = f'<header class="sunset">{sunset()}<b>OVER 2.5</b></header>'
MENU = {"/": "Latest", "/scans": "Past scans", "/pnl": "P&amp;L", "/signals": "Signals"}


def layout(title: str, body: str, here: str = "", menu: bool = True) -> str:
    links = "".join(f'<a href="{path}"{" aria-current=page" if path == here else ""}>{name}</a>'
                    for path, name in MENU.items())
    return (f'<!DOCTYPE html><html lang="en-GB"><head><meta charset="utf-8">'
            f'<meta name="viewport" content="width=device-width,initial-scale=1">'
            f'<meta name="theme-color" content="#1d0c3a">'
            f'<meta name="robots" content="noindex"><title>{escape(title)}</title>'
            f'<style>{STYLE}</style></head><body>{BANNER}{f"<nav>{links}</nav>" if menu else ""}'
            f'<main>{body}</main></body></html>')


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
        return layout("Latest scan", "<h1>No scans yet</h1><p>The first one will appear after the "
                                     "next Tuesday 14:00 or Friday 18:00 scan.</p>", here)
    (day, scan), scores = found, get_scores()
    body = [f"<h1>{long_day(day)}</h1>"
            f'<p class="soft">Scanned at {scan["time"]}, covering '
            f'{day_label(date.fromisoformat(scan["start"]))} to '
            f'{day_label(date.fromisoformat(scan["end"]))}. '
            f'{count(len(scan["picks"]), "pick")} from {count(scan["fixtures"], "fixture")}. '
            f'All are for over 2.5 goals, at the best odds when scanned.</p>']
    body += [f'<p>⚠️ {escape(warning)}</p>' for warning in scan["warnings"]]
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
                  'four signals. Each one looks for matches likely to have 3 or more goals, which '
                  'is what over 2.5 means. Hover over a box for the detail, or tap it on a phone.</p>'
                  f'<div class="boxes">{cards}</div>'
                  '<p class="soft">BTTS means both teams to score. A number after a league is the '
                  'shortest over 2.5 odds that still count as a pick there.</p>'
                  '<p class="soft">Look-back extras are picks that only qualify when last season\'s '
                  'games are included, which mostly happens early in a season.</p>', "/signals")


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