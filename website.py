"""
Website: a password-protected, read-only page showing the latest scan and past ones.

The bot saves each scheduled scan and this only reads them back, so a visit never triggers a scan.
Scans live in scans.db on the same volume as the bets. The bet tracker is never shown here.

Set SITE_PASSWORD to turn the site on. Changing it signs everyone out.
"""

import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import time
from contextlib import closing
from datetime import date, datetime
from html import escape
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from urllib.parse import parse_qs, urlsplit

from bet_tracker import db_path
from o25_analysis import LONDON, day_label

log = logging.getLogger("website")

SIGNED_IN_DAYS = 90
MAX_WRONG, WRONG_WINDOW = 20, 300    # wrong passwords allowed, across all visitors, per 300 seconds
SIGNAL_NOTES = {
    "S1": "Leaky Home: the home side concedes a lot",
    "S2": "Strong Away: the away side scores a lot and the home side concedes",
    "S3": "BTTS Form: both teams' games usually see both score",
    "S4": "Home Form: both teams' games see both score and the home side is winning points (on trial)",
}


# ── Saved scans ──────────────────────────────────────────────────────────────

def connect():
    db = sqlite3.connect(db_path().with_name("scans.db"), timeout=10)
    db.execute("CREATE TABLE IF NOT EXISTS scans (day TEXT PRIMARY KEY, data TEXT NOT NULL)")
    return closing(db)


def save_scan(start: date, end: date, standard, extras) -> None:
    """Keep one scan per day. A later scan on the same day replaces the earlier one."""
    def plain(picks):
        return [{**pick, "date": pick["date"].isoformat()} for pick in picks]

    now = datetime.now(LONDON)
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


# ── Pages ────────────────────────────────────────────────────────────────────

STYLE = """
:root{color-scheme:light dark;--bg:#f3f5f2;--card:#fff;--ink:#18211b;--soft:#5b675f;--line:#dbe1dc;
--green:#17663a;--tag:#e3efe6}
@media(prefers-color-scheme:dark){:root{--bg:#111613;--card:#1a211d;--ink:#e9efea;--soft:#9fada4;
--line:#2c3630;--green:#7ed3a0;--tag:#21372a}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.5 system-ui,sans-serif}
main,header{max-width:680px;margin:auto;padding:0 16px}
header{display:flex;flex-wrap:wrap;gap:4px 20px;align-items:baseline;padding-top:20px}
header b{font-size:1.1rem;margin-right:auto}
a{color:var(--green)}
header a{padding:8px 0}
h1{font-size:1.6rem;line-height:1.2;margin:28px 0 4px}
h2{font-size:1.05rem;margin:28px 0 8px}
p{margin:6px 0}
.soft,footer{color:var(--soft);font-size:.92rem}
.card,.row{display:block;background:var(--card);border:1px solid var(--line);border-radius:10px;
padding:14px 16px;margin:10px 0}
.top{display:flex;justify-content:space-between;gap:12px}
.top strong{font-size:1.08rem;overflow-wrap:anywhere}
.odds{font-weight:700;font-variant-numeric:tabular-nums;font-size:1.2rem;color:var(--green)}
.tag{background:var(--tag);color:var(--green);border-radius:5px;padding:1px 7px;font-weight:700;
font-size:.85rem;margin-right:6px}
.row{color:var(--ink);text-decoration:none}
footer{border-top:1px solid var(--line);margin:36px 0 28px;padding-top:14px}
input,button{font:inherit;width:100%;padding:12px;border-radius:8px;border:1px solid var(--line);
margin-top:10px;background:var(--card);color:var(--ink)}
button{background:#17663a;color:#fff;border:0;font-weight:600;cursor:pointer}
form{max-width:340px;margin-top:18px}
"""


def layout(title: str, body: str, menu: bool = True) -> str:
    links = '<a href="/">Latest scan</a><a href="/scans">Past scans</a>' if menu else ""
    return (f'<!DOCTYPE html><html lang="en-GB"><head><meta charset="utf-8">'
            f'<meta name="viewport" content="width=device-width,initial-scale=1">'
            f'<meta name="robots" content="noindex"><title>{escape(title)}</title>'
            f'<style>{STYLE}</style></head><body><header><b>Over 2.5 scans</b>{links}</header>'
            f'<main>{body}<footer>18+ only. These are statistical picks, not advice, and they can '
            f'and do lose. Only bet what you can afford to lose. Free, confidential help: National '
            f'Gambling Helpline, <a href="tel:08088020133">0808 8020 133</a>.</footer></main>'
            f'</body></html>')


def long_day(iso: str) -> str:
    return f"{day_label(date.fromisoformat(iso))} {iso[:4]}"


def count(number: int, noun: str) -> str:
    return f"{number} {noun}{'' if number == 1 else 's'}"


def pick_card(pick: dict) -> str:
    floor = min(s["floor"] for s in pick["signals"])
    odds = f"{pick['o25_odds']:.2f}" if pick["o25_odds"] else "No price"
    signals = "".join(f'<p><span class="tag">{escape(s["key"])}</span>{escape(s["name"])}'
                      f'<br><span class="soft">{escape(s["detail"])}</span></p>'
                      for s in pick["signals"])
    minimum = f'<p class="soft">Only a pick at {floor:.2f} or longer</p>' if floor else ""
    return (f'<div class="card"><div class="top"><strong>{escape(pick["home"])} v '
            f'{escape(pick["away"])}</strong><span class="odds">{odds}</span></div>'
            f'<p class="soft">{escape(pick["kickoff"])} · {escape(pick["league"])}</p>'
            f'{signals}{minimum}</div>')


def pick_list(picks: list[dict]) -> str:
    parts, current = [], None
    for pick in picks:
        if pick["date"] != current:
            current = pick["date"]
            parts.append(f"<h2>{day_label(date.fromisoformat(current))}</h2>")
        parts.append(pick_card(pick))
    return "".join(parts)


def scan_page(found: tuple[str, dict] | None) -> str:
    if found is None:
        return layout("Latest scan", "<h1>No scans yet</h1><p>The first one will appear after the "
                                     "next Tuesday 14:00 or Friday 18:00 scan.</p>")
    day, scan = found
    body = [f"<h1>{long_day(day)}</h1>"
            f'<p class="soft">Scanned at {scan["time"]}, covering '
            f'{day_label(date.fromisoformat(scan["start"]))} to '
            f'{day_label(date.fromisoformat(scan["end"]))}. '
            f'{count(len(scan["picks"]), "pick")} from {count(scan["fixtures"], "fixture")}. '
            f'All are for over 2.5 goals, at the best odds when scanned.</p>']
    body += [f'<p>⚠️ {escape(warning)}</p>' for warning in scan["warnings"]]
    body.append(pick_list(scan["picks"]) or "<p>No qualifying matches in this scan.</p>")
    if scan["extras"]:
        body.append("<h1>Look-back extras</h1><p class=\"soft\">These only qualify when last "
                    "season's games are included.</p>" + pick_list(scan["extras"]))
    used = sorted({s["key"] for p in scan["picks"] + scan["extras"] for s in p["signals"]})
    if used:
        body.append("<h2>What the signals mean</h2>" + "".join(
            f'<p class="soft"><span class="tag">{escape(key)}</span>'
            f'{escape(SIGNAL_NOTES.get(key, ""))}</p>' for key in used))
    return layout(f"Scan {long_day(day)}", "".join(body))


def past_page() -> str:
    rows = "".join(
        f'<a class="row" href="/scan/{day}"><strong>{long_day(day)}</strong><br><span class="soft">'
        f'{count(len(scan["picks"]), "pick")}'
        + (f', {count(len(scan["extras"]), "look-back extra")}' if scan["extras"] else "")
        + "</span></a>" for day, scan in list_scans())
    return layout("Past scans", f"<h1>Past scans</h1>{rows or '<p>No scans yet.</p>'}")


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
            "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; "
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
            elif ((match := re.fullmatch(r"/scan/([0-9]{4}-[0-9]{2}-[0-9]{2})", path))
                  and (found := get_scan(match[1]))):
                self.reply(200, scan_page(found))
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
    password = os.getenv("SITE_PASSWORD", "test").strip()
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
