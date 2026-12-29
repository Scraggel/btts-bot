"""
Over 2.5 goals engine, plus the data and date helpers shared with btts_analysis.py.

Every fixture is checked against four independent signals:
  S1 Leaky Home   home side concedes enough, plus a minimum number of supporting flags
  S2 Strong Away  away side scores and goes over, home side concedes (all three needed)
  S3 BTTS Form    both sides' BTTS rates multiplied together, plus a home odds minimum
  S4 Home Form    both sides' BTTS counts, plus points won by the home side in its home games

A match is reported once, listing every signal it triggers. There are two reports:
  Standard   this season's games only
  Look-back  only the extra signals that appear once last season's games are allowed too (not S4)

Run from the command line:  python o25_analysis.py [today|tomorrow|friday|2027-01-02|scan] [lb]
"""

import os
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from html import escape
from io import StringIO
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ── Settings ─────────────────────────────────────────────────────────────────

LONDON = ZoneInfo("Europe/London")
SCAN_DAYS_AHEAD = 4    # a scan covers today plus this many days

BASE_URL = "https://www.football-data.co.uk"
O25_ODDS_COLS = ["Max>2.5", "Avg>2.5", "B365>2.5", "P>2.5", "BW>2.5", ">2.5"]
HOME_ODDS_COLS = ["MaxH", "AvgH", "B365H", "PSH", "BWH", "IWH"]

LEAGUES = {
    "E0": "Premier League", "E1": "Championship", "E2": "League One", "E3": "League Two",
    "D1": "Bundesliga", "D2": "2. Bundesliga", "F1": "Ligue 1", "F2": "Ligue 2",
    "N1": "Eredivisie", "SP1": "La Liga", "B1": "Belgian Pro League",
    "P1": "Primeira Liga", "I1": "Serie A",
}

# ── Signal parameters (from the backtest) ────────────────────────────────────
# A league that is not listed does not use that signal, because it did not work there.
# Odds floors are set separately for each signal, so they differ within a league on purpose.

S1_COLS = ("tier", "lookback", "home_concedes", "home_overs", "away_overs",
           "home_total", "home_leaky", "away_scored", "min_flags", "floor")
S1 = {code: dict(zip(S1_COLS, row)) for code, row in {
    "E0":  ("Selective", 8, 1.25, 0.625, 0.625, 3.0, 0.35, 1.2, 4, 1.85),
    "N1":  ("Selective", 7, 0.75, 0.625, 0.625, 2.5, 0.35, 1.2, 4, 1.85),
    "SP1": ("Balanced",  6, 1.50, 0.625, 0.625, 3.0, 0.45, 1.4, 3, 1.80),
    "P1":  ("Balanced",  6, 1.00, 0.500, 0.625, 2.5, 0.45, 1.4, 3, 2.05),
    "I1":  ("Selective", 7, 1.00, 0.625, 0.625, 2.5, 0.35, 1.2, 3, 2.05),
}.items()}

S2_COLS = ("tier", "lookback", "away_scored", "away_overs", "home_concedes", "floor")
S2 = {code: dict(zip(S2_COLS, row)) for code, row in {
    "E0": ("Selective", 6, 1.50, 0.625, 1.25, 1.75),
    "E1": ("Selective", 6, 1.50, 0.750, 1.50, 1.75),
    "E2": ("Balanced",  6, 1.25, 0.750, 1.25, 1.85),
    "E3": ("Selective", 6, 1.50, 0.750, 1.25, 1.85),
    "D1": ("Selective", 7, 1.50, 0.625, 1.50, 1.65),
    "D2": ("Selective", 8, 1.25, 0.500, 1.25, 1.75),
    "F1": ("Selective", 8, 1.50, 0.625, 1.25, 1.85),
    "N1": ("Selective", 7, 1.25, 0.625, 1.00, 1.85),
    "B1": ("Balanced",  8, 1.50, 0.750, 1.25, 1.75),
}.items()}

S3_COLS = ("lookback", "min_confidence", "min_home_odds", "floor")
S3 = {code: dict(zip(S3_COLS, row)) for code, row in {
    "E0":  (6, 50, 2.3, 1.80),
    "E1":  (8, 50, 2.3, 1.85),
    "E2":  (6, 50, 2.1, 1.85),
    "E3":  (8, 50, 2.3, 1.80),
    "D1":  (6, 50, 2.0, 1.65),
    "D2":  (8, 50, 2.3, 1.85),
    "F2":  (6, 45, 2.3, 1.85),
    "N1":  (6, 50, 2.0, 1.80),
    "I1":  (7, 45, 2.3, 1.90),
    "SP1": (7, 50, 2.3, 1.85),
    "B1":  (8, 50, 2.3, 1.85),
}.items()}

# On trial, English leagues only so far. No odds floor: tested, and it did not help.
S4_COLS = ("lookback", "home_btts", "away_btts", "home_points", "floor")
S4 = {code: dict(zip(S4_COLS, row)) for code, row in {
    "E0": (6, 4, 5, 12, 0),
    "E1": (6, 5, 4, 10, 0),
    "E2": (6, 5, 4, 12, 0),
    "E3": (6, 4, 5, 12, 0),
}.items()}


@dataclass
class Scan:
    """Result of a scan. `warnings` lists anything that could make it incomplete."""
    picks: list = field(default_factory=list)
    fixtures: int = 0
    warnings: list = field(default_factory=list)


# ── Dates ────────────────────────────────────────────────────────────────────

WEEKDAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]


def today() -> date:
    return datetime.now(LONDON).date()


def scan_window() -> tuple[date, date]:
    """The dates a scan covers: today and the next SCAN_DAYS_AHEAD days, inclusive."""
    return today(), today() + timedelta(days=SCAN_DAYS_AHEAD)


def parse_day(text: str = "") -> date:
    """'', today, tomorrow, sat/saturday, 2027-01-02 or 02-01-2027. Otherwise ValueError."""
    text = text.strip().lower()
    if text in ("", "today"):
        return today()
    if text == "tomorrow":
        return today() + timedelta(days=1)
    if len(text) >= 3:
        for number, name in enumerate(WEEKDAYS):
            if name.startswith(text):
                return today() + timedelta(days=(number - today().weekday()) % 7)
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    raise ValueError(f"'{text}' is not a day I recognise")


# ── Data ─────────────────────────────────────────────────────────────────────

_http = requests.Session()
_http.mount("https://", HTTPAdapter(max_retries=Retry(
    total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])))


def season_codes(count: int) -> list[str]:
    """Season codes, current first, e.g. ['2627', '2526']. BTTS_SEASON overrides the current."""
    override = os.environ.get("BTTS_SEASON")
    now = today()
    start = int(override[:2]) if override else (now.year - (now.month < 8)) % 100
    return [f"{start - i:02d}{start - i + 1:02d}" for i in range(count)]


def _read_csv(url: str) -> pd.DataFrame:
    response = _http.get(url, timeout=15)
    response.raise_for_status()
    df = pd.read_csv(StringIO(response.content.decode("utf-8-sig")))
    df.columns = df.columns.str.strip()
    df["Date"] = pd.to_datetime(df["Date"], dayfirst=True, errors="coerce")
    return df.dropna(subset=["Date", "HomeTeam", "AwayTeam"])


def load_fixtures(start: date, end: date, leagues) -> pd.DataFrame:
    """Every fixture dated start to end inclusive. Whole days, whatever the time is now."""
    df = _read_csv(f"{BASE_URL}/fixtures.csv")
    df = df[df["Div"].isin(list(leagues)) & df["Date"].dt.date.between(start, end)].copy()
    times = df["Time"] if "Time" in df.columns else pd.Series(index=df.index, dtype=object)
    df["Time"] = times.fillna("").astype(str).str.strip().replace("", "TBC")
    return df


def load_results(code: str, seasons: int = 1) -> tuple[pd.DataFrame, list[str]]:
    """Completed games, newest season first, plus warnings for any season that failed."""
    frames, warnings = [], []
    for i, season in enumerate(season_codes(seasons)):
        try:
            df = _read_csv(f"{BASE_URL}/mmz4281/{season}/{code}.csv")
            frames.append(df.assign(ThisSeason=(i == 0)))
        except Exception as error:
            # In August the new season's file may not exist yet. After that, carrying on
            # without it would quietly score teams on last season's form.
            if i == 0 and (seasons == 1 or today().month != 8):
                raise
            print(f"{code} {season}: {error}", file=sys.stderr)
            warnings.append(f"{LEAGUES[code]}: {season} results unavailable")
    if not frames:
        raise RuntimeError("no results available")
    df = pd.concat(frames, ignore_index=True)
    for col in ("FTHG", "FTAG"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df.dropna(subset=["FTHG", "FTAG"]), warnings


def get_odds(row, columns: list[str]) -> float | None:
    """First usable price from a priority list of columns."""
    for col in columns:
        price = pd.to_numeric(row.get(col), errors="coerce")
        if pd.notna(price) and price > 1:
            return round(float(price), 2)
    return None


def last_games(results, team: str, venue: str, before: date, n: int) -> pd.DataFrame | None:
    """A team's last n games at a venue ('Home'/'Away') before a date, or None if too few."""
    games = results[(results[f"{venue}Team"] == team) & (results["Date"].dt.date < before)]
    games = games.sort_values("Date", ascending=False).head(n)
    return games if len(games) == n else None


def overs_rate(games) -> float:
    return ((games["FTHG"] + games["FTAG"]) >= 3).mean()


def btts_rate(games) -> float:
    return ((games["FTHG"] > 0) & (games["FTAG"] > 0)).mean()


def btts_count(games) -> int:
    return int(((games["FTHG"] > 0) & (games["FTAG"] > 0)).sum())


def home_points(games) -> int:
    """Points won by the home side across these games."""
    return int(3 * (games["FTHG"] > games["FTAG"]).sum() + (games["FTHG"] == games["FTAG"]).sum())


# ── Signals: each takes the two teams' recent venue games and returns a summary or None ──

def check_s1(p, home, away, home_odds=None) -> str | None:
    if home is None or home["FTAG"].mean() < p["home_concedes"]:
        return None
    total = home["FTHG"] + home["FTAG"]
    leaky = (home["FTHG"] >= home["FTAG"]) & (home["FTAG"] > 0) & (total >= 3)
    flags = [
        overs_rate(home) >= p["home_overs"],
        total.mean() >= p["home_total"],
        leaky.mean() >= p["home_leaky"],
        away is not None and overs_rate(away) >= p["away_overs"],
        away is not None and away["FTAG"].mean() >= p["away_scored"],
    ]
    if sum(flags) < p["min_flags"]:
        return None
    return (f"home concedes {home['FTAG'].mean():.2f}/g, "
            f"{sum(flags)} of 5 flags (needs {p['min_flags']})")


def check_s2(p, home, away, home_odds=None) -> str | None:
    if home is None or away is None:
        return None
    if (away["FTAG"].mean() < p["away_scored"] or overs_rate(away) < p["away_overs"]
            or home["FTAG"].mean() < p["home_concedes"]):
        return None
    return (f"away scores {away['FTAG'].mean():.2f}/g, away overs {overs_rate(away):.0%}, "
            f"home concedes {home['FTAG'].mean():.2f}/g")


def check_s3(p, home, away, home_odds=None) -> str | None:
    if home is None or away is None:
        return None
    confidence = btts_rate(home) * btts_rate(away) * 100
    if confidence < p["min_confidence"]:
        return None
    if home_odds is None or home_odds < p["min_home_odds"]:
        return None
    return (f"BTTS home {btts_rate(home):.0%}, away {btts_rate(away):.0%}, "
            f"confidence {confidence:.0f}%")


def check_s4(p, home, away, home_odds=None) -> str | None:
    if home is None or away is None:
        return None
    home_n, away_n, won = btts_count(home), btts_count(away), home_points(home)
    if home_n < p["home_btts"] or away_n < p["away_btts"] or won < p["home_points"]:
        return None
    n = p["lookback"]
    return f"BTTS home {home_n}/{n}, away {away_n}/{n}, home points {won}/{3 * n}"


SIGNALS = {    # key: (name, settings by league, check)
    "S1": ("Leaky Home", S1, check_s1),
    "S2": ("Strong Away", S2, check_s2),
    "S3": ("BTTS Form", S3, check_s3),
    "S4": ("Home Form", S4, check_s4),
}
SIGNAL_LEAGUES = sorted({code for _, params, _ in SIGNALS.values() for code in params})
NOT_IN_LOOKBACK = {"S4"}    # its extra look-back picks did much worse (+7% against +38%)


def find_signals(row, results) -> list[dict]:
    """Every signal one fixture triggers, using whichever results it is given."""
    code, day = row["Div"], row["Date"].date()
    o25_odds, home_odds = get_odds(row, O25_ODDS_COLS), get_odds(row, HOME_ODDS_COLS)
    signals = []

    for key, (name, params, check) in SIGNALS.items():
        p = params.get(code)
        # A missing O2.5 price does not block a pick; it is flagged in the message instead.
        if p is None or (o25_odds is not None and o25_odds < p["floor"]):
            continue
        home = last_games(results, row["HomeTeam"], "Home", day, p["lookback"])
        away = last_games(results, row["AwayTeam"], "Away", day, p["lookback"])
        if detail := check(p, home, away, home_odds):
            signals.append({"key": key, "name": name, "tier": p.get("tier"),
                            "detail": detail, "floor": p["floor"]})
    return signals


def evaluate(row, results, lookback: bool = False) -> dict | None:
    """A pick for one fixture, or None. Look-back leaves out what the standard report shows."""
    signals = find_signals(row, results[results["ThisSeason"]])
    if lookback:
        skip = {s["key"] for s in signals} | NOT_IN_LOOKBACK
        signals = [s for s in find_signals(row, results) if s["key"] not in skip]
    if not signals:
        return None
    return {"league": LEAGUES[row["Div"]], "date": row["Date"].date(), "kickoff": row["Time"],
            "home": row["HomeTeam"], "away": row["AwayTeam"],
            "o25_odds": get_odds(row, O25_ODDS_COLS), "signals": signals}


def scan(start: date, end: date, lookback: bool = False) -> Scan:
    """Check every fixture from start to end inclusive."""
    fixtures = load_fixtures(start, end, SIGNAL_LEAGUES)
    out = Scan(fixtures=len(fixtures))
    for code, rows in fixtures.groupby("Div"):
        try:
            results, warnings = load_results(code, seasons=2 if lookback else 1)
        except Exception as error:
            print(f"{code}: {error}", file=sys.stderr)
            out.warnings.append(f"{LEAGUES[code]} not checked: results unavailable")
            continue
        out.warnings += warnings
        out.picks += filter(None, (evaluate(row, results, lookback) for _, row in rows.iterrows()))
    out.picks.sort(key=lambda p: (p["date"], p["kickoff"], p["league"], p["home"]))
    return out


# ── Telegram messages (HTML) ─────────────────────────────────────────────────

def day_label(day: date) -> str:
    return day.strftime("%a %d %b")


def has_started(pick) -> bool:
    now = datetime.now(LONDON)
    return (pick["date"] == now.date() and pick["kickoff"] != "TBC"
            and pick["kickoff"].zfill(5) <= now.strftime("%H:%M"))


def format_match(pick) -> str:
    started = " (kicked off)" if has_started(pick) else ""
    return (f"<b>{escape(pick['home'])} v {escape(pick['away'])}</b>\n"
            f"{pick['kickoff']}{started} · {pick['league']}")


def format_footer(result: Scan, noun: str = "picks") -> str:
    lines = [f"{len(result.picks)} {noun} from {result.fixtures} fixtures"]
    return "\n".join(lines + [f"⚠️ {escape(w)}" for w in result.warnings])


def format_scan(result: Scan, start: date, end: date, lookback: bool = False) -> str:
    window = day_label(start) if start == end else f"{day_label(start)} to {day_label(end)}"
    title = "↩️ Look-back extras" if lookback else "📈 Over 2.5"
    blocks, current_day = [f"<b>{title}: {window}</b>"], None
    if lookback:
        blocks[0] += "\nThese only qualify when last season's games are included."
    if not result.fixtures:
        blocks.append("No fixtures are listed for these dates yet.")
    elif not result.picks:
        blocks.append("Nothing beyond the standard report." if lookback
                      else "No qualifying matches.")

    for pick in result.picks:
        lines = []
        if start != end and pick["date"] != current_day:
            current_day = pick["date"]
            lines.append(f"<b>━━ {day_label(current_day)} ━━</b>")
        lines.append(format_match(pick))
        for s in pick["signals"]:
            tier = f", {s['tier']}" if s["tier"] else ""
            lines.append(f"{s['key']} {s['name']}{tier}: {s['detail']}")
        floor = min(s["floor"] for s in pick["signals"])
        minimum = f"min {floor:.2f}" if floor else "no minimum"
        lines.append(f"O2.5 odds {pick['o25_odds']:.2f} ({minimum})" if pick["o25_odds"]
                     else f"⚠️ No O2.5 price yet ({minimum})")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks + [format_footer(result)])


if __name__ == "__main__":
    arg = sys.argv[1] if len(sys.argv) > 1 else ""
    first, last = scan_window() if arg == "scan" else (parse_day(arg),) * 2
    lb = "lb" in sys.argv[2:]
    print(format_scan(scan(first, last, lb), first, last, lb))