"""
Both Teams To Score ranking: the top 10 matches in the English leagues.

Confidence = home BTTS rate (last 7 home) x away BTTS rate (last 7 away), this season only.
🥇 marks high conviction: home 6+/7, away 5+/7 and home odds at or above the league's floor.

This is a list to browse. The data has no BTTS odds, so profit is untested. Over 2.5 signals are
in o25_analysis.py.

Run from the command line:  python btts_analysis.py [today|tomorrow|saturday|2027-01-02|week]
"""

import sys
from datetime import date, timedelta

from o25_analysis import (
    LEAGUES, Scan, btts_count, day_label, format_footer, format_match, get_odds,
    last_games, load_fixtures, load_results, parse_day, today,
)

LOOKBACK = 7
SHOW = 10
HIGH_HOME, HIGH_AWAY = 6, 5
# Leagues covered, with the lowest home odds for a gold. League Two golds did as well without one.
HIGH_HOME_ODDS = {"E0": 2.3, "E1": 2.3, "E2": 2.3, "E3": 1.0}
HOME_ODDS_COLS = ["B365H", "PSH", "AvgH", "BWH", "IWH"]


def evaluate(row, results) -> dict | None:
    day = row["Date"].date()
    home = last_games(results, row["HomeTeam"], "Home", day, LOOKBACK)
    away = last_games(results, row["AwayTeam"], "Away", day, LOOKBACK)
    if home is None or away is None:
        return None
    home_n, away_n = btts_count(home), btts_count(away)
    home_odds = get_odds(row, HOME_ODDS_COLS)
    gold = (home_n >= HIGH_HOME and away_n >= HIGH_AWAY
            and (home_odds or 0) >= HIGH_HOME_ODDS[row["Div"]])
    return {"league": LEAGUES[row["Div"]], "date": day, "kickoff": row["Time"],
            "home": row["HomeTeam"], "away": row["AwayTeam"], "home_odds": home_odds,
            "home_n": home_n, "away_n": away_n, "gold": gold,
            "confidence": home_n * away_n / LOOKBACK ** 2 * 100}


def week_window() -> tuple[date, date]:
    """Today to Sunday."""
    return today(), today() + timedelta(days=6 - today().weekday())


def scan(start: date, end: date) -> Scan:
    fixtures = load_fixtures(start, end, HIGH_HOME_ODDS)
    out, short = Scan(fixtures=len(fixtures)), 0
    for code, rows in fixtures.groupby("Div"):
        try:
            results, _ = load_results(code)
        except Exception as error:
            print(f"{code}: {error}", file=sys.stderr)
            out.warnings.append(f"{LEAGUES[code]} not checked: results unavailable")
            continue
        found = [evaluate(row, results) for _, row in rows.iterrows()]
        out.picks += [p for p in found if p]
        short += found.count(None)
    if short:
        out.warnings.append(f"{short} not ranked: a team has under {LOOKBACK} home or away games")
    # On equal confidence, golds go first.
    out.picks.sort(key=lambda p: (-p["confidence"], not p["gold"], p["date"], p["kickoff"],
                                  p["home"]))
    return out


def format_scan(result: Scan, start: date, end: date) -> str:
    window = day_label(start) if start == end else f"{day_label(start)} to {day_label(end)}"
    blocks = [f"<b>⚽ BTTS top {SHOW}: {window}</b>\n🥇 High conviction"]
    if not result.fixtures:
        blocks.append("No fixtures are listed for these dates yet.")
    for rank, p in enumerate(result.picks[:SHOW], 1):
        day = "" if start == end else f" · {day_label(p['date'])}"
        odds = f"{p['home_odds']:.2f}" if p["home_odds"] else "not available"
        blocks.append(f"{rank}. {'🥇 ' if p['gold'] else ''}{p['confidence']:.0f}% "
                      f"{format_match(p)}{day}\n"
                      f"BTTS home {p['home_n']}/{LOOKBACK}, away {p['away_n']}/{LOOKBACK} "
                      f"· home odds {odds}")
    return "\n\n".join(blocks + [format_footer(result, "ranked")])


if __name__ == "__main__":
    arg = sys.argv[1] if len(sys.argv) > 1 else ""
    first, last = week_window() if arg == "week" else (parse_day(arg),) * 2
    print(format_scan(scan(first, last), first, last))