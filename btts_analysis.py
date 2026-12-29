"""
Both Teams To Score ranking: the 10 most likely matches in the top English leagues.

Confidence = home BTTS rate (last 7 home) x away BTTS rate (last 7 away), this season only.
  🥇 High conviction    home 6+/7, away 5+/7 and home odds of 2.30 or more
  🥈 Medium conviction  both 5+/7

This is a ranking to browse, not a signal. S3 in o25_analysis.py has its own settings per league.
Run from the command line:  python btts_analysis.py [today|tomorrow|saturday|2027-01-02]
"""

import sys
from datetime import date

from o25_analysis import (
    LEAGUES, Scan, btts_rate, day_label, format_footer, format_match, get_odds,
    last_games, load_fixtures, load_results, parse_day,
)

BTTS_LEAGUES = ["E0", "E1", "E2", "E3"]    # any code from LEAGUES can be added
LOOKBACK = 7
SHOW = 10
HIGH_HOME, HIGH_AWAY, HIGH_HOME_ODDS = 6, 5, 2.3
MEDIUM = 5
HOME_ODDS_COLS = ["B365H", "PSH", "AvgH", "BWH", "IWH"]


def evaluate(row, results) -> dict | None:
    day = row["Date"].date()
    home = last_games(results, row["HomeTeam"], "Home", day, LOOKBACK)
    away = last_games(results, row["AwayTeam"], "Away", day, LOOKBACK)
    if home is None or away is None:
        return None
    home_n, away_n = round(btts_rate(home) * LOOKBACK), round(btts_rate(away) * LOOKBACK)
    home_odds = get_odds(row, HOME_ODDS_COLS)
    if home_n >= HIGH_HOME and away_n >= HIGH_AWAY and (home_odds or 0) >= HIGH_HOME_ODDS:
        medal = "🥇 "
    elif home_n >= MEDIUM and away_n >= MEDIUM:
        medal = "🥈 "
    else:
        medal = ""
    return {"league": LEAGUES[row["Div"]], "date": day, "kickoff": row["Time"],
            "home": row["HomeTeam"], "away": row["AwayTeam"], "home_odds": home_odds,
            "home_n": home_n, "away_n": away_n, "medal": medal,
            "confidence": home_n * away_n / LOOKBACK ** 2 * 100}


def scan(day: date) -> Scan:
    fixtures = load_fixtures(day, day, BTTS_LEAGUES)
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
    # On equal confidence: gold, then silver, then no medal.
    out.picks.sort(key=lambda p: (-p["confidence"], ["🥇 ", "🥈 ", ""].index(p["medal"]),
                                  p["kickoff"], p["home"]))
    return out


def format_scan(result: Scan, day: date) -> str:
    blocks = [f"<b>⚽ BTTS top {SHOW}: {day_label(day)}</b>\n🥇 High conviction · 🥈 Medium conviction"]
    if not result.fixtures:
        blocks.append("No fixtures are listed for this date yet.")
    for rank, p in enumerate(result.picks[:SHOW], 1):
        odds = f"{p['home_odds']:.2f}" if p["home_odds"] else "not available"
        blocks.append(f"{rank}. {p['medal']}{p['confidence']:.0f}% {format_match(p)}\n"
                      f"BTTS home {p['home_n']}/{LOOKBACK}, away {p['away_n']}/{LOOKBACK} "
                      f"· home odds {odds}")
    return "\n\n".join(blocks + [format_footer(result, "ranked")])


if __name__ == "__main__":
    target = parse_day(sys.argv[1] if len(sys.argv) > 1 else "")
    print(format_scan(scan(target), target))