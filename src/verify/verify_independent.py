import csv
import glob
import math
import os
import sys
from collections import defaultdict
from datetime import date, datetime
 
CLOSED_DOORS_START = date(2020, 3, 9)
CLOSED_DOORS_END = date(2021, 6, 30)
TOLERANCE_PTS = 0.05 
 
EXTERNAL_E0_2020_21 = {"H": 144, "D": 83, "A": 153}
 
 
def period_of(match_date: date) -> str:
    if match_date < CLOSED_DOORS_START:
        return "before_covid"
    if match_date <= CLOSED_DOORS_END:
        return "closed_doors"
    return "fans_back"
 
 
def read_bronze(bronze_dir: str):
    paths = sorted(glob.glob(os.path.join(bronze_dir, "league=*", "season=*", "*.csv")))
    if len(paths) != 20:
        sys.exit(f"ERROR: expected 20 bronze files, found {len(paths)} in {bronze_dir}")
    for path in paths:
        parts = path.split(os.sep)
        league = next(p for p in parts if p.startswith("league=")).split("=")[1]
        season = next(p for p in parts if p.startswith("season=")).split("=")[1]
        with open(path, encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                yield {
                    "league": league,
                    "season": season,
                    "date": datetime.strptime(row["Date"].strip(), "%d/%m/%Y").date(),
                    "home_goals": int(row["FTHG"]),
                    "away_goals": int(row["FTAG"]),
                    "result": row["FTR"].strip(),
                }
 
 
def main() -> None:
    bronze_dir, gold_csv = sys.argv[1], sys.argv[2]
 
    stats = defaultdict(lambda: {"matches": 0, "H": 0, "D": 0, "A": 0, "goal_diff": 0})
    season_counts = defaultdict(lambda: {"H": 0, "D": 0, "A": 0})
    total = 0
    for match in read_bronze(bronze_dir):
        total += 1
        period = period_of(match["date"])
        for key in ((match["league"], period), ("ALL", period)):
            s = stats[key]
            s["matches"] += 1
            s[match["result"]] += 1
            s["goal_diff"] += match["home_goals"] - match["away_goals"]
        season_counts[(match["league"], match["season"])][match["result"]] += 1
    print(f"raw matches read from the bronze CSV files: {total}")
 
    with open(gold_csv, newline="") as handle:
        gold = {(r["league"], r["period"]): r for r in csv.DictReader(handle)}
 
    print(f"\n{'league':<6} {'period':<13} {'matches raw/gold':>17} "
          f"{'home win % raw/gold':>21} {'goal diff raw/gold':>21}  check")
    failures = 0
    for key in sorted(stats):
        s, g = stats[key], gold.get(key)
        raw_pct = 100 * s["H"] / s["matches"]
        raw_gd = s["goal_diff"] / s["matches"]
        ok = (
            g is not None
            and int(g["matches"]) == s["matches"]
            and abs(float(g["home_win_pct"]) - raw_pct) <= TOLERANCE_PTS
            and abs(float(g["avg_goal_diff"]) - raw_gd) <= 0.0005
        )
        failures += not ok
        print(f"{key[0]:<6} {key[1]:<13} {s['matches']:>8}/{g['matches'] if g else '-':<8} "
              f"{raw_pct:>10.2f}/{g['home_win_pct'] if g else '-':<10} "
              f"{raw_gd:>10.4f}/{g['avg_goal_diff'] if g else '-':<10}  "
              f"{'OK' if ok else 'MISMATCH'}")
 
    e0 = season_counts[("E0", "2020-2021")]
    external_ok = e0 == EXTERNAL_E0_2020_21
    failures += not external_ok
    print(f"\nPremier League 2020/21 (raw data): {e0['H']} home wins, {e0['D']} draws, "
          f"{e0['A']} away wins")
    print(f"external source (premierleague.com): {EXTERNAL_E0_2020_21['H']} home wins, "
          f"{EXTERNAL_E0_2020_21['D']} draws, {EXTERNAL_E0_2020_21['A']} away wins -> "
          f"{'OK' if external_ok else 'MISMATCH'}")
 
    b, c = stats[("ALL", "before_covid")], stats[("ALL", "closed_doors")]
    p1, p2 = b["H"] / b["matches"], c["H"] / c["matches"]
    pooled = (b["H"] + c["H"]) / (b["matches"] + c["matches"])
    se = math.sqrt(pooled * (1 - pooled) * (1 / b["matches"] + 1 / c["matches"]))
    z = (p1 - p2) / se
    p_value = math.erfc(abs(z) / math.sqrt(2))
    print(f"\nhome-win rate before COVID {100 * p1:.1f}% vs closed doors {100 * p2:.1f}%: "
          f"difference {100 * (p1 - p2):.1f} points, z = {z:.2f}, p-value = {p_value:.5f}")
 
    print(f"\nVERIFICATION {'PASSED' if failures == 0 else f'FAILED ({failures} checks)'}")
    sys.exit(1 if failures else 0)
 
 
if __name__ == "__main__":
    main()