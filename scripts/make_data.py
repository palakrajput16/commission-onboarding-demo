"""Creates three fictional customers with faults planted on purpose. All data is synthetic."""
import json, random
from datetime import date, timedelta
from pathlib import Path
import pandas as pd

DATA = Path(__file__).resolve().parents[1] / "data"

def deals(seed, prefix, reps, n=200):
    rnd = random.Random(seed)
    rows = [[f"{prefix}-{i:04d}", rnd.choice(reps),
             date(2026, 7, 1) + timedelta(rnd.randrange(92)),
             rnd.randrange(1000, 20000) + rnd.choice([0, .5, .75]),
             "Closed Won" if rnd.random() < .85 else "Open"] for i in range(n)]
    rows[3][1] = "UNKNOWN"              # rep not on the roster
    rows[7][3] = -500.0                 # negative amount
    rows[11][2] = None                  # missing date
    rows[15][0] = ""                    # missing deal id
    for r in rows[:20]:
        r[4] = "Closed Won"             # keep planted faults in scope
    rows.append(list(rows[20]))         # exact duplicate
    rows[-1][4] = rows[20][4] = "Closed Won"
    return rows

def write(out=DATA):
    out = Path(out); out.mkdir(exist_ok=True)
    day = lambda d, f: d.strftime(f) if d else ""
    a = deals(1, "AC", ["A1", "A2", "A3"])
    pd.DataFrame([[r[0], r[1], day(r[2], "%Y-%m-%d"), r[3], r[4]] for r in a],
        columns=["opp_id", "owner", "closed_on", "value", "stage"]).to_csv(out / "acme.csv", index=False)
    g = deals(2, "GX", ["G1", "G2", "G3"])
    pd.DataFrame([[r[0], r[1], day(r[2], "%d/%m/%Y"), f"{r[3]:,.2f}", r[4]] for r in g],
        columns=["Deal Ref", "Seller Code", "Signed Date", "Net Amount", "Status"]).to_excel(out / "globex.xlsx", index=False)
    i = deals(3, "IN", ["I1", "I2", "I3"])
    (out / "initech.json").write_text(json.dumps({"results": [
        {"id": r[0], "rep": r[1], "date": day(r[2], "%m-%d-%Y"), "amt": r[3], "state": r[4]} for r in i]}))

if __name__ == "__main__":
    write()
    print("Wrote data to", DATA)
