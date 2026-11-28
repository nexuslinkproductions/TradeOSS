#!/usr/bin/env python3
"""Journal statistics for journal/trades.jsonl (read only, stdlib, Python 3.9+).

Spec: 05-package/UPGRADE-2026-11-12.md section 3 and references/quant/RECONCILE.md
(cards 1.2, 2.1, 2.2, 8.5, 5.2). Prints one JSON object to stdout; the debrief
copies it into its stats block.

Input rows are JSON objects per line. Only rows with a numeric `result_r`
count. `date` (YYYY-MM-DD) filters with --from/--to when present.

Statistics:
  n                    trades counted
  win_rate             wins / n (r > 0)
  loss_rate            losses / n (r < 0)
  scratch_rate         scratches / n (r == 0)
  avg_win_r            mean of positive result_r
  avg_loss_r           mean of |negative result_r| (positive magnitude)
  expectancy_r         plain mean of result_r; equals
                       p_win * avg_win - p_loss * avg_loss with p_loss the
                       share of trades below 0 (0R trades are neither)
  mean_r               mean of all result_r
  se_mean_r            sample std of R / sqrt(n)
  t_value              mean_r / se_mean_r
  max_drawdown_r       largest peak-to-trough drop of cumulative R, in R
  worst_day_r          smallest sum of R per calendar day
  autocorr_lag1_r      lag-1 autocorrelation of R in date order

An empty or tiny journal prints n and nulls with a note; it never crashes.

Usage:
  python3 tools/journal_stats.py --journal journal/trades.jsonl [--from DATE --to DATE]
  python3 tools/journal_stats.py --selftest
"""
import argparse
import json
import math
import os
import statistics
import sys

VERSION = "1.0"


def load_trades(path, date_from=None, date_to=None):
    rows = []
    skipped = 0
    with open(path, "r", encoding="utf-8") as fh:
        for n, line in enumerate(fh, 1):
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except ValueError:
                skipped += 1
                continue
            if not isinstance(obj, dict):
                skipped += 1
                continue
            r = obj.get("result_r")
            try:
                r = float(r)
            except (TypeError, ValueError):
                skipped += 1
                continue
            d = obj.get("date") or obj.get("exit_date") or ""
            if date_from and d and d < date_from:
                continue
            if date_to and d and d > date_to:
                continue
            rows.append({"date": str(d), "r": r, "order": n})
    rows.sort(key=lambda x: (x["date"], x["order"]))
    return rows, skipped


def compute(rows):
    n = len(rows)
    out = {
        "n": n,
        "win_rate": None, "loss_rate": None, "scratch_rate": None,
        "avg_win_r": None, "avg_loss_r": None,
        "expectancy_r": None, "mean_r": None, "se_mean_r": None,
        "t_value": None, "max_drawdown_r": None, "worst_day_r": None,
        "autocorr_lag1_r": None,
    }
    if n == 0:
        out["note"] = "empty journal: no trades with a numeric result_r"
        return out
    rs = [x["r"] for x in rows]
    wins = [r for r in rs if r > 0]
    losses = [r for r in rs if r < 0]
    out["wins"] = len(wins)
    out["losses"] = len(losses)
    out["scratches"] = n - len(wins) - len(losses)
    p = len(wins) / n
    out["win_rate"] = round(p, 6)
    out["loss_rate"] = round(len(losses) / n, 6)
    out["scratch_rate"] = round(out["scratches"] / n, 6)
    avg_win = statistics.mean(wins) if wins else None
    avg_loss = statistics.mean([-r for r in losses]) if losses else None
    out["avg_win_r"] = round(avg_win, 6) if avg_win is not None else None
    out["avg_loss_r"] = round(avg_loss, 6) if avg_loss is not None else None
    mean_r = statistics.mean(rs)
    out["mean_r"] = round(mean_r, 6)
    # plain mean: scratches count as 0, never as losses
    out["expectancy_r"] = round(mean_r, 6)
    if n >= 2:
        sd = statistics.stdev(rs)
        se = sd / math.sqrt(n) if sd else 0.0
        out["se_mean_r"] = round(se, 6)
        out["t_value"] = round(mean_r / se, 4) if se else None
    else:
        out["note"] = "n=1: standard error, t and autocorrelation need more trades"
    # max drawdown on cumulative R in date order
    cum = 0.0
    peak = 0.0
    dd = 0.0
    for r in rs:
        cum += r
        peak = max(peak, cum)
        dd = max(dd, peak - cum)
    out["max_drawdown_r"] = round(dd, 6)
    # worst day
    by_day = {}
    for x in rows:
        by_day[x["date"]] = by_day.get(x["date"], 0.0) + x["r"]
    out["worst_day_r"] = round(min(by_day.values()), 6) if by_day else None
    out["best_day_r"] = round(max(by_day.values()), 6) if by_day else None
    # lag-1 autocorrelation of R
    if n >= 3:
        xs, ys = rs[:-1], rs[1:]
        mx, my = statistics.mean(xs), statistics.mean(ys)
        cov = sum((xs[i] - mx) * (ys[i] - my) for i in range(len(xs)))
        vx = sum((x - mx) ** 2 for x in xs)
        vy = sum((y - my) ** 2 for y in ys)
        out["autocorr_lag1_r"] = round(cov / math.sqrt(vx * vy), 4) if vx > 0 and vy > 0 else None
    return out


def journal_stats(path, date_from=None, date_to=None):
    if not os.path.isfile(path):
        return {"n": 0, "note": "journal file not found: %s" % path,
                "win_rate": None, "loss_rate": None, "scratch_rate": None,
        "avg_win_r": None, "avg_loss_r": None,
                "expectancy_r": None, "mean_r": None, "se_mean_r": None,
                "t_value": None, "max_drawdown_r": None, "worst_day_r": None,
                "autocorr_lag1_r": None}
    rows, skipped = load_trades(path, date_from, date_to)
    out = compute(rows)
    out["skipped_rows"] = skipped
    if date_from or date_to:
        out["filter"] = {"from": date_from, "to": date_to}
    out["tool"] = "journal_stats.py"
    out["version"] = VERSION
    return out


def selftest():
    import tempfile
    results = []

    def check(name, cond, detail=""):
        results.append((name, bool(cond)))
        print(("PASS" if cond else "FAIL"), name, ("- " + str(detail) if detail else ""))

    # small known set, hand-checked:
    # day1: +2, -1 ; day2: +1, -1 ; day3: +0.5  -> n=5, wins=3, p=0.6
    # avg_win = (2+1+0.5)/3 = 1.166667 ; avg_loss = (1+1)/2 = 1.0
    # E[R] = 0.6*1.166667 - 0.4*1.0 = 0.3
    # cum R: 2,1,2,1,1.5 -> max drawdown 0
    trades = [
        {"date": "2026-11-02", "result_r": 2.0},
        {"date": "2026-11-02", "result_r": -1.0},
        {"date": "2026-11-03", "result_r": 1.0},
        {"date": "2026-11-03", "result_r": -1.0},
        {"date": "2026-11-04", "result_r": 0.5},
    ]
    with tempfile.TemporaryDirectory() as td:
        jp = os.path.join(td, "trades.jsonl")
        with open(jp, "w", encoding="utf-8") as fh:
            for t in trades:
                fh.write(json.dumps(t) + "\n")
            fh.write("not json\n")
            fh.write(json.dumps({"date": "2026-11-05"}) + "\n")  # no result_r -> skipped
        out = journal_stats(jp)
    check("n counts only numeric result_r", out["n"] == 5, out["n"])
    check("skipped_rows counts bad lines", out["skipped_rows"] == 2, out["skipped_rows"])
    check("win_rate", abs(out["win_rate"] - 0.6) < 1e-6, out["win_rate"])
    check("avg_win_r", abs(out["avg_win_r"] - 1.166667) < 1e-5, out["avg_win_r"])
    check("avg_loss_r", abs(out["avg_loss_r"] - 1.0) < 1e-6, out["avg_loss_r"])
    check("expectancy hand-checked", abs(out["expectancy_r"] - 0.3) < 1e-4, out["expectancy_r"])
    check("loss_rate", abs(out["loss_rate"] - 0.4) < 1e-6, out["loss_rate"])
    check("scratch_rate", abs(out["scratch_rate"] - 0.0) < 1e-6, out["scratch_rate"])
    check("mean_r", abs(out["mean_r"] - 0.3) < 1e-6, out["mean_r"])
    # cum R: 2,1,2,1,1.5 -> peak 2, trough-after-peak 1 -> DD 1.0
    # day sums: +1, 0, +0.5 -> worst day 0.0
    check("max_drawdown hand-checked", abs(out["max_drawdown_r"] - 1.0) < 1e-6, out["max_drawdown_r"])
    check("worst_day_r", abs(out["worst_day_r"] - 0.0) < 1e-6, out["worst_day_r"])
    check("se/t present for n>=2", out["se_mean_r"] is not None and out["t_value"] is not None)

    # drawdown case: +1, -2, +1, -1, +1 across days
    trades2 = [
        {"date": "2026-11-02", "result_r": 1.0},
        {"date": "2026-11-03", "result_r": -2.0},
        {"date": "2026-11-04", "result_r": 1.0},
        {"date": "2026-11-05", "result_r": -1.0},
        {"date": "2026-11-06", "result_r": 1.0},
    ]
    with tempfile.TemporaryDirectory() as td:
        jp = os.path.join(td, "t.jsonl")
        with open(jp, "w", encoding="utf-8") as fh:
            for t in trades2:
                fh.write(json.dumps(t) + "\n")
        out2 = journal_stats(jp)
    # cum: 1,-1,0,-1,0 ; peak 1, trough -1 -> DD 2
    check("max_drawdown hand-checked", abs(out2["max_drawdown_r"] - 2.0) < 1e-6, out2["max_drawdown_r"])
    check("worst day -2", abs(out2["worst_day_r"] - (-2.0)) < 1e-6, out2["worst_day_r"])
    # autocorr on alternating +- series is strongly negative
    check("autocorr_lag1 present", out2["autocorr_lag1_r"] is not None, out2["autocorr_lag1_r"])

    # scratch case: +1, -1, 0 -> mean 0; old formula would give -0.333
    trades_s = [{"date": "2026-11-02", "result_r": 1.0},
                {"date": "2026-11-03", "result_r": -1.0},
                {"date": "2026-11-04", "result_r": 0.0}]
    with tempfile.TemporaryDirectory() as td:
        jp = os.path.join(td, "s.jsonl")
        with open(jp, "w", encoding="utf-8") as fh:
            for t in trades_s:
                fh.write(json.dumps(t) + "\n")
        outs = journal_stats(jp)
    check("expectancy counts 0R as zero not loss",
          abs(outs["expectancy_r"] - 0.0) < 1e-6, outs["expectancy_r"])
    check("scratch_rate 1/3", abs(outs["scratch_rate"] - 1.0 / 3.0) < 1e-6,
          outs["scratch_rate"])
    check("loss_rate 1/3", abs(outs["loss_rate"] - 1.0 / 3.0) < 1e-6,
          outs["loss_rate"])

    # date filter
    with tempfile.TemporaryDirectory() as td:
        jp = os.path.join(td, "t.jsonl")
        with open(jp, "w", encoding="utf-8") as fh:
            for t in trades:
                fh.write(json.dumps(t) + "\n")
        out3 = journal_stats(jp, date_from="2026-11-03")
    check("date filter from", out3["n"] == 3, out3["n"])

    # empty and missing
    with tempfile.TemporaryDirectory() as td:
        ep = os.path.join(td, "empty.jsonl")
        open(ep, "w").close()
        oe = journal_stats(ep)
        om = journal_stats(os.path.join(td, "missing.jsonl"))
    check("empty journal n=0 nulls note", oe["n"] == 0 and oe["expectancy_r"] is None and "note" in oe)
    check("missing journal n=0 note", om["n"] == 0 and "not found" in om.get("note", ""))

    fails = [r for r in results if not r[1]]
    print("RESULT: %s (%d/%d checks)" % ("PASS" if not fails else "FAIL", len(results) - len(fails), len(results)))
    return 0 if not fails else 1


def main():
    ap = argparse.ArgumentParser(description="Journal statistics -> JSON on stdout")
    ap.add_argument("--journal", help="path to journal/trades.jsonl")
    ap.add_argument("--from", dest="date_from", help="YYYY-MM-DD inclusive")
    ap.add_argument("--to", dest="date_to", help="YYYY-MM-DD inclusive")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()
    if args.selftest:
        return selftest()
    if not args.journal:
        ap.error("--journal is required")
    print(json.dumps(journal_stats(args.journal, args.date_from, args.date_to), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
