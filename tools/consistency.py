#!/usr/bin/env python3
"""Consistency of K prep runs made from one frozen 00-snapshot.json (proof claim 1).

Spec: 05-package/PROOF-HARNESS-2026-11-12.md component 2. Stdlib only, Python
3.9+, read only (writes only --out). No network, no model call.

Parts (each 0 to 1) and their weights in the score:

  part                  weight  what it measures
  candidates_jaccard    0.30    mean pairwise Jaccard of the candidate sets,
                                one key per candidate = symbol plus direction
  direction_agreement   0.15    per symbol listed in at least two runs: share of
                                those runs that hold the most common direction
                                (long, short, or both when a run lists the two)
  levels_spread         0.20    per key in at least two runs, for key_level, stop
                                and target: spread = (max - min) / R unit, the R
                                unit being the median |limit - stop| of that key;
                                field score = max(0, 1 - spread / 0.5), so a
                                spread of 0.5R or more scores 0
  grade_agreement       0.10    per key in at least two runs: share of the most
                                common grade
  verdict_agreement     0.10    mean of: share of the most common verdict.bias,
                                share of the most common verdict.ideas_count
  checker_pass_rate     0.15    share of runs where tools/check_run.py exits 0

  score = sum(weight * value) / sum(weight) over the parts that have something
  to compare (n > 0); a part with n = 0 (for example no key in two runs) is left
  out and the weights used are listed in the output. Weights sum to 1.

Not scored, reported: stage times from run.json timing (seconds per stage,
mean, min, max, spread), total and slowest stage per run, and whether every run
holds a byte identical 00-snapshot.json (the frozen input).

Usage:
  python3 tools/consistency.py --runs runs/<id1>,runs/<id2>,... [--out consistency.json]
      [--checker tools/check_run.py | --no-check]
  python3 tools/consistency.py --selftest
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from itertools import combinations

VERSION = "1.0"
HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE_DIR = os.path.join(HERE, "fixtures", "consistency")
WEIGHTS = {
    "candidates_jaccard": 0.30,
    "direction_agreement": 0.15,
    "levels_spread": 0.20,
    "grade_agreement": 0.10,
    "verdict_agreement": 0.10,
    "checker_pass_rate": 0.15,
}
SPREAD_TOL_R = 0.5
NUM = re.compile(r"-?\d+(?:[.,]\d+)?")
STAGES = ["01-intake", "02-market", "03-scout", "04-gate", "05-report"]


def num(v):
    if isinstance(v, (int, float)):
        return float(v)
    m = NUM.search(str(v).replace("'", "")) if v is not None else None
    return float(m.group(0).replace(",", ".")) if m else None


def r6(x):
    return None if x is None else round(x, 6)


def load_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def norm_symbol(s):
    return re.sub(r"[^A-Z0-9]", "", str(s or "").upper())


def modal_share(values):
    if not values:
        return None
    counts = {}
    for v in values:
        counts[v] = counts.get(v, 0) + 1
    return max(counts.values()) / float(len(values))


def mean(xs):
    return sum(xs) / float(len(xs)) if xs else None


def median(xs):
    xs = sorted(xs)
    n = len(xs)
    if not n:
        return None
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


def parse_ts(s):
    try:
        d = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None
    return d if d.tzinfo else None


# ---------------------------------------------------------------- one run

def load_run(path):
    rid = os.path.basename(os.path.normpath(path))
    info = load_json(os.path.join(path, "run.json")) or {}
    gate = load_json(os.path.join(path, "04-gate.json"))
    src = "04-gate.json"
    if not isinstance(gate, dict):
        gate = load_json(os.path.join(path, "report.json"))
        src = "report.json" if isinstance(gate, dict) else None
    gate = gate if isinstance(gate, dict) else {}
    cands, dup = {}, []
    for c in gate.get("candidates") or []:
        if not isinstance(c, dict):
            continue
        key = (norm_symbol(c.get("symbol")), str(c.get("direction", "")).lower())
        if key in cands:
            dup.append("%s %s" % key)
            continue
        cands[key] = c
    snap = os.path.join(path, "00-snapshot.json")
    sha = None
    if os.path.isfile(snap):
        with open(snap, "rb") as f:
            sha = hashlib.sha256(f.read()).hexdigest()
    return {"id": rid, "path": path, "info": info if isinstance(info, dict) else {}, "source": src,
            "candidates": cands, "duplicates": dup, "verdict": gate.get("verdict") if isinstance(gate.get("verdict"), dict) else None,
            "snapshot_sha256": sha}


def stage_rows(info):
    timing = info.get("timing") if isinstance(info.get("timing"), dict) else {}
    stages = info.get("stages") if isinstance(info.get("stages"), dict) else {}
    out = {}
    for s in sorted(set(timing) | set(k for k, v in stages.items() if isinstance(v, dict))):
        row = timing.get(s) if isinstance(timing.get(s), dict) else stages.get(s)
        if not isinstance(row, dict):
            continue
        a, b = parse_ts(row.get("started_at")), parse_ts(row.get("finished_at"))
        out[s] = {"start": a, "end": b, "seconds": (b - a).total_seconds() if a and b else None}
    return out


# ---------------------------------------------------------------- parts

def part_jaccard(runs):
    pairs, raw = [], []
    for a, b in combinations(runs, 2):
        sa, sb = set(a["candidates"]), set(b["candidates"])
        j = 1.0 if not sa and not sb else len(sa & sb) / float(len(sa | sb))
        raw.append(j)
        pairs.append({"runs": [a["id"], b["id"]], "jaccard": r6(j)})
    return {"value": mean(raw), "n": len(pairs), "pairs": pairs}


def part_direction(runs):
    per_run = []
    for r in runs:
        d = {}
        for sym, direction in r["candidates"]:
            d.setdefault(sym, set()).add(direction)
        per_run.append({s: "both" if len(v) > 1 else next(iter(v)) for s, v in d.items()})
    syms = sorted(set(s for d in per_run for s in d))
    rows, raw = [], []
    for s in syms:
        vals = [d[s] for d in per_run if s in d]
        if len(vals) >= 2:
            raw.append(modal_share(vals))
            rows.append({"symbol": s, "directions": vals, "agreement": r6(raw[-1])})
    return {"value": mean(raw), "n": len(rows), "symbols": rows}


def shared_keys(runs):
    keys = sorted(set(k for r in runs for k in r["candidates"]))
    return [(k, [r for r in runs if k in r["candidates"]]) for k in keys
            if sum(1 for r in runs if k in r["candidates"]) >= 2]


def part_levels(runs):
    rows, scores = [], []
    for key, rs in shared_keys(runs):
        units = []
        for r in rs:
            c = r["candidates"][key]
            lim, stp = num(c.get("limit")), num(c.get("stop"))
            if lim is not None and stp is not None and lim != stp:
                units.append(abs(lim - stp))
        unit = median(units)
        row = {"key": "%s %s" % key, "runs": [r["id"] for r in rs], "r_unit": r6(unit)}
        if not unit:
            row["note"] = "no limit and stop to set the R unit"
            rows.append(row)
            continue
        for field in ("key_level", "stop", "target"):
            vals = [num(r["candidates"][key].get(field)) for r in rs]
            vals = [x for x in vals if x is not None]
            if len(vals) < 2:
                row[field] = {"values": vals, "spread_r": None}
                continue
            spread = (max(vals) - min(vals)) / unit
            sc = max(0.0, 1.0 - spread / SPREAD_TOL_R)
            scores.append(sc)
            row[field] = {"values": vals, "spread_r": r6(spread), "score": r6(sc)}
        rows.append(row)
    return {"value": mean(scores), "n": len(scores), "tolerance_r": SPREAD_TOL_R, "keys": rows}


def part_grade(runs):
    rows, raw = [], []
    for key, rs in shared_keys(runs):
        g = [str(r["candidates"][key].get("grade") or "none") for r in rs]
        raw.append(modal_share(g))
        rows.append({"key": "%s %s" % key, "grades": g, "agreement": r6(raw[-1])})
    return {"value": mean(raw), "n": len(rows), "keys": rows}


def part_verdict(runs):
    vs = [r["verdict"] for r in runs if r["verdict"]]
    if len(vs) < 2:
        return {"value": None, "n": 0, "note": "fewer than two runs with a verdict"}
    bias = [str(v.get("bias")) for v in vs]
    ideas = [str(v.get("ideas_count")) for v in vs]
    b, i = modal_share(bias), modal_share(ideas)
    return {"value": (b + i) / 2.0, "n": len(vs), "bias": bias, "bias_agreement": r6(b),
            "ideas_count": ideas, "ideas_count_agreement": r6(i)}


def run_checker(checker, path):
    try:
        p = subprocess.run([sys.executable, checker, os.path.abspath(path)], capture_output=True, text=True,
                           timeout=180, cwd=os.path.dirname(os.path.dirname(os.path.abspath(checker))))
    except (OSError, subprocess.TimeoutExpired) as e:
        return {"passed": False, "exit": None, "result": "checker error: %s" % e}
    lines = [x for x in (p.stdout or "").splitlines() if x.startswith("RESULT")]
    fails = [x for x in (p.stdout or "").splitlines() if x.startswith("FAIL")]
    return {"passed": p.returncode == 0, "exit": p.returncode, "result": lines[-1] if lines else None,
            "fails": fails[:10]}


def part_checker(runs, checker):
    if not checker:
        return {"value": None, "n": 0, "note": "--no-check"}
    if not os.path.isfile(checker):
        return {"value": None, "n": 0, "note": "checker not found: %s" % checker}
    rows = []
    for r in runs:
        res = run_checker(checker, r["path"])
        res["run"] = r["id"]
        rows.append(res)
    v = sum(1 for x in rows if x["passed"]) / float(len(rows))
    return {"value": v, "n": len(rows), "checker": os.path.basename(checker), "runs": rows}


def stage_times(runs):
    per_run, by_stage = [], {}
    for r in runs:
        rows = stage_rows(r["info"])
        secs = {s: v["seconds"] for s, v in rows.items()}
        starts = [v["start"] for v in rows.values() if v["start"]]
        ends = [v["end"] for v in rows.values() if v["end"]]
        total = (max(ends) - min(starts)).total_seconds() if starts and ends else None
        known = {s: x for s, x in secs.items() if x is not None}
        slow = max(sorted(known), key=lambda s: known[s]) if known else None
        per_run.append({"run": r["id"], "stages_s": secs, "total_s": total, "slowest": slow})
        for s, x in known.items():
            by_stage.setdefault(s, []).append(x)
    summary = {}
    for s in sorted(by_stage):
        xs = by_stage[s]
        summary[s] = {"n": len(xs), "mean_s": r6(sum(xs) / len(xs)), "min_s": min(xs), "max_s": max(xs),
                      "spread_s": max(xs) - min(xs)}
    totals = [x["total_s"] for x in per_run if x["total_s"] is not None]
    tot = {"n": len(totals), "mean_s": r6(sum(totals) / len(totals)) if totals else None,
           "min_s": min(totals) if totals else None, "max_s": max(totals) if totals else None}
    return {"per_run": per_run, "per_stage": summary, "total": tot}


# ---------------------------------------------------------------- all

def consistency(paths, checker=None):
    if len(paths) < 2:
        raise ValueError("consistency needs at least two runs (K >= 2)")
    runs = [load_run(p) for p in paths]
    parts = {
        "candidates_jaccard": part_jaccard(runs),
        "direction_agreement": part_direction(runs),
        "levels_spread": part_levels(runs),
        "grade_agreement": part_grade(runs),
        "verdict_agreement": part_verdict(runs),
        "checker_pass_rate": part_checker(runs, checker),
    }
    used = {k: WEIGHTS[k] for k, p in parts.items() if p["n"] > 0 and p["value"] is not None}
    wsum = sum(used.values())
    score = sum(used[k] * parts[k]["value"] for k in used) / wsum if wsum else None
    for k, p in parts.items():
        p["value"] = r6(p["value"])
        p["weight"] = WEIGHTS[k]
        p["scored"] = k in used
    shas = [r["snapshot_sha256"] for r in runs]
    notes = []
    if None in shas:
        notes.append("a run has no 00-snapshot.json; the frozen input is not proven")
    elif len(set(shas)) > 1:
        notes.append("the runs hold different 00-snapshot.json files; they were not made from one frozen snapshot")
    for r in runs:
        if r["source"] is None:
            notes.append("%s: no 04-gate.json or report.json" % r["id"])
        if r["duplicates"]:
            notes.append("%s: duplicate candidate keys %s (first kept)" % (r["id"], ", ".join(r["duplicates"])))
    return {
        "tool": "consistency.py", "version": VERSION, "k": len(runs), "runs": [r["id"] for r in runs],
        "score": r6(score), "weights": WEIGHTS, "weights_used": {k: r6(v / wsum) for k, v in used.items()} if wsum else {},
        "parts": parts,
        "snapshot": {"same": bool(shas) and None not in shas and len(set(shas)) == 1, "sha256": shas},
        "stage_times": stage_times(runs),
        "candidate_source": {r["id"]: r["source"] for r in runs},
        "notes": notes,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description="Consistency score of K prep runs from one frozen snapshot.")
    ap.add_argument("--runs", help="comma separated run folders")
    ap.add_argument("--out", help="write the JSON here (default: stdout only)")
    ap.add_argument("--checker", default=os.path.join(HERE, "check_run.py"))
    ap.add_argument("--no-check", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    if not a.runs:
        ap.error("--runs is required")
    paths = [p.strip() for p in a.runs.split(",") if p.strip()]
    doc = consistency(paths, None if a.no_check else a.checker)
    text = json.dumps(doc, indent=1, default=str)
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text + "\n")
    print(text)
    return 0


# ---------------------------------------------------------------- selftest

def selftest():
    fails, count = [], [0]

    def ok(cond, label):
        count[0] += 1
        if not cond:
            fails.append(label)
        print("%s %s" % ("ok  " if cond else "FAIL", label))

    def near(x, y, tol=1e-6):
        return x is not None and y is not None and abs(x - y) <= tol

    ok(abs(sum(WEIGHTS.values()) - 1.0) < 1e-12, "weights sum to 1")
    if not os.path.isdir(FIXTURE_DIR):
        print("SKIP fixtures/consistency not shipped; replay checks skipped")
    else:
            base = os.path.join(FIXTURE_DIR, "runs")
            A, B, C = (os.path.join(base, x) for x in ("2026-11-12-prep", "2026-11-12-prep-2", "2026-11-12-prep-3"))
            stub = os.path.join(FIXTURE_DIR, "stub_check.py")
            doc = consistency([A, B, C], stub)
            P = doc["parts"]
            # hand check, three runs:
            #   A {BTC long, ETH short}, B {BTC long, ETH short}, C {BTC long, ETH long}
            #   Jaccard AB 1, AC 1/3, BC 1/3 -> 5/9
            #   direction: BTC long x3 -> 1; ETH short, short, long -> 2/3; mean 5/6
            #   levels, R unit 1.2 (BTC) and 0.6 (ETH short):
            #     BTC key 100,100,100.3 -> 0.25R -> 0.5; stop 99,99,99.3 -> 0.25R -> 0.5; target 103,103.6,103.5 -> 0.5R -> 0
            #     ETH short all equal -> 1, 1, 1; mean (0.5 + 0.5 + 0 + 3) / 6 = 2/3
            #   grade: BTC A,A,A -> 1; ETH short B,A -> 1/2; mean 3/4
            #   verdict: bias two_sided, two_sided, long -> 2/3; ideas 2,2,2 -> 1; mean 5/6
            #   checker (stub): A pass, B pass, C fail -> 2/3
            #   score = 0.30*5/9 + 0.15*5/6 + 0.20*2/3 + 0.10*3/4 + 0.10*5/6 + 0.15*2/3 = 82/120 = 41/60
            ok(near(P["candidates_jaccard"]["value"], 5 / 9.0), "jaccard 5/9 (AB 1, AC 1/3, BC 1/3)")
            ok(near(P["direction_agreement"]["value"], 5 / 6.0), "direction agreement 5/6 (ETH short short long)")
            ok(near(P["levels_spread"]["value"], 2 / 3.0) and P["levels_spread"]["n"] == 6,
               "levels: BTC key and stop 0.25R, target 0.5R; ETH equal; score 2/3 over 6 fields")
            btc = [k for k in P["levels_spread"]["keys"] if k["key"] == "BTCUSDT long"][0]
            ok(near(btc["r_unit"], 1.2) and near(btc["target"]["spread_r"], 0.5), "levels: BTC R unit 1.2, target spread 0.5R")
            ok(near(P["grade_agreement"]["value"], 0.75), "grade agreement 3/4")
            ok(near(P["verdict_agreement"]["value"], 5 / 6.0), "verdict agreement 5/6 (bias 2/3, ideas 1)")
            ok(near(P["checker_pass_rate"]["value"], 2 / 3.0) and [x["passed"] for x in P["checker_pass_rate"]["runs"]] == [True, True, False],
               "checker pass rate 2/3 (the third run fails)")
            ok(near(doc["score"], 41 / 60.0), "score 41/60 = 0.683333 (hand checked): %s" % doc["score"])
            ok(doc["snapshot"]["same"] is True, "frozen snapshot: the three 00-snapshot.json are byte identical")
            st = doc["stage_times"]
            ok(st["per_stage"]["02-market"] == {"n": 3, "mean_s": 180.0, "min_s": 120.0, "max_s": 240.0, "spread_s": 120.0}
               and [x["total_s"] for x in st["per_run"]] == [600.0, 660.0, 720.0] and st["per_run"][2]["slowest"] == "02-market",
               "stage times: 02-market 2, 3, 4 minutes; totals 10, 11, 12 minutes; slowest stage")
            same = consistency([A, A], stub)
            ok(near(same["score"], 1.0), "the same run twice scores 1.0")
            nochk = consistency([A, B, C], None)
            w = sum(WEIGHTS[k] for k in WEIGHTS if k != "checker_pass_rate")
            want = (0.30 * 5 / 9.0 + 0.15 * 5 / 6.0 + 0.20 * 2 / 3.0 + 0.10 * 0.75 + 0.10 * 5 / 6.0) / w
            ok(near(nochk["score"], want) and "checker_pass_rate" not in nochk["weights_used"],
               "--no-check: the checker part is left out and the weights are rescaled (%s)" % nochk["score"])
            ok(abs(sum(nochk["weights_used"].values()) - 1.0) < 1e-5, "weights used sum to 1")
            try:
                consistency([A], stub)
                ok(False, "K = 1 is refused")
            except ValueError:
                ok(True, "K = 1 is refused")
            print("example " + json.dumps({k: doc[k] for k in ("k", "runs", "score", "weights_used")}))
            print("example parts " + json.dumps({k: {"value": v["value"], "n": v["n"], "weight": v["weight"]}
                                                 for k, v in doc["parts"].items()}))
    print("RESULT: %s (%d/%d checks)" % ("PASS" if not fails else "FAIL", count[0] - len(fails), count[0]))
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
