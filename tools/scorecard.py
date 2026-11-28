#!/usr/bin/env python3
"""Weekly desk scorecard: one self contained HTML page. Stdlib only, Python 3.9 or newer.

Spec: 05-package/PROOF-HARNESS-2026-11-12.md component 3 and the proof gates; measurement
rules from references/quant/RECONCILE.md (n, standard error, t, walk forward, no verdict
below 30 cases); colours per owner ruling R22 (numbers as numbers, % sign, green up and red
down with arrow and sign, shading by size, heatmaps). Reads files only, never writes into the
desk except the --out file, never calls a model or the network.

Usage:
  python tools/scorecard.py --desk <desk dir> [--feedback-dir <dir>] [--from DATE --to DATE]
                            [--out runs/<YYYY-MM-DD>-scorecard/scorecard.html]
                            [--tz ZONE] [--no-check] [--checker PATH] [--shots DIR] [--edge PATH]
  python tools/scorecard.py --selftest [--shots DIR] [--edge PATH]

Inputs (inside --desk):
  journal/trades.jsonl        trades; only rows with mode "paper" and a numeric result_r count
  runs/*/run.json             timing per stage (started_at, finished_at)
  runs/*/consistency.json     replay score 0 to 1 and its parts
  runs/*/00-snapshot.json     elapsed_ms and readings rows with status "unavailable"
  runs/*/alerts.jsonl         latency_ms per alert
  feedback/feedback.jsonl     the desk's own feedback lines
  _config/SETUP.md            profile Timezone, optional "### Proof gates" section
--feedback-dir is searched recursively for feedback.jsonl files and for .zip bundles that
hold a feedback.jsonl (the export_feedback.py format). Lines are deduplicated by edition and id.

The checker is run per run folder (name YYYY-MM-DD-prep|live|debrief[-N]) as
`python tools/check_run.py runs/<id>` from the desk root; the desk's own tools/check_run.py is
used when present, else the one beside this file. --no-check skips it.

--out defaults to <desk>/runs/<report date>-scorecard/scorecard.html; a relative --out is taken
from the current directory. The report date is --to, else the latest date found in the data.

Exit code 0 on success (selftest: every assertion holds), 1 otherwise.
"""
import argparse
import html
import io
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import zipfile
from datetime import date, datetime, timedelta, timezone

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None

VERSION = "1.0"
HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(HERE, "fixtures", "scorecard")
MIN_N = 30
RUN_ID = re.compile(r"^(\d{4}-\d{2}-\d{2})-(prep|live|debrief)(-\d+)?$")
DATE_PREFIX = re.compile(r"^(\d{4}-\d{2}-\d{2})")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
STAGES = ["01-intake", "02-market", "03-scout", "04-gate", "05-report", "06-live", "07-debrief"]
SESSIONS = ["Asia", "London", "New York"]
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
EDITIONS = ["trader_a", "trader_b", "trader_c"]
KINDS = ["bug", "wrong_value", "missing", "rule_idea", "report", "scenario", "setup", "rating", "praise", "other"]
SEVERITIES = ["blocker", "annoying", "idea"]
CLOSED = {"closed", "resolved", "fixed", "done", "wontfix", "rejected"}
EDGE_DEFAULTS = [r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
                 r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
                 "/mnt/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"]
BAD_CHARS = ("\u2014", "\u2013")

# Proof gate thresholds: spec defaults (PROPOSED) unless SETUP.md has "### Proof gates".
GATE_DEFAULTS = {
    "consistency_min": 0.8, "replay_days": 20, "checker_pass_pct": 100.0, "trades_min": 100,
    "t_min": 2.0, "max_dd_r": 10.0, "blocker_age_days": 7, "wf_second_half_min_r": 0.0,
}


# ---------------------------------------------------------------- time zones

def _last_sunday(y, m):
    d = date(y, m + 1, 1) - timedelta(days=1) if m < 12 else date(y, 12, 31)
    return d - timedelta(days=(d.weekday() + 1) % 7)


def _nth_sunday(y, m, n):
    d = date(y, m, 1)
    d += timedelta(days=(6 - d.weekday()) % 7)
    return d + timedelta(days=7 * (n - 1))


# Fallback when zoneinfo has no data (Windows Python without tzdata): name -> (rule, std minutes)
FALLBACK_ZONES = {
    "UTC": ("none", 0), "Etc/UTC": ("none", 0), "GMT": ("none", 0),
    "Europe/London": ("eu", 0), "Europe/Lisbon": ("eu", 0), "Europe/Dublin": ("eu", 0),
    "Europe/Malta": ("eu", 60), "Europe/Zurich": ("eu", 60), "Europe/Berlin": ("eu", 60),
    "Europe/Paris": ("eu", 60), "Europe/Amsterdam": ("eu", 60), "Europe/Rome": ("eu", 60),
    "Europe/Madrid": ("eu", 60), "Europe/Prague": ("eu", 60), "Europe/Warsaw": ("eu", 60),
    "Europe/Brussels": ("eu", 60), "Europe/Stockholm": ("eu", 60), "Europe/Athens": ("eu", 120),
    "Europe/Helsinki": ("eu", 120), "Europe/Kyiv": ("eu", 120), "Europe/Kiev": ("eu", 120),
    "America/New_York": ("us", -300), "America/Chicago": ("us", -360), "America/Denver": ("us", -420),
    "America/Los_Angeles": ("us", -480), "Asia/Tokyo": ("none", 540), "Asia/Hong_Kong": ("none", 480),
    "Asia/Singapore": ("none", 480), "Asia/Shanghai": ("none", 480), "Asia/Dubai": ("none", 240),
}


class Zone:
    """Converts between UTC and a named zone. Uses zoneinfo, else a small rule table."""

    def __init__(self, name):
        self.name = name or "UTC"
        self.zi = None
        self.rule = None
        self.note = None
        if ZoneInfo is not None:
            try:
                self.zi = ZoneInfo(self.name)
            except Exception:
                self.zi = None
        if self.zi is None:
            if self.name in FALLBACK_ZONES:
                self.rule = FALLBACK_ZONES[self.name]
                self.note = "zoneinfo data missing; built in DST rule used for %s" % self.name
            else:
                self.note = "unknown time zone %r; UTC used" % self.name
                self.rule = ("none", 0)

    def _dst(self, u):
        kind, std = self.rule
        y = u.year
        if kind == "eu":
            a = datetime.combine(_last_sunday(y, 3), datetime.min.time()).replace(hour=1, tzinfo=timezone.utc)
            b = datetime.combine(_last_sunday(y, 10), datetime.min.time()).replace(hour=1, tzinfo=timezone.utc)
            return a <= u < b
        if kind == "us":
            a = datetime.combine(_nth_sunday(y, 3, 2), datetime.min.time()).replace(tzinfo=timezone.utc) + \
                timedelta(minutes=120 - std)
            b = datetime.combine(_nth_sunday(y, 11, 1), datetime.min.time()).replace(tzinfo=timezone.utc) + \
                timedelta(minutes=120 - std - 60)
            return a <= u < b
        return False

    def to_local(self, u):
        """aware datetime -> naive local datetime"""
        if self.zi is not None:
            return u.astimezone(self.zi).replace(tzinfo=None)
        u = u.astimezone(timezone.utc)
        off = self.rule[1] + (60 if self._dst(u) else 0)
        return (u + timedelta(minutes=off)).replace(tzinfo=None)

    def from_local(self, naive):
        """naive local datetime -> aware UTC datetime"""
        if self.zi is not None:
            return naive.replace(tzinfo=self.zi).astimezone(timezone.utc)
        std = self.rule[1]
        u = (naive - timedelta(minutes=std)).replace(tzinfo=timezone.utc)
        if self._dst(u):
            u = u - timedelta(minutes=60)
        return u


_ZONES = {}


def zone(name):
    if name not in _ZONES:
        _ZONES[name] = Zone(name)
    return _ZONES[name]


SESSION_OPENS = [("Asia", "Asia/Tokyo", 9, 0), ("London", "Europe/London", 8, 0), ("New York", "America/New_York", 9, 30)]


def session_of(u):
    """Session of an aware instant: the latest of the Tokyo 09:00, London 08:00 and New York
    09:30 opens at or before it (each session runs until the next open)."""
    best = None
    d0 = u.astimezone(timezone.utc).date()
    for dd in range(-2, 2):
        d = d0 + timedelta(days=dd)
        for name, zn, h, m in SESSION_OPENS:
            t = zone(zn).from_local(datetime(d.year, d.month, d.day, h, m))
            if t <= u and (best is None or t > best[0]):
                best = (t, name)
    return best[1] if best else None


def session_bounds_local(d, prof):
    """Open time of each session in the profile zone on date d, as HH:MM."""
    out = []
    for name, zn, h, m in SESSION_OPENS:
        t = zone(zn).from_local(datetime(d.year, d.month, d.day, h, m))
        out.append((name, prof.to_local(t).strftime("%H:%M")))
    return out


def parse_iso(s, default_zone=None):
    if not isinstance(s, str) or len(s) < 16:
        return None
    s2 = s.strip().replace("Z", "+00:00").replace(" ", "T", 1)
    try:
        dt = datetime.fromisoformat(s2)
    except ValueError:
        return None
    if dt.tzinfo is None:
        if default_zone is None:
            return None
        return default_zone.from_local(dt)
    return dt


# ---------------------------------------------------------------- small stats

def mean(xs):
    return sum(xs) / len(xs) if xs else None


def median(xs):
    return statistics.median(xs) if xs else None


def p95(xs):
    """Same rule as market_watch.lat_stats: sorted value at index round(0.95 (n - 1))."""
    if not xs:
        return None
    v = sorted(xs)
    return v[min(len(v) - 1, int(round(0.95 * (len(v) - 1))))]


def max_drawdown(rs):
    cum = peak = dd = 0.0
    for r in rs:
        cum += r
        peak = max(peak, cum)
        dd = max(dd, peak - cum)
    return dd


def rstats(rows):
    """Stats of a list of trade rows (each with r, date, cost, mae, mfe) in time order."""
    rs = [t["r"] for t in rows]
    n = len(rs)
    s = {"n": n, "mean": None, "se": None, "t": None, "win_rate": None, "wins": 0, "losses": 0,
         "avg_win": None, "avg_loss": None, "expectancy": None, "sum": 0.0, "max_dd": None,
         "worst_day": None, "cost": None, "mae": None, "mfe": None}
    if not n:
        return s
    wins = [r for r in rs if r > 0]
    losses = [r for r in rs if r < 0]
    p = len(wins) / n
    s.update(wins=len(wins), losses=len(losses), win_rate=p, sum=sum(rs), mean=sum(rs) / n,
             avg_win=mean(wins), avg_loss=mean([-r for r in losses]))
    # card 1.2 with the loss rate q = losses / n, so scratches (0R) count as neither; equals the mean
    q = len(losses) / n
    s["expectancy"] = p * (s["avg_win"] or 0.0) - q * (s["avg_loss"] or 0.0)
    s["expectancy_1mp"] = p * (s["avg_win"] or 0.0) - (1 - p) * (s["avg_loss"] or 0.0)
    if n >= 2:
        sd = statistics.stdev(rs)
        s["se"] = sd / math.sqrt(n)
        s["t"] = s["mean"] / s["se"] if s["se"] else None
    s["max_dd"] = max_drawdown(rs)
    days = {}
    for t in rows:
        days[t["date"]] = days.get(t["date"], 0.0) + t["r"]
    s["worst_day"] = min(days.values())
    for k in ("cost", "mae", "mfe"):
        vals = [t[k] for t in rows if t.get(k) is not None]
        s[k] = mean(vals)
        s[k + "_n"] = len(vals)
    return s


def verdict(s):
    if not s["n"] or s["n"] < MIN_N or s["t"] is None:
        return "not established"
    if s["t"] >= 2 and s["mean"] > 0:
        return "edge, t >= 2"
    if s["t"] <= -2:
        return "negative, t <= -2"
    return "not established"


# ---------------------------------------------------------------- loading

def read_jsonl_text(text):
    out, bad = [], 0
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            bad += 1
            continue
        if isinstance(obj, dict):
            out.append(obj)
        else:
            bad += 1
    return out, bad


def read_jsonl(path):
    if not os.path.isfile(path):
        return [], 0
    with open(path, encoding="utf-8") as f:
        return read_jsonl_text(f.read())


def load_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def in_range(d, dfrom, dto):
    if not d:
        return dfrom is None and dto is None
    return (dfrom is None or d >= dfrom) and (dto is None or d <= dto)


def num(x):
    if isinstance(x, bool):
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def profile_timezone(desk):
    p = os.path.join(desk, "_config", "SETUP.md")
    if os.path.isfile(p):
        with open(p, encoding="utf-8") as f:
            for line in f:
                m = re.match(r"\s*-\s*(Timezone|Zeitzone)\s*:\s*([A-Za-z_]+/[A-Za-z_]+|UTC)\s*$", line)
                if m:
                    return m.group(2)
    return None


def entry_instant(t, prof):
    """Entry time of a trade as an aware datetime, and which field gave it."""
    for k in ("entry_ts", "entry_time", "entry_at", "opened_at", "ts_entry"):
        u = parse_iso(t.get(k), prof)
        if u:
            return u, k
    e = t.get("entry")
    if isinstance(e, dict):
        for k in ("ts", "time", "at"):
            u = parse_iso(e.get(k), prof)
            if u:
                return u, "entry." + k
    te = t.get("t_entry")
    if isinstance(te, str):
        u = parse_iso(te, prof)
        if u:
            return u, "t_entry"
        m = re.match(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$", te.strip())
        d = str(t.get("date") or "")
        if m and DATE_RE.match(d):
            # journal schema: t_entry is New York time HH:MM:SS
            y, mo, da = (int(x) for x in d.split("-"))
            naive = datetime(y, mo, da, int(m.group(1)), int(m.group(2)), int(m.group(3) or 0))
            return zone("America/New_York").from_local(naive), "t_entry (New York)"
    return None, None


def load_trades(desk, dfrom, dto, prof):
    path = os.path.join(desk, "journal", "trades.jsonl")
    rows, bad = read_jsonl(path)
    info = {"path": path, "lines": len(rows) + bad, "bad_lines": bad, "no_result": 0,
            "other_mode": {}, "out_of_range": 0, "no_entry_time": 0, "time_fields": {}}
    out = []
    for i, t in enumerate(rows):
        r = num(t.get("result_r"))
        if r is None:
            info["no_result"] += 1
            continue
        mode = str(t.get("mode") or "missing")
        if mode != "paper":
            info["other_mode"][mode] = info["other_mode"].get(mode, 0) + 1
            continue
        d = str(t.get("date") or "")
        u, field = entry_instant(t, prof)
        if not DATE_RE.match(d) and u:
            d = prof.to_local(u).date().isoformat()
        if not in_range(d, dfrom, dto):
            info["out_of_range"] += 1
            continue
        row = {"date": d, "r": r, "order": i, "symbol": t.get("symbol"), "market": str(t.get("market") or "unknown"),
               "setup": str(t.get("setup") or t.get("trigger") or "unknown"),
               "trigger_kind": str(t["trigger_kind"]) if t.get("trigger_kind") else None,
               "exit_reason": str(t.get("exit_reason") or "unknown"),
               "cost": num(t.get("cost_r")), "mae": num(t.get("mae_r")), "mfe": num(t.get("mfe_r")),
               "session": None, "hour": None, "weekday": None, "entry_utc": None}
        if u:
            loc = prof.to_local(u)
            row.update(session=session_of(u), hour=loc.hour, weekday=loc.weekday(), entry_utc=u)
            info["time_fields"][field] = info["time_fields"].get(field, 0) + 1
        else:
            info["no_entry_time"] += 1
            if DATE_RE.match(d):
                row["weekday"] = date(*(int(x) for x in d.split("-"))).weekday()
        out.append(row)
    out.sort(key=lambda x: (x["date"], x["entry_utc"] or datetime.max.replace(tzinfo=timezone.utc), x["order"]))
    return out, info


def stage_seconds(timing):
    out = {}
    if not isinstance(timing, dict):
        return out
    for st, row in timing.items():
        if not isinstance(row, dict):
            continue
        a, b = parse_iso(row.get("started_at")), parse_iso(row.get("finished_at"))
        if a and b and b >= a:
            out[st] = (b - a).total_seconds()
    return out


def count_unavailable(snap):
    rows = []
    rd = snap.get("readings")
    if isinstance(rd, dict):
        for v in rd.values():
            if isinstance(v, list):
                rows.extend(x for x in v if isinstance(x, dict))
    elif isinstance(rd, list):
        rows = [x for x in rd if isinstance(x, dict)]
    un = [str(x.get("key") or "?") for x in rows if x.get("status") == "unavailable"]
    return len(rows), un


def run_checker(desk, run_id, checker):
    try:
        r = subprocess.run([sys.executable, checker, os.path.join("runs", run_id)], cwd=desk,
                           capture_output=True, timeout=180)
        text = r.stdout.decode("utf-8", "replace")
    except (OSError, subprocess.TimeoutExpired) as e:
        return {"run": run_id, "pass": False, "fails": ["checker did not run: %s" % e]}
    m = re.findall(r"^RESULT: (\S+)", text, re.M)
    passed = r.returncode == 0 and bool(m) and m[-1].startswith("PASS")
    fails = [ln[5:].strip() for ln in text.splitlines() if ln.startswith("FAIL ")][:3]
    return {"run": run_id, "pass": passed, "fails": fails}


def load_runs(desk, dfrom, dto, do_check, checker):
    rdir = os.path.join(desk, "runs")
    res = {"stage": {}, "snap_ms": [], "snap_rows": 0, "unavail": [], "unavail_keys": {}, "snapshots": 0,
           "latency": [], "alert_runs": 0, "consistency": [], "checks": [], "runs": 0}
    if not os.path.isdir(rdir):
        return res
    for name in sorted(os.listdir(rdir)):
        p = os.path.join(rdir, name)
        m = DATE_PREFIX.match(name)
        if not os.path.isdir(p) or not m or name.endswith("-scorecard"):
            continue
        d = m.group(1)
        if not in_range(d, dfrom, dto):
            continue
        info = load_json(os.path.join(p, "run.json"))
        if isinstance(info, dict):
            for st, sec in stage_seconds(info.get("timing")).items():
                res["stage"].setdefault(st, []).append(sec)
        snap = load_json(os.path.join(p, "00-snapshot.json"))
        if isinstance(snap, dict):
            res["snapshots"] += 1
            em = snap.get("elapsed_ms")
            tot = num(em.get("total")) if isinstance(em, dict) else num(em)
            if tot is not None:
                res["snap_ms"].append(tot)
            nrows, un = count_unavailable(snap)
            res["snap_rows"] += nrows
            res["unavail"].append(len(un))
            for k in un:
                res["unavail_keys"][k] = res["unavail_keys"].get(k, 0) + 1
        al, _ = read_jsonl(os.path.join(p, "alerts.jsonl"))
        if al:
            res["alert_runs"] += 1
        for a in al:
            v = num(a.get("latency_ms"))
            if v is not None:
                res["latency"].append(v)
        cons = load_json(os.path.join(p, "consistency.json"))
        if isinstance(cons, dict):
            sc = num(cons.get("score", cons.get("consistency_score")))
            rl = cons.get("runs") if isinstance(cons.get("runs"), list) else []
            rd0 = DATE_PREFIX.match(str(rl[0]).replace("\\", "/").split("/")[-1]) if rl else None
            cd = str(cons.get("date") or cons.get("snapshot_date") or (rd0.group(1) if rd0 else d))[:10]
            if sc is not None:
                res["consistency"].append({"date": cd, "run": name, "score": sc, "parts": cons.get("parts"),
                                           "k": cons.get("k")})
        if RUN_ID.match(name):
            res["runs"] += 1
            if do_check:
                res["checks"].append(run_checker(desk, name, checker))
    res["consistency"].sort(key=lambda x: (x["date"], x["run"]))
    return res


def part_items(parts):
    out = []
    if isinstance(parts, dict):
        items = parts.items()
    elif isinstance(parts, list):
        items = [(p.get("name") or p.get("part") or "?", p) for p in parts if isinstance(p, dict)]
    else:
        items = []
    for k, v in items:
        if isinstance(v, dict):
            val = num(v.get("value", v.get("score")))
            extra = []
            if v.get("n") is not None:
                extra.append("n %s" % v.get("n"))
            if v.get("weight") is not None:
                extra.append("weight %s" % v.get("weight"))
            if v.get("scored") is False:
                extra.append("not scored")
        else:
            val, extra = num(v), []
        out.append((str(k), val, ", ".join(extra)))
    return out


def iter_feedback_sources(desk, fdirs):
    p = os.path.join(desk, "feedback", "feedback.jsonl")
    if os.path.isfile(p):
        with open(p, encoding="utf-8") as f:
            yield os.path.relpath(p, desk), f.read()
    for fd in fdirs:
        if not os.path.isdir(fd):
            continue
        for root, dirs, files in os.walk(fd):
            dirs.sort()
            for fn in sorted(files):
                fp = os.path.join(root, fn)
                if fn == "feedback.jsonl" and os.path.abspath(fp) != os.path.abspath(p):
                    with open(fp, encoding="utf-8") as f:
                        yield os.path.relpath(fp, fd), f.read()
                elif fn.lower().endswith(".zip"):
                    try:
                        with zipfile.ZipFile(fp) as z:
                            for nm in z.namelist():
                                if nm.split("/")[-1] == "feedback.jsonl":
                                    yield "%s!%s" % (os.path.relpath(fp, fd), nm), z.read(nm).decode("utf-8", "replace")
                    except (zipfile.BadZipFile, OSError):
                        continue


def load_feedback(desk, fdirs, dfrom, dto):
    seen = {}
    info = {"lines": 0, "bad": 0, "dupes": 0, "sources": [], "out_of_range": 0}
    for src, text in iter_feedback_sources(desk, fdirs):
        rows, bad = read_jsonl_text(text)
        info["lines"] += len(rows)
        info["bad"] += bad
        info["sources"].append((src, len(rows)))
        for r in rows:
            ed = str(r.get("edition") or "unknown")
            key = (ed, r.get("id") or "%s|%s" % (r.get("ts"), r.get("summary_en")))
            if key in seen:
                info["dupes"] += 1
                continue
            seen[key] = dict(r, _src=src, edition=ed)
    closed_ids = set()
    for r in seen.values():
        for k in ("closes", "resolves"):
            if r.get(k):
                closed_ids.add((r["edition"], r.get(k)))
    out = []
    for key, r in seen.items():
        d = str(r.get("ts") or "")[:10]
        if not in_range(d, dfrom, dto):
            info["out_of_range"] += 1
            continue
        st = str(r.get("status") or "").lower()
        r["_date"] = d
        r["_closed"] = st in CLOSED or bool(r.get("resolved")) or bool(r.get("resolved_at")) or key in closed_ids
        out.append(r)
    out.sort(key=lambda r: (str(r.get("ts") or ""), r["edition"], str(r.get("id"))))
    return out, info


# ---------------------------------------------------------------- proof gates

def parse_gates(text):
    """Thresholds from a '### Proof gates' section of SETUP.md: dict key -> value."""
    m = re.search(r"^###\s+Proof gates\s*$(.*?)(?=^#{1,3}\s|\Z)", text, re.M | re.S)
    if not m:
        return {}
    got = {}
    for line in m.group(1).splitlines():
        mm = re.match(r"\s*-\s*([^:]+):\s*(.+)$", line)
        if not mm:
            continue
        label, value = mm.group(1).lower(), mm.group(2).lower()
        nums = [float(x) for x in re.findall(r"-?\d+(?:\.\d+)?", value)]
        if not nums:
            continue
        words = set(re.findall(r"[a-z]+", label))
        if "consistency" in words:
            got["consistency_min"] = nums[0]
            if len(nums) > 1 and "day" in value:
                got["replay_days"] = int(nums[1])
        elif "replay" in words and "days" in words:
            got["replay_days"] = int(nums[0])
        elif "checker" in words:
            got["checker_pass_pct"] = nums[0]
        elif "drawdown" in words:
            got["max_dd_r"] = abs(nums[0])
        elif "blocker" in words:
            got["blocker_age_days"] = int(nums[0])
        elif "walk" in words or ("second" in words and "half" in words):
            got["wf_second_half_min_r"] = nums[0]
        elif "t" in words or "value" in words and "t" in label:
            got["t_min"] = nums[0]
        elif "trades" in words:
            got["trades_min"] = int(nums[0])
    return got


def gate_thresholds(desk):
    p = os.path.join(desk, "_config", "SETUP.md")
    found = {}
    if os.path.isfile(p):
        with open(p, encoding="utf-8") as f:
            found = parse_gates(f.read())
    th = dict(GATE_DEFAULTS)
    th.update(found)
    src = {k: ("SETUP.md" if k in found else "PROPOSED") for k in GATE_DEFAULTS}
    return th, src


def evaluate_gates(S, th, src):
    g = []

    def add(gid, area, name, value, thr, status, n, note, keys):
        g.append({"id": gid, "area": area, "name": name, "value": value, "threshold": thr,
                  "status": status, "n": n, "note": note,
                  "source": "SETUP.md" if all(src[k] == "SETUP.md" for k in keys) else "PROPOSED"})

    cons = S["consistency"]
    days = {}
    for c in cons:
        days[c["date"]] = c["score"]
    last = [days[d] for d in sorted(days)][-int(th["replay_days"]):]
    cm = mean(last)
    if len(days) < th["replay_days"]:
        st = "not yet"
    else:
        st = "pass" if cm >= th["consistency_min"] else "fail"
    add("P1", "Process", "Consistency score, mean of the last replay days",
        None if cm is None else "%.2f" % cm, "at least %.2f over %d replay days" % (th["consistency_min"], th["replay_days"]),
        st, len(days), "%d of %d replay days" % (len(days), th["replay_days"]), ["consistency_min", "replay_days"])

    ch = S["checks"]
    rate = (100.0 * sum(1 for c in ch if c["pass"]) / len(ch)) if ch else None
    if not ch or len(ch) < MIN_N:
        st = "not yet"
    else:
        st = "pass" if rate >= th["checker_pass_pct"] else "fail"
    add("P2", "Process", "Checker pass rate", None if rate is None else "%.1f%%" % rate,
        "%g%%" % th["checker_pass_pct"], st, len(ch),
        "no verdict below %d runs" % MIN_N if ch and len(ch) < MIN_N else ("checker not run" if not ch else ""),
        ["checker_pass_pct"])

    a = S["all"]
    n = a["n"]
    add("R1", "Results", "Paper trades", str(n), "at least %d" % th["trades_min"],
        "pass" if n >= th["trades_min"] else "not yet", n, "", ["trades_min"])

    if n < MIN_N or a["t"] is None:
        st = "not yet"
        note = "not established, n below %d" % MIN_N if n < MIN_N else "not established"
    elif a["mean"] > 0 and a["t"] >= th["t_min"]:
        st, note = "pass", ""
    elif a["t"] <= -th["t_min"]:
        st, note = "fail", "expectancy below 0 with |t| >= %g" % th["t_min"]
    else:
        st, note = "not yet", "not established, t below %g" % th["t_min"]
    add("R2", "Results", "Expectancy in R and its t",
        None if a["mean"] is None else "%s, t %s" % (fr(a["mean"]), fnum(a["t"], 2)),
        "above 0 with t at least %g" % th["t_min"], st, n, note, ["t_min"])

    h2 = S["halves"][1]
    if h2["n"] < MIN_N:
        st, note = "not yet", "not established, second half n below %d" % MIN_N
    else:
        st = "pass" if h2["mean"] > th["wf_second_half_min_r"] else "fail"
        note = "second half on its own"
    add("R3", "Results", "Walk forward: second half expectancy",
        None if h2["mean"] is None else fr(h2["mean"]), "above %s" % fr(th["wf_second_half_min_r"]), st, h2["n"], note,
        ["wf_second_half_min_r"])

    dd = a["max_dd"]
    if dd is not None and dd > th["max_dd_r"]:
        st, note = "fail", ""
    elif n < MIN_N:
        st, note = "not yet", "no verdict below %d trades" % MIN_N
    else:
        st, note = "pass", ""
    add("R4", "Results", "Max drawdown in R", None if dd is None else "%.2fR" % dd, "within %gR" % th["max_dd_r"],
        st, n, note, ["max_dd_r"])

    fb = S["feedback"]
    trader_fb = [r for r in fb if r["edition"] in ("trader_a", "trader_b")]
    old = [r for r in S["open_blockers"] if r["edition"] in ("trader_a", "trader_b")
           and r["_age"] is not None and r["_age"] > th["blocker_age_days"]]
    if old:
        st = "fail"
    elif not trader_fb:
        st = "not yet"
    else:
        st = "pass"
    add("F1", "Feedback", "Open blockers from Trader A or Trader B older than %d days" % th["blocker_age_days"],
        str(len(old)), "0", st, len(trader_fb),
        ", ".join("%s %s (%d days)" % (r["edition"], r.get("id"), r["_age"]) for r in old) or
        ("no feedback from Trader A or Trader B yet" if not trader_fb else ""), ["blocker_age_days"])
    return g


def proof_status(gates):
    npass = sum(1 for g in gates if g["status"] == "pass")
    nfail = sum(1 for g in gates if g["status"] == "fail")
    if nfail:
        return "NOT PROVEN", "fail", "%d of %d gates pass, %d fail" % (npass, len(gates), nfail)
    if npass == len(gates):
        return "PROVEN ON PAPER", "pass", "all %d gates pass" % len(gates)
    return "NOT ESTABLISHED", "notyet", "%d of %d gates pass, %d not yet" % (npass, len(gates), len(gates) - npass)


# ---------------------------------------------------------------- compute

def compute(desk, fdirs, dfrom, dto, tzname=None, do_check=True, checker=None):
    tzname = tzname or profile_timezone(desk) or "UTC"
    prof = zone(tzname)
    trades, tinfo = load_trades(desk, dfrom, dto, prof)
    if checker is None:
        own = os.path.join(desk, "tools", "check_run.py")
        checker = own if os.path.isfile(own) else os.path.join(HERE, "check_run.py")
    do_check = do_check and os.path.isfile(checker)
    runs = load_runs(desk, dfrom, dto, do_check, checker)
    fb, finfo = load_feedback(desk, fdirs, dfrom, dto)

    dates = [t["date"] for t in trades] + [c["date"] for c in runs["consistency"]] + [r["_date"] for r in fb if r["_date"]]
    rdir = os.path.join(desk, "runs")
    if os.path.isdir(rdir):
        for x in os.listdir(rdir):
            m = DATE_PREFIX.match(x)
            if m and in_range(m.group(1), dfrom, dto) and not x.endswith("-scorecard"):
                dates.append(m.group(1))
    report_date = dto or (max(dates) if dates else date.today().isoformat())
    rd = date(*(int(x) for x in report_date.split("-")))

    S = {"desk": os.path.abspath(desk), "tz": tzname, "tz_note": prof.note, "from": dfrom, "to": dto,
         "report_date": report_date, "period": (min(dates) if dates else None, report_date),
         "trades": trades, "tinfo": tinfo, "finfo": finfo, "checker": checker if do_check else None}
    S["all"] = rstats(trades)
    half = len(trades) // 2
    S["halves"] = [rstats(trades[:half]), rstats(trades[half:])]
    S["half_dates"] = [(trades[0]["date"], trades[half - 1]["date"]) if half else (None, None),
                       (trades[half]["date"], trades[-1]["date"]) if trades[half:] else (None, None)]

    def group(key):
        out = {}
        for t in trades:
            out.setdefault(t[key] if t[key] is not None else "unknown", []).append(t)
        return {k: rstats(v) for k, v in out.items()}

    S["by_setup"] = group("setup")
    S["by_trigger"] = group("trigger_kind") if any(t["trigger_kind"] for t in trades) else {}
    S["by_exit"] = group("exit_reason")
    S["by_market"] = group("market")
    S["by_session"] = group("session")
    S["by_weekday"] = group("weekday")
    ms = {}
    for t in trades:
        ms.setdefault((t["market"], t["session"]), []).append(t)
    S["market_session"] = {k: rstats(v) for k, v in ms.items()}
    wh = {}
    for t in trades:
        if t["hour"] is not None:
            wh.setdefault((t["weekday"], t["hour"]), []).append(t)
    S["weekday_hour"] = {k: rstats(v) for k, v in wh.items()}
    S["session_bounds"] = session_bounds_local(rd, prof)

    S["consistency"] = runs["consistency"]
    S["checks"] = runs["checks"]
    S["runs_n"] = runs["runs"]
    S["stage"] = {st: {"n": len(v), "median": median(v), "p95": p95(v)} for st, v in runs["stage"].items()}
    S["snap"] = {"n": runs["snapshots"], "ms_n": len(runs["snap_ms"]), "ms_median": median(runs["snap_ms"]),
                 "ms_p95": p95(runs["snap_ms"]), "rows": runs["snap_rows"], "unavailable": sum(runs["unavail"]),
                 "unavail_per": mean(runs["unavail"]), "keys": sorted(runs["unavail_keys"].items(), key=lambda x: (-x[1], x[0]))}
    S["alerts"] = {"n": len(runs["latency"]), "runs": runs["alert_runs"], "median": median(runs["latency"]),
                   "p95": p95(runs["latency"])}
    ch = runs["checks"]
    S["check_rate"] = (sum(1 for c in ch if c["pass"]) / len(ch)) if ch else None

    S["feedback"] = fb
    for r in fb:
        try:
            fd = date(*(int(x) for x in r["_date"].split("-")))
            r["_age"] = (rd - fd).days
        except (ValueError, AttributeError):
            r["_age"] = None
    S["open_blockers"] = [r for r in fb if r.get("severity") == "blocker" and not r["_closed"]]
    eds = [e for e in EDITIONS if any(r["edition"] == e for r in fb)] + \
        sorted({r["edition"] for r in fb} - set(EDITIONS))
    S["editions"] = eds
    S["fb_kind"] = {(r["edition"], r.get("kind")): 0 for r in fb}
    S["fb_sev"] = {}
    for r in fb:
        S["fb_kind"][(r["edition"], r.get("kind"))] = S["fb_kind"].get((r["edition"], r.get("kind")), 0) + 1
    S["fb_kind"] = {k: sum(1 for r in fb if (r["edition"], r.get("kind")) == k) for k in S["fb_kind"]}
    for r in fb:
        k = (r["edition"], r.get("severity"))
        S["fb_sev"][k] = S["fb_sev"].get(k, 0) + 1
    S["ratings"] = [(r["_date"], r["edition"], int(num(r.get("rating")))) for r in fb
                    if num(r.get("rating")) is not None and r["_date"]]

    S["th"], S["th_src"] = gate_thresholds(desk)
    S["gates"] = evaluate_gates(S, S["th"], S["th_src"])
    S["proof"] = proof_status(S["gates"])
    return S


# ---------------------------------------------------------------- formatting

def esc(x):
    return html.escape("" if x is None else str(x), quote=True)


def fnum(x, d=2):
    return "n/a" if x is None else ("%." + str(d) + "f") % x


def fr(x, d=2):
    """Signed R value as text, no markup."""
    if x is None:
        return "n/a"
    v = round(x, d)
    if v == 0:
        return ("%." + str(d) + "f") % 0 + "R"
    return ("%+." + str(d) + "f") % v + "R"


def rspan(x, d=2, arrow=True):
    """Signed R value, green up and red down with arrow (R22)."""
    if x is None:
        return '<span class="muted">n/a</span>'
    v = round(x, d)
    if v > 0:
        return '<span class="up">%s%s</span>' % (fr(x, d), " &#9650;" if arrow else "")
    if v < 0:
        return '<span class="dn">%s%s</span>' % (fr(x, d), " &#9660;" if arrow else "")
    return '<span class="flat">%s</span>' % fr(x, d)


def pct(x, d=1):
    return "n/a" if x is None else ("%." + str(d) + "f%%") % (100.0 * x)


def shade(v, scale):
    """Background for a value: green for positive, red for negative, alpha by size."""
    if v is None or not scale:
        return ""
    a = 0.10 + 0.60 * min(1.0, abs(v) / scale)
    if v > 0:
        return "background:rgba(61,220,145,%.2f)" % a
    if v < 0:
        return "background:rgba(255,122,122,%.2f)" % a
    return "background:rgba(138,148,166,0.12)"


def cshade(c, cmax, rgb="106,162,255"):
    if not c or not cmax:
        return ""
    return "background:rgba(%s,%.2f)" % (rgb, 0.12 + 0.55 * c / cmax)


def vclass(verd):
    return {"edge, t >= 2": "pass", "negative, t <= -2": "fail"}.get(verd, "notyet")


def status_chip(st):
    cls = {"pass": "pass", "fail": "fail"}.get(st, "notyet")
    return '<span class="chip %s">%s</span>' % (cls, esc(st))


def heat_cell(s, scale, d=2):
    if not s or not s["n"]:
        return '<td class="hc empty"></td>'
    thin = " thin" if s["n"] < MIN_N else ""
    tip = "n %d, mean %s, SE %s, t %s%s" % (s["n"], fr(s["mean"]), fnum(s["se"]), fnum(s["t"]),
                                            ", not established" if s["n"] < MIN_N else "")
    return '<td class="hc%s" style="%s" title="%s"><div class="hv">%s</div><div class="hn">n %d</div></td>' % (
        thin, shade(s["mean"], scale), esc(tip), rspan(s["mean"], d, arrow=True), s["n"])


def stats_table(title, groups, order=None, label=None):
    keys = order if order is not None else sorted(groups, key=lambda k: (-groups[k]["n"], str(k)))
    keys = [k for k in keys if k in groups]
    scale = max([abs(groups[k]["mean"]) for k in keys if groups[k]["mean"] is not None] or [1.0])
    h = ['<h3>%s</h3><table class="tbl"><thead><tr><th class="l">%s</th><th>n</th><th>Win %%</th>'
         '<th>Expectancy</th><th>SE</th><th>t</th><th>Sum</th><th>Max DD</th><th>Worst day</th>'
         '<th>Cost</th><th>MAE</th><th>MFE</th><th class="l">Verdict</th></tr></thead><tbody>' % (esc(title), esc(title.split(" by ")[-1]))]
    for k in keys:
        s = groups[k]
        vd = verdict(s)
        h.append('<tr><td class="l">%s</td><td>%d</td><td>%s</td><td style="%s">%s</td><td>%s</td><td>%s</td>'
                 '<td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td class="l">%s</td></tr>' % (
                     esc(label(k) if label else k), s["n"], pct(s["win_rate"]), shade(s["mean"], scale), rspan(s["mean"]),
                     fnum(s["se"]), fnum(s["t"]), rspan(s["sum"], 1, False),
                     "n/a" if s["max_dd"] is None else "%.1fR" % s["max_dd"], rspan(s["worst_day"], 1, False),
                     "n/a" if s["cost"] is None else "%.2fR" % s["cost"], fnum(s["mae"]) + ("R" if s["mae"] is not None else ""),
                     fnum(s["mfe"]) + ("R" if s["mfe"] is not None else ""),
                     '<span class="chip %s">%s</span>' % (vclass(vd), esc(vd))))
    h.append("</tbody></table>")
    return "".join(h)


def nice_ticks(lo, hi, want=5):
    if hi <= lo:
        hi = lo + 1
    span = hi - lo
    raw = span / want
    mag = 10 ** math.floor(math.log10(raw))
    step = min((m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw), default=mag * 10)
    t = math.floor(lo / step) * step
    out = []
    while t <= hi + 1e-9:
        out.append(round(t, 10))
        t += step
    return out


def svg_equity(trades, W=1320, H=280):
    if not trades:
        return '<p class="muted">No paper trades in the period.</p>'
    padl, padr, padt, padb = 54, 70, 14, 34
    cum, peak = [0.0], [0.0]
    for t in trades:
        cum.append(cum[-1] + t["r"])
        peak.append(max(peak[-1], cum[-1]))
    lo, hi = min(cum), max(cum)
    ticks = nice_ticks(lo, hi)
    lo, hi = min(lo, ticks[0]), max(hi, ticks[-1])
    n = len(cum) - 1

    def X(i):
        return padl + (W - padl - padr) * i / max(1, n)

    def Y(v):
        return padt + (H - padt - padb) * (hi - v) / (hi - lo)

    o = ['<svg class="chart" viewBox="0 0 %d %d" width="100%%" role="img" aria-label="Equity curve in R">' % (W, H)]
    for tv in ticks:
        o.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" class="%s"/>' % (padl, W - padr, Y(tv), Y(tv), "zero" if tv == 0 else "grid"))
        o.append('<text x="%d" y="%.1f" class="ax" text-anchor="end">%s</text>' % (padl - 6, Y(tv) + 4, fr(tv, 1) if tv else "0R"))
    # day boundaries
    lastd, labeled = None, -999
    for i, t in enumerate(trades, 1):
        if t["date"] != lastd:
            lastd = t["date"]
            o.append('<line x1="%.1f" x2="%.1f" y1="%d" y2="%d" class="day"/>' % (X(i - 1), X(i - 1), padt, H - padb))
            if X(i - 1) - labeled > 64:
                o.append('<text x="%.1f" y="%d" class="ax" text-anchor="middle">%s</text>' % (X(i - 1), H - padb + 16, t["date"][5:]))
                labeled = X(i - 1)
    dd = " ".join("%.1f,%.1f" % (X(i), Y(peak[i])) for i in range(n + 1)) + " " + \
        " ".join("%.1f,%.1f" % (X(i), Y(cum[i])) for i in range(n, -1, -1))
    o.append('<polygon points="%s" class="ddfill"/>' % dd)
    o.append('<polyline points="%s" class="peak"/>' % " ".join("%.1f,%.1f" % (X(i), Y(peak[i])) for i in range(n + 1)))
    o.append('<polyline points="%s" class="eq"/>' % " ".join("%.1f,%.1f" % (X(i), Y(cum[i])) for i in range(n + 1)))
    o.append('<circle cx="%.1f" cy="%.1f" r="3.5" class="%s"/>' % (X(n), Y(cum[n]), "dotup" if cum[n] >= 0 else "dotdn"))
    o.append('<text x="%.1f" y="%.1f" class="lbl %s">%s</text>' % (X(n) + 8, Y(cum[n]) + 4, "up" if cum[n] >= 0 else "dn", fr(cum[n], 1)))
    o.append('<text x="%d" y="%d" class="ax">trade 0</text><text x="%d" y="%d" class="ax" text-anchor="end">trade %d</text>' % (
        padl, H - 4, W - padr, H - 4, n))
    o.append("</svg>")
    return "".join(o)


def svg_line_dates(points, ylo, yhi, yticks, fmt, thr=None, series_cls=None, W=1320, H=220, dots_only=False):
    """points: list of (date str, value, series). Lines per series, x by date."""
    if not points:
        return '<p class="muted">No data in the period.</p>'
    padl, padr, padt, padb = 54, 30, 28, 30
    ds = sorted({p[0] for p in points})
    d0 = date(*(int(x) for x in ds[0].split("-")))
    d1 = date(*(int(x) for x in ds[-1].split("-")))
    span = max(1, (d1 - d0).days)

    def X(dstr):
        d = date(*(int(x) for x in dstr.split("-")))
        inset = 30
        return padl + inset + (W - padl - padr - 2 * inset) * (d - d0).days / span

    def Y(v):
        return padt + (H - padt - padb) * (yhi - v) / (yhi - ylo)

    o = ['<svg class="chart" viewBox="0 0 %d %d" width="100%%" role="img">' % (W, H)]
    for tv in yticks:
        o.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" class="grid"/>' % (padl, W - padr, Y(tv), Y(tv)))
        o.append('<text x="%d" y="%.1f" class="ax" text-anchor="end">%s</text>' % (padl - 6, Y(tv) + 4, fmt(tv)))
    if thr is not None:
        o.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" class="thr"/>' % (padl, W - padr, Y(thr), Y(thr)))
        o.append('<text x="%d" y="%d" class="ax amber" text-anchor="start">dashed line: gate %s</text>' % (padl + 8, 16, fmt(thr)))
    d = d0
    while d <= d1:
        if (d - d0).days % max(1, span // 10 or 1) == 0:
            o.append('<text x="%.1f" y="%d" class="ax" text-anchor="middle">%s</text>' % (X(d.isoformat()), H - 8, d.isoformat()[5:]))
        d += timedelta(days=1)
    series = {}
    for p in points:
        series.setdefault(p[2], []).append(p)
    for s, pts in series.items():
        cls = (series_cls or {}).get(s, "s0")
        if len(pts) > 1 and not dots_only:
            o.append('<polyline points="%s" class="ln %s"/>' % (" ".join("%.1f,%.1f" % (X(p[0]), Y(p[1])) for p in pts), cls))
        for p in pts:
            dc = cls
            if thr is not None:
                dc = "dotup" if p[1] >= thr else "dotdn"
            o.append('<circle cx="%.1f" cy="%.1f" r="4.5" class="%s"><title>%s %s %s</title></circle>' % (
                X(p[0]), Y(p[1]), dc, esc(s), p[0], fmt(p[1])))
            o.append('<text x="%.1f" y="%.1f" class="ax" text-anchor="middle">%s</text>' % (X(p[0]), Y(p[1]) - 9, fmt(p[1])))
    o.append("</svg>")
    return "".join(o)


CSS = """
:root{--bg:#0a0c10;--card:#121620;--card2:#171c26;--line:#212836;--text:#e6ebf2;--muted:#8a94a6;
--accent:#6aa2ff;--green:#3ddc91;--amber:#f0b859;--red:#ff7a7a}
*{box-sizing:border-box}html,body{margin:0;background:var(--bg);color:var(--text);
font:14px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
.wrap{max-width:1400px;margin:0 auto;padding:22px 20px 40px}
h1{font-size:22px;margin:0 0 4px}h2{font-size:17px;margin:0 0 12px}h3{font-size:14px;margin:18px 0 8px;color:var(--text)}
.sub{color:var(--muted);font-size:13px}.muted{color:var(--muted)}.amber{fill:var(--amber);color:var(--amber)}
section{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px 18px;margin:14px 0}
.kpis{display:grid;grid-template-columns:repeat(7,1fr);gap:10px;margin-top:14px}
.kpi{background:var(--card2);border:1px solid var(--line);border-radius:9px;padding:11px 12px;min-height:96px}
.kpi .k{color:var(--muted);font-size:12px}.kpi .v{font-size:22px;font-weight:650;margin:3px 0;font-variant-numeric:tabular-nums}
.kpi .d{color:var(--muted);font-size:12px;font-variant-numeric:tabular-nums}
.kpi.pass{border-color:rgba(61,220,145,.55)}.kpi.fail{border-color:rgba(255,122,122,.6)}.kpi.notyet{border-color:rgba(240,184,89,.5)}
.up{color:var(--green)}.dn{color:var(--red)}.flat{color:var(--muted)}
.chip{display:inline-block;padding:1px 8px;border-radius:999px;font-size:12px;border:1px solid var(--line);white-space:nowrap}
.chip.pass{background:rgba(61,220,145,.16);color:var(--green);border-color:rgba(61,220,145,.45)}
.chip.fail{background:rgba(255,122,122,.16);color:var(--red);border-color:rgba(255,122,122,.5)}
.chip.notyet{background:rgba(240,184,89,.13);color:var(--amber);border-color:rgba(240,184,89,.45)}
.chip.prop{background:rgba(106,162,255,.12);color:var(--accent);border-color:rgba(106,162,255,.45)}
table{border-collapse:collapse;width:100%}
.tbl th,.tbl td{padding:6px 8px;border-bottom:1px solid var(--line);text-align:right;font-variant-numeric:tabular-nums}
.tbl th{color:var(--muted);font-weight:500;font-size:12px}.tbl .l{text-align:left}
.tbl tr.gpass td:first-child{box-shadow:inset 3px 0 var(--green)}.tbl tr.gfail td:first-child{box-shadow:inset 3px 0 var(--red)}
.tbl tr.gnotyet td:first-child{box-shadow:inset 3px 0 var(--amber)}
.heat{table-layout:fixed}.heat th{color:var(--muted);font-weight:500;font-size:12px;padding:5px;text-align:center}
.heat th.l{text-align:left}.heat td{border:2px solid var(--card);padding:0}
.hc{height:52px;text-align:center;border-radius:6px;background:var(--card2)}
.hc.empty{background:rgba(23,28,38,.55)}.hc.thin{outline:1px dashed rgba(138,148,166,.55);outline-offset:-3px}
.hv{font-weight:650;font-variant-numeric:tabular-nums;white-space:nowrap}.nw{white-space:nowrap}.hn{color:var(--text);opacity:.7;font-size:11px}
.heat.small .hc{height:40px}.heat.small .hv{font-size:11px}.heat.small .hn{font-size:10px}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:16px}.grid3{display:grid;grid-template-columns:1fr 1fr 1fr;gap:16px}
.chart{display:block;background:var(--card2);border:1px solid var(--line);border-radius:8px}
.chart .grid{stroke:var(--line);stroke-width:1}.chart .zero{stroke:var(--muted);stroke-width:1;stroke-dasharray:3 3}
.chart .day{stroke:rgba(33,40,54,.8);stroke-width:1}.chart .ax{fill:var(--muted);font-size:11px}
.chart .eq{fill:none;stroke:var(--accent);stroke-width:2.2}.chart .peak{fill:none;stroke:var(--muted);stroke-width:1;stroke-dasharray:4 3}
.chart .ddfill{fill:rgba(255,122,122,.22);stroke:none}.chart .thr{stroke:var(--amber);stroke-width:1.2;stroke-dasharray:6 4}
.chart .ln{fill:none;stroke-width:2}.chart .s0{stroke:var(--accent);fill:var(--accent)}.chart .s1{stroke:var(--amber);fill:var(--amber)}
.chart .s2{stroke:var(--text);fill:var(--text)}.chart .dotup{fill:var(--green)}.chart .dotdn{fill:var(--red)}
.chart .lbl{font-size:12px;font-weight:650}.chart .lbl.up{fill:var(--green)}.chart .lbl.dn{fill:var(--red)}
.bar{height:8px;border-radius:4px;background:var(--line);overflow:hidden;min-width:120px}.bar i{display:block;height:100%}
.legend{color:var(--muted);font-size:12px;margin:6px 0 0}.legend b{color:var(--text);font-weight:600}
.sw{display:inline-block;width:11px;height:11px;border-radius:3px;vertical-align:-1px;margin:0 4px 0 10px}
.note{color:var(--muted);font-size:12px;margin:8px 0 0}
.proof{display:flex;align-items:center;gap:12px;margin-top:6px}
ul.notes{margin:6px 0 0 18px;padding:0;color:var(--muted);font-size:12.5px}ul.notes li{margin:3px 0}
code{background:var(--card2);border:1px solid var(--line);border-radius:4px;padding:0 4px;font-size:12px}
"""

JS = """(function(){var q=location.search.match(/[?&]only=([a-z0-9-]+)/);if(q){var s=document.querySelectorAll('section');
for(var i=0;i<s.length;i++){if(s[i].id!==q[1])s[i].style.display='none';}var h=document.getElementById('hdr');if(h)h.style.display='none';}
function m(){var w=document.querySelector('.wrap');var b=w?w.getBoundingClientRect().bottom+window.scrollY:document.documentElement.scrollHeight;
document.body.setAttribute('data-h',String(Math.ceil(b)));}
if(document.readyState==='complete'){m();}else{window.addEventListener('load',m);}m();})();"""


def kpi(label, value, detail, cls=""):
    return '<div class="kpi %s"><div class="k">%s</div><div class="v">%s</div><div class="d">%s</div></div>' % (
        cls, esc(label), value, detail)


def render(S):
    a = S["all"]
    th = S["th"]
    out = ['<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">'
           '<meta name="viewport" content="width=device-width,initial-scale=1">'
           '<title>Desk scorecard %s</title><style>%s</style></head><body><div class="wrap">' % (esc(S["report_date"]), CSS)]
    p0, p1 = S["period"]
    proof, pcls, pdetail = S["proof"]
    out.append('<div id="hdr"><h1>Desk scorecard</h1><div class="sub">Desk <code>%s</code> &middot; period %s to %s &middot; '
               'timezone %s &middot; paper trades only &middot; scorecard.py %s, no model calls, no network</div>' % (
                   esc(os.path.basename(S["desk"].rstrip("/\\")) or S["desk"]), esc(p0 or "n/a"), esc(p1), esc(S["tz"]), VERSION))
    fixture = "fixtures" in S["desk"].replace("\\", "/").split("/")
    data_line = ("Data: fixture" if fixture else
                 "Data: real paper runs (%d runs, %d paper trades)" % (S["runs_n"], a["n"]))
    out.append('<div class="sub">%s</div>' % esc(data_line))

    # KPIs
    exp_cls = vclass(verdict(a))
    k = []
    k.append(kpi("Paper trades", "%d" % a["n"], "gate at least %d" % th["trades_min"],
                 "pass" if a["n"] >= th["trades_min"] else "notyet"))
    k.append(kpi("Expectancy", rspan(a["mean"]), "SE %s &middot; t %s &middot; n %d<br>%s" % (
        fnum(a["se"]), fnum(a["t"]), a["n"], esc(verdict(a))), exp_cls))
    k.append(kpi("Win rate", pct(a["win_rate"]), "%d wins, %d losses, n %d" % (a["wins"], a["losses"], a["n"])))
    k.append(kpi("Max drawdown", "n/a" if a["max_dd"] is None else '<span class="dn">-%.1fR</span>' % a["max_dd"] if a["max_dd"] else "0.0R",
                 "worst day %s &middot; n %d" % (fr(a["worst_day"], 1), a["n"]),
                 "fail" if (a["max_dd"] or 0) > th["max_dd_r"] else ""))
    cons = S["consistency"]
    lc = cons[-1]["score"] if cons else None
    cm = mean([c["score"] for c in cons])
    k.append(kpi("Consistency", "n/a" if lc is None else "%.2f" % lc,
                 "latest &middot; mean %s &middot; n %d replays" % (fnum(cm), len(cons)),
                 "" if lc is None else ("pass" if lc >= th["consistency_min"] else "notyet")))
    k.append(kpi("Checker pass rate", pct(S["check_rate"]),
                 "%d of %d runs pass" % (sum(1 for c in S["checks"] if c["pass"]), len(S["checks"])) if S["checks"] else "checker not run",
                 "" if S["check_rate"] is None else ("pass" if S["check_rate"] * 100 >= th["checker_pass_pct"] else "fail")))
    k.append(kpi("Proof status", '<span style="font-size:17px">%s</span>' % esc(proof), esc(pdetail), pcls))
    out.append('<div class="kpis">%s</div></div>' % "".join(k))

    # gates
    o = ['<section id="gates"><h2>Proof gates</h2><table class="tbl"><thead><tr><th class="l">Gate</th><th class="l">Area</th>'
         '<th class="l">Measure</th><th>Current</th><th>n</th><th class="l">Threshold</th><th class="l">Source</th>'
         '<th class="l">Status</th><th class="l">Note</th></tr></thead><tbody>']
    for g in S["gates"]:
        cls = {"pass": "gpass", "fail": "gfail"}.get(g["status"], "gnotyet")
        o.append('<tr class="%s"><td class="l">%s</td><td class="l">%s</td><td class="l">%s</td><td>%s</td><td>%d</td>'
                 '<td class="l">%s</td><td class="l">%s</td><td class="l">%s</td><td class="l muted">%s</td></tr>' % (
                     cls, g["id"], esc(g["area"]), esc(g["name"]), esc(g["value"] if g["value"] is not None else "n/a"), g["n"],
                     esc(g["threshold"]), '<span class="chip prop">PROPOSED</span>' if g["source"] == "PROPOSED" else "SETUP.md",
                     status_chip(g["status"]), esc(g["note"])))
    o.append('</tbody></table><p class="note">Thresholds come from a <code>### Proof gates</code> section in '
             '<code>_config/SETUP.md</code> when present, else the spec defaults of PROOF-HARNESS-2026-11-12, marked PROPOSED '
             'until Trader C sets them (they also feed R21). Pass, not yet and fail: no verdict below %d cases.</p></section>' % MIN_N)
    out.append("".join(o))

    # results
    o = ['<section id="results"><h2>Paper results in R</h2>']
    o.append('<p class="legend">Cells show expectancy (mean R) and n. Shading: <span class="sw" style="background:rgba(61,220,145,.6)"></span>'
             'positive <span class="sw" style="background:rgba(255,122,122,.6)"></span>negative, stronger for larger values. '
             'A dashed cell has n below %d: a number, not a verdict (not established).</p>' % MIN_N)
    markets = sorted({t["market"] for t in S["trades"]})
    ms = S["market_session"]
    scale = max([abs(s["mean"]) for s in ms.values() if s["mean"] is not None] or [1.0])
    cols = SESSIONS + (["unknown"] if any(k[1] is None for k in ms) else [])
    bounds = ", ".join("%s from %s" % b for b in S["session_bounds"])
    o.append('<div class="grid2"><div><h3>Market x session</h3><table class="heat"><thead><tr><th class="l">Market</th>%s<th>All</th></tr></thead><tbody>' % (
        "".join("<th>%s</th>" % esc(c) for c in cols)))
    for mk in markets:
        cells = "".join(heat_cell(ms.get((mk, c if c != "unknown" else None)), scale) for c in cols)
        o.append('<tr><th class="l">%s</th>%s%s</tr>' % (esc(mk), cells, heat_cell(S["by_market"].get(mk), scale)))
    o.append('<tr><th class="l">All</th>%s%s</tr>' % ("".join(heat_cell(S["by_session"].get(c if c != "unknown" else "unknown"), scale) for c in cols),
                                                      heat_cell(a, scale)))
    o.append('</tbody></table><p class="note">Session by entry time in %s: %s (Tokyo 09:00, London 08:00 and New York 09:30 opens, '
             'each session until the next open; shown for %s).</p></div>' % (esc(S["tz"]), esc(bounds), esc(S["report_date"])))
    # walk forward
    h1, h2 = S["halves"]
    (a1, b1), (a2, b2) = S["half_dates"]
    o.append('<div><h3>Walk forward: first half versus second half</h3><table class="tbl"><thead><tr><th class="l">Block</th>'
             '<th class="l">Dates</th><th>n</th><th>Win %</th><th>Expectancy</th><th>SE</th><th>t</th><th>Max DD</th>'
             '<th class="l">Verdict</th></tr></thead><tbody>')
    for nm, s, d0, d1 in (("First half", h1, a1, b1), ("Second half", h2, a2, b2), ("All", a, p0, p1)):
        vd = verdict(s)
        o.append('<tr><td class="l nw">%s</td><td class="l nw">%s to %s</td><td>%d</td><td>%s</td><td style="%s">%s</td><td>%s</td>'
                 '<td>%s</td><td>%s</td><td class="l"><span class="chip %s">%s</span></td></tr>' % (
                     nm, esc(d0 or "n/a"), esc(d1 or "n/a"), s["n"], pct(s["win_rate"]), shade(s["mean"], 1.0), rspan(s["mean"]),
                     fnum(s["se"]), fnum(s["t"]), "n/a" if s["max_dd"] is None else "%.1fR" % s["max_dd"], vclass(vd), esc(vd)))
    o.append('</tbody></table><p class="note">Halves split by trade order (first floor(n/2) trades, then the rest). '
             'Decide on one block, test on the next (card 10.2).</p></div></div>')
    # weekday x hour
    wh = S["weekday_hour"]
    hours = list(range(24))
    scale2 = max([abs(s["mean"]) for s in wh.values() if s["mean"] is not None] or [1.0])
    o.append('<h3>Weekday x entry hour (%s)</h3><table class="heat small"><thead><tr><th class="l" style="width:64px">Day</th>%s<th style="width:70px">All</th></tr></thead><tbody>' % (
        esc(S["tz"]), "".join("<th>%02d</th>" % h for h in hours)))
    for wd in range(7):
        if not any(k[0] == wd for k in wh) and wd not in S["by_weekday"]:
            continue
        o.append('<tr><th class="l">%s</th>%s%s</tr>' % (WEEKDAYS[wd], "".join(heat_cell(wh.get((wd, h)), scale2, 1) for h in hours),
                                                         heat_cell(S["by_weekday"].get(wd), scale2)))
    o.append("</tbody></table>")
    if S["tinfo"]["no_entry_time"]:
        o.append('<p class="note">%d trades carry no entry time and are left out of the session and hour cells.</p>' % S["tinfo"]["no_entry_time"])
    o.append('<h3>Equity curve in R (paper, trade order)</h3>%s<p class="legend"><span class="sw" style="background:var(--accent)"></span>cumulative R'
             '<span class="sw" style="background:var(--muted)"></span>running peak<span class="sw" style="background:rgba(255,122,122,.5)"></span>drawdown '
             '&middot; max drawdown %s &middot; worst day %s &middot; n %d</p>' % (
                 svg_equity(S["trades"]), "n/a" if a["max_dd"] is None else "%.1fR" % a["max_dd"], fr(a["worst_day"], 1), a["n"]))
    o.append(stats_table("Results by setup", S["by_setup"]))
    if S["by_trigger"]:
        o.append(stats_table("Results by trigger kind", S["by_trigger"]))
    o.append(stats_table("Results by exit reason", S["by_exit"]))
    o.append(stats_table("Results by market", S["by_market"]))
    o.append(stats_table("Results by session", S["by_session"], order=SESSIONS + ["unknown"]))
    o.append(stats_table("Results by weekday", S["by_weekday"], order=list(range(7)) + ["unknown"],
                         label=lambda k: WEEKDAYS[k] if isinstance(k, int) else k))
    o.append('<p class="note">Expectancy is the mean R per trade (equal to p x average win minus q x average loss, p the win rate and q the loss rate, scratches count as neither); '
             'SE is the sample standard deviation over the square root of n; t is mean over SE. Verdict needs n of at '
             'least %d and |t| of at least 2, else "not established". Cost, MAE and MFE are means in R as written by paper_sim.</p></section>' % MIN_N)
    out.append("".join(o))

    # consistency
    o = ['<section id="consistency"><h2>Consistency of replays</h2>']
    o.append(svg_line_dates([(c["date"], c["score"], "score") for c in cons], 0.0, 1.0, [0, 0.2, 0.4, 0.6, 0.8, 1.0],
                            lambda v: "%.2f" % v, thr=th["consistency_min"], series_cls={"score": "s0"}))
    o.append('<p class="legend">Score 0 to 1 per replay day from <code>consistency.json</code>; dots green at or above the gate '
             '%.2f, red below &middot; n %d replays &middot; mean %s.</p>' % (th["consistency_min"], len(cons), fnum(cm)))
    if cons:
        lt = cons[-1]
        o.append('<h3>Parts of the latest replay (%s, %s%s)</h3><table class="tbl"><thead><tr><th class="l">Part</th><th>Value</th>'
                 '<th class="l" style="width:45%%">Bar</th><th class="l">Detail</th></tr></thead><tbody>' % (
                     esc(lt["date"]), esc(lt["run"]), ", K %s" % esc(lt["k"]) if lt.get("k") else ""))
        for nm, v, extra in part_items(lt["parts"]):
            col = "var(--muted)" if v is None else ("var(--green)" if v >= th["consistency_min"] else
                                                    "var(--amber)" if v >= 0.6 else "var(--red)")
            o.append('<tr><td class="l">%s</td><td>%s</td><td class="l"><div class="bar"><i style="width:%.0f%%;background:%s"></i></div></td>'
                     '<td class="l muted">%s</td></tr>' % (
                         esc(nm), fnum(v), 0 if v is None else 100 * max(0.0, min(1.0, v)), col, esc(extra)))
        o.append('<tr><td class="l"><b>score</b></td><td><b>%.2f</b></td><td></td><td></td></tr></tbody></table>' % lt["score"])
    o.append("</section>")
    out.append("".join(o))

    # run health
    o = ['<section id="health"><h2>Run health</h2><div class="grid2"><div><h3>Stage time per stage</h3><table class="tbl"><thead><tr>'
         '<th class="l">Stage</th><th>n</th><th>Median</th><th>p95</th></tr></thead><tbody>']
    allp95 = [v["p95"] for v in S["stage"].values() if v["p95"] is not None]
    smax = max(allp95) if allp95 else 1
    for st in STAGES + sorted(set(S["stage"]) - set(STAGES)):
        v = S["stage"].get(st)
        if not v:
            continue
        o.append('<tr><td class="l">%s</td><td>%d</td><td>%.0f s</td><td style="%s">%.0f s</td></tr>' % (
            esc(st), v["n"], v["median"], cshade(v["p95"], smax, "240,184,89"), v["p95"]))
    if not S["stage"]:
        o.append('<tr><td class="l muted" colspan="4">no run.json timing in the period</td></tr>')
    sn, al = S["snap"], S["alerts"]
    o.append('</tbody></table></div><div><h3>Snapshot, alerts and checker</h3><table class="tbl"><thead><tr><th class="l">Measure</th>'
             '<th>n</th><th>Value</th></tr></thead><tbody>')
    rows = [("Snapshot elapsed, median", sn["ms_n"], "n/a" if sn["ms_median"] is None else "%.0f ms" % sn["ms_median"]),
            ("Snapshot elapsed, p95", sn["ms_n"], "n/a" if sn["ms_p95"] is None else "%.0f ms" % sn["ms_p95"]),
            ("Unavailable rows, total", sn["n"], "%d of %d rows (%s)" % (sn["unavailable"], sn["rows"],
                                                                        pct(sn["unavailable"] / sn["rows"]) if sn["rows"] else "n/a")),
            ("Unavailable rows per snapshot", sn["n"], fnum(sn["unavail_per"], 2)),
            ("Alert latency, median", al["n"], "n/a" if al["median"] is None else "%.0f ms" % al["median"]),
            ("Alert latency, p95", al["n"], "n/a" if al["p95"] is None else "%.0f ms" % al["p95"]),
            ("Checker pass rate", len(S["checks"]), pct(S["check_rate"]) if S["checks"] else "not run")]
    for nm, n, v in rows:
        o.append('<tr><td class="l">%s</td><td>%d</td><td>%s</td></tr>' % (esc(nm), n, esc(v)))
    o.append("</tbody></table>")
    if sn["keys"]:
        kmax = sn["keys"][0][1]
        o.append('<h3>Unavailable sources</h3><table class="tbl"><tbody>%s</tbody></table>' % "".join(
            '<tr><td class="l">%s</td><td style="%s">%d of %d snapshots</td></tr>' % (esc(k), cshade(c, kmax, "255,122,122"), c, sn["n"])
            for k, c in sn["keys"][:8]))
    bad = [c for c in S["checks"] if not c["pass"]]
    if bad:
        o.append('<h3>Runs failing the checker</h3><table class="tbl"><tbody>%s</tbody></table>' % "".join(
            '<tr class="gfail"><td class="l">%s</td><td class="l muted">%s</td></tr>' % (esc(c["run"]), esc("; ".join(c["fails"]) or "FAIL"))
            for c in bad))
    o.append('</div></div><p class="note">p95 is the sorted value at index round(0.95 x (n - 1)), the rule of market_watch.py. '
             'Stage time is finished_at minus started_at from run.json.</p></section>')
    out.append("".join(o))

    # feedback
    fb = S["feedback"]
    eds = S["editions"]
    o = ['<section id="feedback"><h2>Feedback from Trader A, Trader B and Trader C</h2>']
    kinds = [k for k in KINDS if any(kk[1] == k for kk in S["fb_kind"])] + \
        sorted({str(kk[1]) for kk in S["fb_kind"]} - set(KINDS))
    kmax = max(S["fb_kind"].values() or [1])
    o.append('<div class="grid2"><div><h3>Count by edition x kind</h3><table class="heat"><thead><tr><th class="l">Edition</th>%s<th>All</th></tr></thead><tbody>' % (
        "".join("<th>%s</th>" % esc(k) for k in kinds)))
    for e in eds:
        tot = sum(1 for r in fb if r["edition"] == e)
        o.append('<tr><th class="l">%s</th>%s<td class="hc"><div class="hv">%d</div></td></tr>' % (esc(e), "".join(
            '<td class="hc" style="%s"><div class="hv">%s</div></td>' % (cshade(S["fb_kind"].get((e, k), 0), kmax), S["fb_kind"].get((e, k), 0) or "")
            for k in kinds), tot))
    o.append('</tbody></table></div><div><h3>Count by edition x severity</h3><table class="heat"><thead><tr><th class="l">Edition</th>%s<th>Open blockers</th></tr></thead><tbody>' % (
        "".join("<th>%s</th>" % s for s in SEVERITIES)))
    rgb = {"blocker": "255,122,122", "annoying": "240,184,89", "idea": "106,162,255"}
    smax2 = max(S["fb_sev"].values() or [1])
    for e in eds:
        ob = sum(1 for r in S["open_blockers"] if r["edition"] == e)
        o.append('<tr><th class="l">%s</th>%s<td class="hc" style="%s"><div class="hv">%d</div></td></tr>' % (esc(e), "".join(
            '<td class="hc" style="%s"><div class="hv">%s</div></td>' % (cshade(S["fb_sev"].get((e, s), 0), smax2, rgb[s]), S["fb_sev"].get((e, s), 0) or "")
            for s in SEVERITIES), cshade(ob, max(1, ob), "255,122,122") if ob else "", ob))
    o.append('</tbody></table></div></div>')
    # ratings
    rat = S["ratings"]
    scls = {e: "s%d" % i for i, e in enumerate(eds)}
    o.append('<h3>Report ratings over time (1 to 5)</h3>')
    o.append(svg_line_dates([(d, v, e) for d, e, v in rat], 0.5, 5.5, [1, 2, 3, 4, 5], lambda v: "%g" % v,
                            series_cls=scls, H=200))
    leg = []
    for e in eds:
        vs = [v for _, ee, v in rat if ee == e]
        if vs:
            leg.append('<span class="sw" style="background:var(--%s)"></span><b>%s</b> mean %.2f, latest %d, n %d' % (
                {"s0": "accent", "s1": "amber", "s2": "text"}.get(scls[e], "accent"), esc(e), mean(vs), vs[-1], len(vs)))
    o.append('<p class="legend">%s</p>' % (" ".join(leg) or "no ratings in the period"))
    # open blockers
    o.append('<h3>Open blockers</h3><table class="tbl"><thead><tr><th class="l">Id</th><th class="l">Edition</th><th class="l">Kind</th>'
             '<th class="l">Area</th><th class="l">Opened</th><th>Age</th><th class="l">Summary</th></tr></thead><tbody>')
    for r in sorted(S["open_blockers"], key=lambda r: -(r["_age"] or 0)):
        late = r["_age"] is not None and r["_age"] > th["blocker_age_days"]
        gate = r["edition"] in ("trader_a", "trader_b")
        o.append('<tr class="%s"><td class="l">%s</td><td class="l">%s</td><td class="l">%s</td><td class="l">%s</td><td class="l">%s</td>'
                 '<td>%s</td><td class="l">%s</td></tr>' % (
                     "gfail" if late and gate else ("gnotyet" if late else ""), esc(r.get("id")), esc(r["edition"]), esc(r.get("kind")),
                     esc(r.get("area")), esc(r["_date"]),
                     '<span class="%s">%s days</span>' % ("dn" if late else "", r["_age"]) if r["_age"] is not None else "n/a",
                     esc(r.get("summary_en"))))
    if not S["open_blockers"]:
        o.append('<tr><td class="l muted" colspan="7">no open blockers</td></tr>')
    fi = S["finfo"]
    o.append('</tbody></table><p class="note">%d feedback items (%d lines read, duplicate lines dropped by edition and id: %d) from %d sources. '
             'A blocker is open until a line marks it with status closed, resolved, fixed or done, or a later line closes it '
             '(<code>closes</code> or <code>resolves</code> with its id). Age counts to %s; the gate counts Trader A and Trader B only.</p></section>' % (
                 len(fb), fi["lines"], fi["dupes"], len(fi["sources"]), esc(S["report_date"])))
    out.append("".join(o))

    # notes
    ti = S["tinfo"]
    notes = ["Journal <code>%s</code>: %d lines, %d paper trades counted, %d without a numeric result_r, %d not JSON, %d outside the period%s." % (
        esc(os.path.relpath(ti["path"], S["desk"])), ti["lines"], a["n"], ti["no_result"], ti["bad_lines"], ti["out_of_range"],
        "".join(", %d with mode %s left out" % (c, esc(m)) for m, c in sorted(ti["other_mode"].items())))]
    if ti["time_fields"]:
        notes.append("Entry time read from: %s. <code>t_entry</code> as HH:MM:SS is New York time (journal schema)." % esc(
            ", ".join("%s %d" % kv for kv in sorted(ti["time_fields"].items()))))
    if S["tz_note"]:
        notes.append(esc(S["tz_note"]) + ".")
    if S["checker"]:
        notes.append("Checker: <code>%s</code> per run folder, %d runs." % (esc(os.path.relpath(S["checker"], S["desk"]) if S["checker"].startswith(S["desk"]) else S["checker"]), len(S["checks"])))
    else:
        notes.append("Checker not run (--no-check or no check_run.py found); %d run folders in the period." % S["runs_n"])
    notes.append("Numbers per R22: R values carry a sign, green up and red down with an arrow; rates use the %% sign. "
                 "Measurement rules per references/quant/RECONCILE.md: every number shows its n, no verdict below %d cases." % MIN_N)
    out.append('<section id="notes"><h2>Method and inputs</h2><ul class="notes">%s</ul></section>' % "".join("<li>%s</li>" % x for x in notes))

    data = {"version": VERSION, "report_date": S["report_date"], "tz": S["tz"], "period": S["period"],
            "kpi": {"n": a["n"], "mean_r": a["mean"], "se": a["se"], "t": a["t"], "win_rate": a["win_rate"],
                    "max_dd_r": a["max_dd"], "worst_day_r": a["worst_day"], "consistency_latest": lc,
                    "consistency_n": len(cons), "checker_pass_rate": S["check_rate"], "checker_n": len(S["checks"]),
                    "proof": proof},
            "gates": [{k: g[k] for k in ("id", "name", "value", "threshold", "status", "n", "source")} for g in S["gates"]],
            "halves": [{"n": h["n"], "mean_r": h["mean"]} for h in S["halves"]]}
    blob = json.dumps(data, ensure_ascii=False).replace("</", "<\\/")
    out.append('<script id="scorecard-data" type="application/json">%s</script><script>%s</script></div></body></html>' % (blob, JS))
    return "".join(out)


def build(desk, fdirs, dfrom, dto, out, tzname=None, do_check=True, checker=None):
    S = compute(desk, fdirs, dfrom, dto, tzname, do_check, checker)
    doc = render(S)
    if out is None:
        out = os.path.join(desk, "runs", "%s-scorecard" % S["report_date"], "scorecard.html")
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        f.write(doc)
    return S, doc, out


# ---------------------------------------------------------------- screenshots

def find_edge(given=None):
    for p in ([given] if given else []) + EDGE_DEFAULTS:
        if p and os.path.isfile(p):
            return p
    return None


def win_path(p):
    """Path as Edge sees it: Windows form when running under WSL with a Windows Edge."""
    p = os.path.abspath(p)
    if p.startswith("/mnt/") and len(p) > 6 and p[6] == "/":
        return p[5].upper() + ":\\" + p[7:].replace("/", "\\")
    return p


def file_uri(p):
    wp = win_path(p)
    if re.match(r"^[A-Za-z]:\\", wp):
        return "file:///" + wp.replace("\\", "/").replace(" ", "%20")
    return "file://" + wp.replace(" ", "%20")


def edge_run(edge, args, timeout=90):
    prof = tempfile.mkdtemp(prefix="edge-sc-", dir=os.path.dirname(os.path.abspath(__file__)) if edge.startswith("/mnt/") else None)
    try:
        cmd = [edge, "--headless=new", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
               "--disable-extensions", "--user-data-dir=" + win_path(prof)] + args
        r = subprocess.run(cmd, capture_output=True, timeout=timeout)
        return r.returncode, r.stdout.decode("utf-8", "replace")
    finally:
        shutil.rmtree(prof, ignore_errors=True)


def shoot(html_path, shots, edge, width=1440):
    """Full page shot plus one crop per section. Returns the list of PNG paths written."""
    os.makedirs(shots, exist_ok=True)
    uri = file_uri(html_path)
    written = []
    rc, dom = edge_run(edge, ["--dump-dom", "--window-size=%d,1000" % width, uri])
    m = re.search(r'data-h="(\d+)"', dom)
    full_h = int(m.group(1)) + 40 if m else 6000
    plan = [("scorecard-full-%d.png" % width, uri, full_h)]
    for sec in ("gates", "results", "consistency", "health", "feedback"):
        rc, dom = edge_run(edge, ["--dump-dom", "--window-size=%d,800" % width, uri + "?only=" + sec])
        m = re.search(r'data-h="(\d+)"', dom)
        plan.append(("scorecard-%s-%d.png" % (sec, width), uri + "?only=" + sec, int(m.group(1)) + 20 if m else 1600))
    hdr = ("scorecard-header-%d.png" % width, uri, 330)
    plan.insert(1, hdr)
    for name, u, h in plan:
        png = os.path.join(shots, name)
        if os.path.exists(png):
            os.remove(png)
        edge_run(edge, ["--hide-scrollbars", "--force-device-scale-factor=1", "--window-size=%d,%d" % (width, h),
                        "--screenshot=" + win_path(png), u])
        if os.path.isfile(png) and os.path.getsize(png) > 0:
            written.append((png, h))
    return written


# ---------------------------------------------------------------- selftest

def selftest(shots=None, edge=None):
    fails = []

    def check(cond, msg):
        print(("  ok    " if cond else "  FAIL  ") + msg)
        if not cond:
            fails.append(msg)

    def close(x, y, eps=1e-6):
        return x is not None and abs(x - y) < eps

    desk = os.path.join(FIXTURES, "desk")
    inbox = os.path.join(FIXTURES, "inbox")
    if not os.path.isdir(FIXTURES):
        print("SKIP fixtures/scorecard not shipped; selftest needs src fixtures")
        return 0
    tmp = tempfile.mkdtemp(prefix="scorecard-selftest-")
    out = os.path.join(tmp, "runs", "2026-11-13-scorecard", "scorecard.html")
    print("[1] build from fixtures")
    S, doc, path = build(desk, [inbox], None, None, out)
    a = S["all"]
    # Hand math. Fixture: 12 days x 5 paper trades; outcomes W = +2R, L = -1R, S = 0R.
    # Day patterns: WLWLW WSWLW LWLLW WLSLW LWLWL LLLLL | WLWLL WWLSL LLWWL WLWWL WSLWL WWLWL
    # Totals 26 W, 30 L, 4 S. Two mode manual rows, one open row (result_r null), one bad line.
    nW, nL, nS = 26, 30, 4
    n = nW + nL + nS
    m = (nW * 2.0 - nL * 1.0) / n                           # 22 / 60
    var = (nW * 4.0 + nL * 1.0 - n * m * m) / (n - 1)       # (134 - 60 m^2) / 59
    se = math.sqrt(var) / math.sqrt(n)
    check(a["n"] == 60, "paper trades n = 60 (manual and open rows left out), got %s" % a["n"])
    check(S["tinfo"]["other_mode"] == {"manual": 2} and S["tinfo"]["no_result"] == 1 and S["tinfo"]["bad_lines"] == 1,
          "2 manual rows, 1 open row and 1 non JSON line excluded")
    check(close(a["mean"], 22 / 60), "expectancy = (26 x 2 - 30 x 1) / 60 = %.6f, got %s" % (22 / 60, a["mean"]))
    check(close(a["expectancy"], 26 / 60 * 2 - 30 / 60 * 1) and close(a["expectancy"], a["mean"]),
          "p x avg win - q x avg loss (q = 30 / 60) = 22 / 60 equals the mean")
    check(close(a["expectancy_1mp"], 26 / 60 * 2 - 34 / 60 * 1),
          "the (1 - p) form (journal_stats.py) counts the 4 scratches as losses: 18 / 60, got %s" % a["expectancy_1mp"])
    check(close(a["se"], se), "SE = sqrt((134 - 60 m^2) / 59) / sqrt(60) = %.6f, got %s" % (se, a["se"]))
    check(close(a["t"], m / se) and abs(a["t"] - 1.944) < 0.001, "t = mean / SE = %.4f, got %s" % (m / se, a["t"]))
    check(close(a["win_rate"], 26 / 60), "win rate 26 / 60 = 43.3%%, got %s" % pct(a["win_rate"]))
    # cumulative R peaks at 14 after day 5 trade 4, falls to 8 after the Saturday LLLLL: drawdown 6R
    check(close(a["max_dd"], 6.0), "max drawdown 6R (peak 14, trough 8), got %s" % a["max_dd"])
    check(close(a["worst_day"], -5.0), "worst day -5R (Saturday 2026-11-07), got %s" % a["worst_day"])
    check(verdict(a) == "not established", "n 60 with t 1.94 is not established")
    h1, h2 = S["halves"]
    check(h1["n"] == 30 and close(h1["mean"], (12 * 2 - 16) / 30), "first half: 12 W 16 L 2 S, mean 8 / 30, got %s" % h1["mean"])
    check(h2["n"] == 30 and close(h2["mean"], (14 * 2 - 14) / 30), "second half: 14 W 14 L 2 S, mean 14 / 30, got %s" % h2["mean"])
    st = S["by_market"]["us_stocks"]
    check(st["n"] == 20 and close(st["mean"], (8 * 2 - 11) / 20), "us_stocks: 8 W 11 L 1 S, mean 5 / 20, got %s" % st["mean"])
    cr = S["by_market"]["crypto"]
    check(cr["n"] == 40 and close(cr["mean"], (18 * 2 - 19) / 40), "crypto: 18 W 19 L 1 S, mean 17 / 40, got %s" % cr["mean"])
    ca = S["market_session"].get(("crypto", "Asia"))
    check(ca and ca["n"] == 14 and close(ca["mean"], (8 * 2 - 6) / 14), "crypto x Asia: 8 W 6 L, mean 10 / 14, got %s" % (ca and ca["mean"]))
    sn = S["market_session"].get(("us_stocks", "New York"))
    check(sn and sn["n"] == 20, "us_stocks all in New York (t_entry 10:00 and 13:00 New York time), n %s" % (sn and sn["n"]))
    check(("us_stocks", "Asia") not in S["market_session"], "no us_stocks cell in Asia")
    check(S["session_bounds"] == [("Asia", "01:00"), ("London", "09:00"), ("New York", "15:30")],
          "session opens in Europe/Malta in November: Asia 01:00, London 09:00, New York 15:30, got %s" % S["session_bounds"])
    sat = S["by_weekday"].get(5)
    check(sat and sat["n"] == 5 and close(sat["mean"], -1.0), "Saturday: 5 trades all -1R")
    cell = S["weekday_hour"].get((0, 16))
    check(cell and cell["n"] == 2 and close(cell["mean"], (2.0 + -1.0) / 2),
          "Monday 16:00 Malta: NVDA 11-02 W and 11-09 L, mean +0.5R, got %s" % (cell and cell["mean"]))
    check(S["by_setup"]["orb_break"]["n"] == 10 and S["by_exit"]["target"]["n"] == 26 and S["by_exit"]["stop"]["n"] == 30,
          "setup orb_break n 10; exit target n 26, stop n 30")
    print("[2] runs, checker, consistency")
    check(len(S["checks"]) == 24 and sum(1 for c in S["checks"] if c["pass"]) == 23,
          "checker over 24 run folders: 23 pass (2026-11-10-prep fails in the stub)")
    check(close(S["check_rate"], 23 / 24), "checker pass rate 23 / 24 = 95.8%%, got %s" % pct(S["check_rate"]))
    # 02-market durations 200 + 20 i for i 0..11: median (300 + 320) / 2, p95 index round(0.95 x 11) = 10 -> 400
    sm = S["stage"]["02-market"]
    check(sm["n"] == 12 and close(sm["median"], 310.0) and close(sm["p95"], 400.0),
          "02-market stage: n 12, median 310 s, p95 400 s, got %s" % sm)
    check(S["stage"]["06-live"]["n"] == 12 and close(S["stage"]["06-live"]["median"], 3600.0), "06-live: n 12, median 3600 s")
    sp = S["snap"]
    check(sp["n"] == 12 and close(sp["ms_median"], 1550.0) and close(sp["ms_p95"], 2000.0),
          "snapshot elapsed 1000 + 100 i: median 1550 ms, p95 index 10 = 2000 ms, got %s %s" % (sp["ms_median"], sp["ms_p95"]))
    check(sp["unavailable"] == 12 and sp["rows"] == 72 and sp["keys"] == [("funding", 8), ("open_interest", 4)],
          "unavailable rows 12 of 72 (funding 8, open_interest 4)")
    al = S["alerts"]
    # 11 runs x (10, 20, 30) + (30, 900): 35 values, median 18th = 20, p95 index round(0.95 x 34) = 32 -> 30
    check(al["n"] == 35 and close(al["median"], 20.0) and close(al["p95"], 30.0),
          "alert latency n 35, median 20 ms, p95 30 ms, got %s" % al)
    cs = S["consistency"]
    check([c["score"] for c in cs] == [0.72, 0.81, 0.86] and cs[-1]["date"] == "2026-11-12",
          "3 consistency files, latest 2026-11-12 score 0.86 (its date read from runs[0], consistency.py shape)")
    pi = part_items(cs[-1]["parts"])
    check(len(pi) == 6 and pi[4][:2] == ("verdict_agreement", 0.75) and pi[4][2] == "n 3, weight 0.1",
          "latest parts: 6 parts, verdict_agreement 0.75 with n 3, weight 0.1, got %s" % (pi[4:5],))
    check(part_items(cs[0]["parts"])[0][:2] == ("candidates_jaccard", 0.6), "plain number parts read too")
    print("[3] feedback")
    fi = S["finfo"]
    check(len(S["feedback"]) == 11 and fi["dupes"] == 1 and fi["lines"] == 12,
          "feedback: 12 lines, 1 duplicate (trader_b FB-20261112-1 in two bundles), 11 items, got %d %d %d" % (
              len(S["feedback"]), fi["dupes"], fi["lines"]))
    check(S["fb_kind"].get(("trader_a", "rating")) == 2 and S["fb_kind"].get(("trader_b", "bug")) == 1
          and S["fb_sev"].get(("trader_a", "blocker")) == 1 and S["fb_sev"].get(("trader_b", "blocker")) == 2,
          "counts: trader_a rating 2, trader_b bug 1, trader_a blocker 1, trader_b blocker 2")
    ob = sorted((r["edition"], r["id"], r["_age"]) for r in S["open_blockers"])
    check(ob == [("trader_b", "FB-20261111-1", 2), ("trader_a", "FB-20261104-1", 9), ("trader_c", "FB-20261102-1", 11)],
          "open blockers: trader_b 2 days, trader_a 9 days, trader_c 11 days (trader_b FB-20261106-1 resolved), got %s" % ob)
    jr = [v for _, e, v in S["ratings"] if e == "trader_a"]
    ar = [v for _, e, v in S["ratings"] if e == "trader_b"]
    check(jr == [4, 5] and ar == [3, 4], "ratings trader_a 4, 5 and trader_b 3, 4")
    print("[4] proof gates")
    gs = {g["id"]: g for g in S["gates"]}
    exp = {"P1": "not yet", "P2": "not yet", "R1": "not yet", "R2": "not yet", "R3": "pass", "R4": "pass", "F1": "fail"}
    check({k: g["status"] for k, g in gs.items()} == exp, "gate status %s" % {k: g["status"] for k, g in gs.items()})
    check(all(g["source"] == "PROPOSED" for g in S["gates"]), "no Proof gates section in the fixture SETUP.md: all PROPOSED")
    check(S["proof"][0] == "NOT PROVEN" and S["proof"][2] == "2 of 7 gates pass, 1 fail", "proof status %s" % (S["proof"],))
    parsed = parse_gates("# SETUP\n### Proof gates\n- Consistency score: at least 0.85 over 30 replay days\n"
                         "- Checker pass rate: 98%\n- Paper trades: 150\n- Expectancy t: 2.5\n- Max drawdown: 8R\n"
                         "- Open blocker age: 5 days\n- Walk forward second half: 0.1R\n### Next\n- Paper trades: 999\n")
    check(parsed == {"consistency_min": 0.85, "replay_days": 30, "checker_pass_pct": 98.0, "trades_min": 150, "t_min": 2.5,
                     "max_dd_r": 8.0, "blocker_age_days": 5, "wf_second_half_min_r": 0.1},
          "Proof gates section parsed, next section ignored: %s" % parsed)
    print("[5] date filter")
    S2 = compute(desk, [inbox], "2026-11-08", "2026-11-13", do_check=False)
    check(S2["all"]["n"] == 30 and close(S2["all"]["mean"], 14 / 30) and S2["report_date"] == "2026-11-13",
          "--from 2026-11-08 --to 2026-11-13: n 30, mean 14 / 30")
    check(len(S2["consistency"]) == 2 and len(S2["feedback"]) == 5,
          "filter keeps 2 replays and 5 feedback items (trader_c 11-09, trader_a 11-10 and 11-11, trader_b 11-11 and 11-12), got %d %d" % (
        len(S2["consistency"]), len(S2["feedback"])))
    z = Zone("Europe/Malta")
    z.zi, z.rule = None, FALLBACK_ZONES["Europe/Malta"]
    zn = Zone("America/New_York")
    zn.zi, zn.rule = None, FALLBACK_ZONES["America/New_York"]
    u1 = datetime(2026, 11, 2, 15, 0, tzinfo=timezone.utc)
    u2 = datetime(2026, 7, 1, 15, 0, tzinfo=timezone.utc)
    check(z.to_local(u1).hour == 16 and z.to_local(u2).hour == 17 and zn.to_local(u1).hour == 10 and zn.to_local(u2).hour == 11
          and zn.from_local(datetime(2026, 11, 2, 9, 30)) == datetime(2026, 11, 2, 14, 30, tzinfo=timezone.utc),
          "fallback DST rules (no tzdata): Malta CET and CEST, New York EST and EDT")
    print("[6] html")
    check(not any(c in doc for c in BAD_CHARS), "no em or en dash in the HTML")
    check("http://" not in doc and "https://" not in doc and "<link" not in doc and " src=" not in doc,
          "self contained: no http(s) reference, no link or src tag")
    for tok in ("#0a0c10", "#121620", "#171c26", "#212836", "#e6ebf2", "#8a94a6", "#6aa2ff", "#3ddc91", "#f0b859", "#ff7a7a"):
        if tok not in doc:
            check(False, "token %s in CSS" % tok)
    check(doc.count("not established") >= 5 and "PROPOSED" in doc and "&#9650;" in doc and "&#9660;" in doc,
          "shows not established, PROPOSED and up and down arrows")
    check("Gate dropped NVDA without a reason line" in doc and "43.3%" in doc and "+0.37R" in doc,
          "open blocker summary, win rate 43.3% and expectancy +0.37R rendered")
    m2 = re.search(r'<script id="scorecard-data" type="application/json">(.*?)</script>', doc, re.S)
    blob = json.loads(m2.group(1)) if m2 else {}
    check(blob.get("kpi", {}).get("n") == 60, "embedded data block parses, n 60")
    with open(path, encoding="utf-8") as f:
        check(f.read() == doc, "written to %s" % path)
    if shots:
        print("[7] headless render")
        e = find_edge(edge)
        if not e:
            check(False, "Edge not found for --shots")
        else:
            os.makedirs(shots, exist_ok=True)
            keep = os.path.join(shots, "scorecard-fixture.html")
            shutil.copyfile(path, keep)
            for png, h in shoot(keep, shots, e):
                print("  shot  %s (1440 x %d)" % (png, h))
            check(os.path.isfile(os.path.join(shots, "scorecard-full-1440.png")), "full page shot written")
    shutil.rmtree(tmp, ignore_errors=True)
    print()
    if fails:
        print("SELFTEST FAILED: %d check(s)" % len(fails))
        return 1
    print("SELFTEST PASSED")
    return 0


# ---------------------------------------------------------------- main

def main(argv=None):
    ap = argparse.ArgumentParser(description="Weekly desk scorecard (one self contained HTML).")
    ap.add_argument("--desk", help="desk directory (journal/, runs/, feedback/, _config/)")
    ap.add_argument("--feedback-dir", action="append", default=[], help="folder with ingested feedback bundles (repeatable)")
    ap.add_argument("--from", dest="dfrom", help="first date YYYY-MM-DD")
    ap.add_argument("--to", dest="dto", help="last date YYYY-MM-DD, also the report date")
    ap.add_argument("--out", help="output HTML (default <desk>/runs/<report date>-scorecard/scorecard.html)")
    ap.add_argument("--tz", help="profile timezone (default: Timezone line of _config/SETUP.md, else UTC)")
    ap.add_argument("--no-check", action="store_true", help="do not run check_run.py per run")
    ap.add_argument("--checker", help="path to check_run.py (default the desk's tools/check_run.py)")
    ap.add_argument("--shots", help="also render headless with Edge at 1440 wide into this folder")
    ap.add_argument("--edge", help="path to msedge.exe")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest(a.shots, a.edge)
    if not a.desk:
        ap.error("--desk is required (or --selftest)")
    for d in (a.dfrom, a.dto):
        if d and not DATE_RE.match(d):
            ap.error("dates are YYYY-MM-DD")
    S, doc, out = build(a.desk, a.feedback_dir, a.dfrom, a.dto, a.out, a.tz, not a.no_check, a.checker)
    al = S["all"]
    print("wrote %s" % out)
    print("paper trades %d, expectancy %s (SE %s, t %s), win rate %s, max DD %s, proof %s: %s" % (
        al["n"], fr(al["mean"]), fnum(al["se"]), fnum(al["t"]), pct(al["win_rate"]),
        "n/a" if al["max_dd"] is None else "%.2fR" % al["max_dd"], S["proof"][0], S["proof"][2]))
    if a.shots:
        e = find_edge(a.edge)
        if not e:
            print("Edge not found; no shots")
            return 1
        for png, h in shoot(out, a.shots, e):
            print("shot %s" % png)
    return 0


if __name__ == "__main__":
    sys.exit(main())
