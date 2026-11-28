#!/usr/bin/env python3
"""Paper simulator: fills a prep run's tickets on paper from the live watcher stream.

Paper only (owner ruling R21): this tool sends no order anywhere, opens no
network connection and holds no key. Stdlib only, Python 3.9+. Spec:
05-package/PROOF-HARNESS-2026-11-12.md component 1.

Inputs
  --prep-run runs/<id>   04-gate.json (tickets) and 00-snapshot.json (slippage)
  --live-run runs/<id>   watch mode: follows live-state.json and alerts.jsonl
                         written by tools/market_watch.py as they grow
  --replay FILE          replay mode: a recorded raw stream (market_watch
                         --record format, one {"venue", "recv_ms", "msg"} per
                         line) is pushed offline through market_watch's own
                         alert logic; same inputs give the same trades
  --profile FILE         _config/SETUP.md: crypto maker and taker fee, max
                         attempts per idea, timezone, session window
  --fee-bps N            overrides the profile fee (maker and taker both N bps)

Rules per ticket (one candidate of 04-gate.json, index as market_watch uses it)
  trigger   retest_hold by default; break_close when the ticket's setup says
            breakout (breakout, break out, Ausbruch) and not retest. Only the
            ticket's own alert (alert.ticket.index) enters; every other alert
            is ignored.
  entry     long at the ask, short at the bid, at the moment of the alert
            (replay: the book in market_watch's state at that message; watch:
            live-state.json read right after the alert line), plus square
            root slippage: fill = px * (1 + dir * slip).
  slippage  slip = slippage_pct / 100 * sqrt(planned notional / snapshot
            notional), from 00-snapshot.json computed.per_symbol.<sym>.
            slippage_at_<N>_usd (RECONCILE 9.3 scaled to the ticket's size;
            planned notional = qty * limit). No snapshot row: slip 0, flagged.
  ran away  no fill when the fill is more than --max-chase-r (0.2) of the
            ticket's risk per unit beyond the limit, or already at the
            target. Not an attempt; a later trigger may still fill.
  attempts  one position per ticket at a time; at most the ticket's
            `attempts`, else the profile's max attempts per idea, else 1.
  exits     stop: a trade price at or through the stop; fill at the bid
            (long) or ask (short) at that moment, never better than the stop,
            with slippage, taker fee. target: a trade price at or through
            the target; resting limit fill at the target, no slippage, maker
            fee (taker when maker unknown). window_end: the session window end
            from the profile (or --window-end); fill at bid or ask with
            slippage, taker fee. stream_end: the stream stopped before the
            window end (recording over, watcher stopped); same fill as
            window_end. Stop and target inside one watch poll: stop first.
  fees      entry taker; rates from the profile line with maker and taker
            (percent or bps), or --fee-bps.

R arithmetic (risk_money = the ticket's risk_money, else qty * |limit - stop|)
  result_money = (exit - entry) * dir * qty - fee_entry - fee_exit
  result_r     = result_money / risk_money
  cost_money   = fee_entry + fee_exit + |entry - mid_at_entry| * qty
                 + |exit - mid_at_exit| * qty   (0 for a target limit exit)
  cost_r       = cost_money / risk_money  (spread crossed, slippage, fees)
  so result_r  = the move from the mids (or target) in R minus cost_r.
  mae_r        = worst trade price against the entry fill while open, in R
                 (zero or negative); mfe_r = best, zero or positive.

Outputs
  journal/trades.jsonl            one line per closed trade, mode "paper",
                                  deduplicated by trade_id (a re run of the
                                  same day adds nothing)
  runs/<live-id>/paper-skipped.jsonl  {"skipped": true, "reason": ...} per
                                  ticket without a trade: trigger_never_fired,
                                  ran_away, after_window_end, stale_trigger,
                                  not_watched, no_numbers

Usage:
  python3 tools/paper_sim.py --prep-run runs/<id> --live-run runs/<id> \
      [--replay FILE] [--fee-bps N] [--profile _config/SETUP.md] \
      [--journal journal/trades.jsonl] [--window-end ISO] [--max-chase-r 0.2] \
      [--near-bps 10] [--poll-s 0.5] [--dry-run]
  python3 tools/paper_sim.py --selftest
"""
import argparse
import contextlib
import hashlib
import io
import json
import math
import os
import re
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
WS = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import market_watch as mw  # noqa: E402  (same folder, stdlib only, no network on import)

VERSION = "1.0"
FIXTURE_DIR = os.path.join(HERE, "fixtures", "paper")
RUN_DATE = re.compile(r"^(\d{4}-\d{2}-\d{2})-")
BREAKOUT = re.compile(r"break\s*-?\s*out|ausbruch", re.I)
RETEST = re.compile(r"retest", re.I)


# ---------------------------------------------------------------- helpers

def num(v):
    return mw.num(v)


def iso(ms):
    return mw.iso(ms)


def parse_iso_ms(text):
    return mw.parse_iso_ms(text)


def r8(x):
    return None if x is None else round(x, 8)


def r6(x):
    return None if x is None else round(x, 6)


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def run_id(path):
    return os.path.basename(os.path.normpath(path)) if path else None


def run_date(path):
    m = RUN_DATE.match(run_id(path) or "")
    return m.group(1) if m else None


def write_jsonl_atomic(path, rows):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    os.replace(tmp, path)


def append_journal(path, trades):
    """Append trades whose trade_id is not in the journal yet; returns (added, already)."""
    have = set()
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                if isinstance(obj, dict) and obj.get("trade_id"):
                    have.add(obj["trade_id"])
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    added, already = 0, 0
    with open(path, "a", encoding="utf-8", newline="\n") as f:
        for t in trades:
            if t["trade_id"] in have:
                already += 1
                continue
            f.write(json.dumps(t) + "\n")
            have.add(t["trade_id"])
            added += 1
    return added, already


# ---------------------------------------------------------------- profile

def read_text(path):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except OSError:
        return ""


def _rate(text, word):
    m = re.search(word + r"[^0-9\n]{0,20}?(\d+(?:[.,]\d+)?)\s*(%|bps|bp)?", text, re.I)
    if not m:
        return None
    v = float(m.group(1).replace(",", "."))
    return v / 1e4 if (m.group(2) or "%").lower().startswith("bp") else v / 100.0


def profile_fees(text):
    """Crypto maker and taker fee from the profile line naming them; rates as fractions."""
    for line in text.splitlines():
        low = line.lower()
        if "crypto" in low and ("maker" in low or "taker" in low or "fee" in low or "gebühr" in low):
            if "fill in" in low:
                return {"maker": None, "taker": None, "source": "profile: FILL IN"}
            val = line.split(":", 1)[1] if ":" in line else line
            mk, tk = _rate(val, "maker"), _rate(val, "taker")
            if mk is None and tk is None:
                one = _rate(val, "")
                mk = tk = one
            if mk is not None or tk is not None:
                return {"maker": mk, "taker": tk, "source": "profile: %s" % line.strip().lstrip("- ")}
    return {"maker": None, "taker": None, "source": "profile: no crypto fee line"}


def profile_attempts(text):
    m = re.search(r"(?:Max attempts per idea|Versuche pro Idee)\s*:\s*(?:bis zu\s*)?(\d+)", text, re.I)
    return int(m.group(1)) if m else None


def profile_tz(text):
    m = re.search(r"(?:Zeitzone|Timezone)\s*:\s*([A-Za-z_]+/[A-Za-z_/+-]+|UTC)", text)
    return m.group(1) if m else None


def profile_window(text, market="crypto"):
    """(start 'HH:MM', end 'HH:MM') for a market from a session line that is filled in."""
    for line in text.splitlines():
        if "fill in" in line.lower():
            continue
        m = re.search(r"\b%s\b[^0-9\n]{0,20}(\d{1,2}):(\d{2})\s*(?:to|bis|-)\s*(\d{1,2}):(\d{2})" % market, line, re.I)
        if m:
            return ("%02d:%s" % (int(m.group(1)), m.group(2)), "%02d:%s" % (int(m.group(3)), m.group(4)))
    return None


def window_ms(date, window, tzname):
    """UTC ms of the window (start, end) on a date in the trader's timezone; None when unknown."""
    if not (date and window and tzname):
        return None
    try:
        if tzname == "UTC":
            tz = timezone.utc
        else:
            from zoneinfo import ZoneInfo
            tz = ZoneInfo(tzname)
    except Exception:
        return None
    d = datetime.strptime(date, "%Y-%m-%d")
    sh, sm = (int(x) for x in window[0].split(":"))
    eh, em = (int(x) for x in window[1].split(":"))
    start = d.replace(hour=sh, minute=sm, tzinfo=tz)
    end = d.replace(hour=eh, minute=em, tzinfo=tz)
    if end <= start:
        end = (d + timedelta(days=1)).replace(hour=eh, minute=em, tzinfo=tz)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)


# ---------------------------------------------------------------- snapshot slippage

def snapshot_slippage(prep_dir):
    """{symbol: (slippage fraction at the reference notional, reference notional)} from 00-snapshot.json."""
    path = os.path.join(prep_dir, "00-snapshot.json")
    if not os.path.isfile(path):
        return {}, "no 00-snapshot.json"
    doc = load_json(path)
    ref = num((doc.get("meta") or {}).get("notional_usd"))
    out = {}
    for sym, comp in ((doc.get("computed") or {}).get("per_symbol") or {}).items():
        for k, v in (comp or {}).items():
            m = re.match(r"slippage_at_(\d+)_usd$", k)
            if m and isinstance(v, dict) and v.get("slippage_pct") is not None:
                out[sym.upper()] = (float(v["slippage_pct"]) / 100.0, ref or float(m.group(1)))
    return out, "00-snapshot.json"


# ---------------------------------------------------------------- tickets

class PaperTicket:
    def __init__(self, index, raw, symbol, direction, level, limit, stop, target, qty, risk_money,
                 trigger_kind, attempts, slip, slip_src):
        self.index, self.raw, self.symbol, self.dir = index, raw, symbol, direction
        self.level, self.limit, self.stop, self.target = level, limit, stop, target
        self.qty, self.risk_money = qty, risk_money
        self.unit_risk = abs(limit - stop)
        self.trigger_kind, self.attempts = trigger_kind, attempts
        self.slip, self.slip_src = slip, slip_src
        self.market = raw.get("market") or "crypto"


def trigger_kind_of(raw):
    setup = str(raw.get("setup") or "")
    if BREAKOUT.search(setup) and not RETEST.search(setup):
        return "break_close"
    return "retest_hold"


def build_tickets(prep_dir, symbols, profile_text, slip_table):
    """(paper tickets, market_watch tickets, skip rows) for the watched symbols."""
    mtk, skipped = mw.load_tickets(prep_dir, symbols)
    attempts_default = profile_attempts(profile_text) or 1
    out, kept, skips = [], [], []
    for s in skipped:
        skips.append({"ticket_index": s["index"], "symbol": s["symbol"], "market": s.get("market"),
                      "reason": "not_watched", "detail": s["reason"]})
    for t in mtk:
        raw = t.raw
        qty, risk = num(raw.get("size")), num(raw.get("risk_money"))
        if t.limit is None or t.stop is None or t.target is None or t.limit == t.stop:
            skips.append({"ticket_index": t.index, "symbol": t.symbol, "market": raw.get("market"),
                          "reason": "no_numbers", "detail": "limit, stop and target must be numbers, limit not on the stop"})
            continue
        unit = abs(t.limit - t.stop)
        if qty is None and risk is not None:
            qty = risk / unit
        if risk is None and qty is not None:
            risk = qty * unit
        if not qty or not risk:
            skips.append({"ticket_index": t.index, "symbol": t.symbol, "market": raw.get("market"),
                          "reason": "no_numbers", "detail": "size and risk_money both missing"})
            continue
        att = int(num(raw.get("attempts")) or attempts_default)
        if t.symbol in slip_table:
            frac, ref = slip_table[t.symbol]
            slip = frac * math.sqrt(qty * t.limit / ref) if ref else frac
            src = "00-snapshot sqrt scaled to %.2f notional" % (qty * t.limit)
        else:
            slip, src = 0.0, "none (no snapshot slippage row)"
        out.append(PaperTicket(t.index, raw, t.symbol, t.dir, t.level, t.limit, t.stop, t.target, qty, risk,
                               trigger_kind_of(raw), att, slip, src))
        kept.append(t)
    return out, kept, skips


# ---------------------------------------------------------------- engine

class Engine:
    """Ticket book on paper. Deterministic: state changes only through the calls below."""

    def __init__(self, tickets, prep_id, live_id, date, fees, window_end_ms=None, max_chase_r=0.2, source="replay"):
        self.tickets = {t.index: t for t in tickets}
        self.prep_id, self.live_id, self.date = prep_id, live_id, date
        self.fees, self.window_end_ms, self.max_chase_r, self.source = fees, window_end_ms, max_chase_r, source
        self.open = {}
        self.trades = []
        self.used = {t.index: 0 for t in tickets}
        self.events = {t.index: [] for t in tickets}
        self.ended = False

    def fee(self, kind):
        f = self.fees.get(kind)
        if f is None:
            f = self.fees.get("taker") if kind == "maker" else self.fees.get("maker")
        return f or 0.0

    def on_alert(self, alert, alert_id, quote, ts_ms):
        tix = alert.get("ticket") or {}
        tk = self.tickets.get(tix.get("index"))
        if tk is None or alert.get("symbol") != tk.symbol or alert.get("kind") != tk.trigger_kind:
            return None
        ev = {"alert": alert_id, "ts": alert.get("ts"), "kind": alert.get("kind")}
        if self.ended or (self.window_end_ms and ts_ms >= self.window_end_ms):
            ev["event"] = "after_window_end"
            self.events[tk.index].append(ev)
            return None
        if tk.index in self.open:
            ev["event"] = "in_position"
            self.events[tk.index].append(ev)
            return None
        if self.used[tk.index] >= tk.attempts:
            ev["event"] = "attempts_used"
            self.events[tk.index].append(ev)
            return None
        bid, ask = quote.get("bid"), quote.get("ask")
        if not bid or not ask:
            ev["event"] = "no_quote"
            self.events[tk.index].append(ev)
            return None
        px = ask if tk.dir > 0 else bid
        fill = px * (1 + tk.dir * tk.slip)
        chase_r = (fill - tk.limit) * tk.dir / tk.unit_risk
        if chase_r > self.max_chase_r or (tk.target - fill) * tk.dir <= 0:
            ev.update({"event": "ran_away", "fill_would_be": r8(fill), "limit": tk.limit,
                       "chase_r": r6(chase_r), "max_chase_r": self.max_chase_r})
            self.events[tk.index].append(ev)
            return None
        self.used[tk.index] += 1
        mid = (bid + ask) / 2.0
        pos = {"t": tk, "attempt": self.used[tk.index], "entry": fill, "entry_ms": ts_ms, "entry_mid": mid,
               "quote_entry": {"bid": bid, "ask": ask}, "fee_entry": fill * tk.qty * self.fee("taker"),
               "best": fill, "worst": fill,
               "trigger": {"id": alert_id, "ts": alert.get("ts"), "kind": alert.get("kind")}}
        self.open[tk.index] = pos
        ev["event"] = "filled"
        self.events[tk.index].append(ev)
        return pos

    def update(self, pos, ts_ms, hi, lo, quote, ambiguous_ok=False):
        """Prices seen since the last call (hi and lo; one trade gives hi == lo). True when closed."""
        tk = pos["t"]
        if hi is None or lo is None:
            return False
        fav, adv = (hi, lo) if tk.dir > 0 else (lo, hi)
        if (fav - pos["best"]) * tk.dir > 0:
            pos["best"] = fav
        if (adv - pos["worst"]) * tk.dir < 0:
            pos["worst"] = adv
        stop_hit = (adv - tk.stop) * tk.dir <= 0
        tgt_hit = (fav - tk.target) * tk.dir >= 0
        if stop_hit:
            self.close(pos, ts_ms, quote, "stop", ambiguous=tgt_hit and ambiguous_ok)
            return True
        if tgt_hit:
            self.close(pos, ts_ms, quote, "target")
            return True
        return False

    def on_trade(self, sym, ts_ms, price, quote):
        for idx in sorted(self.open):
            pos = self.open.get(idx)
            if pos and pos["t"].symbol == sym:
                self.update(pos, ts_ms, price, price, quote)

    def close(self, pos, ts_ms, quote, reason, ambiguous=False):
        tk = pos["t"]
        bid, ask = quote.get("bid"), quote.get("ask")
        if reason == "target":
            exit_px, exit_mid, fee_rate = tk.target, None, self.fee("maker")
        else:
            px = bid if tk.dir > 0 else ask
            if px is None:
                px = tk.stop if reason == "stop" else (pos["best"] + pos["worst"]) / 2.0
            if reason == "stop":
                px = min(px, tk.stop) if tk.dir > 0 else max(px, tk.stop)
            exit_mid = (bid + ask) / 2.0 if bid and ask else px
            exit_px = px * (1 - tk.dir * tk.slip)
            fee_rate = self.fee("taker")
        q = tk.qty
        fee_exit = exit_px * q * fee_rate
        result = (exit_px - pos["entry"]) * tk.dir * q - pos["fee_entry"] - fee_exit
        crossing = abs(pos["entry"] - pos["entry_mid"]) * q + (abs(exit_px - exit_mid) * q if exit_mid is not None else 0.0)
        cost = pos["fee_entry"] + fee_exit + crossing
        R = tk.risk_money
        tid = "paper:%s:%s:%d:%d" % (self.prep_id, self.live_id, tk.index, pos["attempt"])
        rec = {
            "date": self.date or (iso(pos["entry_ms"]) or "")[:10],
            "symbol": tk.symbol, "market": tk.market, "direction": "long" if tk.dir > 0 else "short",
            "entry": r8(pos["entry"]), "exit": r8(exit_px), "qty": r8(q),
            "result_money": r6(result), "result_r": r6(result / R), "cost_r": r6(cost / R),
            "mae_r": r6(min(0.0, (pos["worst"] - pos["entry"]) * tk.dir * q / R)),
            "mfe_r": r6(max(0.0, (pos["best"] - pos["entry"]) * tk.dir * q / R)),
            "exit_reason": reason, "trigger_alert": pos["trigger"],
            "prep_run": self.prep_id, "live_run": self.live_id, "mode": "paper",
            "trade_id": tid, "ticket_index": tk.index, "attempt": pos["attempt"],
            "setup": tk.raw.get("setup"), "grade": tk.raw.get("grade"), "trigger_kind": tk.trigger_kind,
            "entry_ts": iso(pos["entry_ms"]), "exit_ts": iso(ts_ms), "risk_money": r6(R),
            "planned": {"key_level": tk.level, "limit": tk.limit, "stop": tk.stop, "target": tk.target},
            "costs": {"fee_entry": r8(pos["fee_entry"]), "fee_exit": r8(fee_exit), "crossing_money": r8(crossing),
                      "slippage_frac": r8(tk.slip), "slippage_source": tk.slip_src,
                      "fee_source": self.fees.get("source")},
            "quote_entry": pos["quote_entry"], "quote_exit": {"bid": bid, "ask": ask},
            "source": self.source, "places_orders": False,
        }
        if ambiguous:
            rec["ambiguous_order"] = True
        self.trades.append(rec)
        del self.open[tk.index]
        return rec

    def close_all(self, ts_ms, quotes, reason):
        for idx in sorted(self.open):
            pos = self.open[idx]
            self.close(pos, ts_ms, quotes.get(pos["t"].symbol, {}), reason)
        self.ended = True

    def skipped(self, pre_skips=()):
        rows = []
        base = {"prep_run": self.prep_id, "live_run": self.live_id, "mode": "paper", "date": self.date}
        for s in pre_skips:
            r = {"skipped": True}
            r.update(s)
            r.update(base)
            rows.append(r)
        traded = {t["ticket_index"] for t in self.trades}
        for idx in sorted(self.tickets):
            if idx in traded:
                continue
            tk, evs = self.tickets[idx], self.events[idx]
            kinds = [e["event"] for e in evs]
            if "ran_away" in kinds:
                reason = "ran_away"
            elif "stale_trigger" in kinds:
                reason = "stale_trigger"
            elif "after_window_end" in kinds:
                reason = "after_window_end"
            elif "no_quote" in kinds:
                reason = "no_quote"
            else:
                reason = "trigger_never_fired"
            r = {"skipped": True, "reason": reason, "ticket_index": idx, "symbol": tk.symbol, "market": tk.market,
                 "direction": "long" if tk.dir > 0 else "short", "trigger_kind": tk.trigger_kind,
                 "planned": {"key_level": tk.level, "limit": tk.limit, "stop": tk.stop, "target": tk.target},
                 "events": evs}
            r.update(base)
            rows.append(r)
        return rows


# ---------------------------------------------------------------- setup shared by both modes

def prepare(prep_dir, live_dir, symbols, profile_path, fee_bps, window_end_iso, date_hint_ms=None):
    text = read_text(profile_path) if profile_path else ""
    fees = profile_fees(text)
    if fee_bps is not None:
        fees = {"maker": fee_bps / 1e4, "taker": fee_bps / 1e4, "source": "--fee-bps %s" % fee_bps}
    slip_table, _ = snapshot_slippage(prep_dir)
    tickets, mtickets, pre = build_tickets(prep_dir, symbols, text, slip_table)
    date = run_date(live_dir) or (iso(date_hint_ms)[:10] if date_hint_ms else None)
    info = {"fees": fees, "date": date, "profile": profile_path, "tz": profile_tz(text),
            "window": profile_window(text, "crypto")}
    if window_end_iso:
        wend = parse_iso_ms(window_end_iso)
        info["window_end_source"] = "--window-end"
    else:
        w = window_ms(date, info["window"], info["tz"])
        wend = w[1] if w else None
        info["window_end_source"] = "profile" if w else "unknown (no filled session window, timezone or zoneinfo)"
    info["window_end"] = iso(wend)
    eng = Engine(tickets, run_id(prep_dir), run_id(live_dir), date, fees, wend)
    return eng, mtickets, pre, info


def finish(eng, pre, live_dir, journal, dry_run):
    skips = eng.skipped(pre)
    if not dry_run:
        os.makedirs(live_dir, exist_ok=True)
        write_jsonl_atomic(os.path.join(live_dir, "paper-skipped.jsonl"), skips)
        added, already = append_journal(journal, eng.trades)
    else:
        added, already = 0, 0
    return skips, added, already


# ---------------------------------------------------------------- replay mode

def stream_symbols(recs):
    syms = set()
    for r in recs:
        msg = r.get("msg") or {}
        if r.get("venue") == "bybit":
            if msg.get("topic"):
                syms.add(msg["topic"].split(".")[-1].upper())
        else:
            data = msg.get("data", msg)
            s = (data.get("s") if isinstance(data, dict) else None) or str(msg.get("stream", "")).split("@")[0]
            if s:
                syms.add(str(s).upper())
    return sorted(syms)


def trade_prices(r):
    msg = r.get("msg") or {}
    if r.get("venue") == "bybit":
        if str(msg.get("topic", "")).startswith("publicTrade"):
            return [(msg["topic"].split(".")[-1].upper(), float(t["p"])) for t in msg.get("data") or []]
        return []
    data = msg.get("data", msg)
    if isinstance(data, dict) and (str(msg.get("stream", "")).endswith("@aggTrade") or data.get("e") == "aggTrade"):
        return [(str(data["s"]).upper(), float(data["p"]))]
    return []


def venue_offset(recs):
    """Venue clock minus receive clock: median of (event time - recv) over messages that carry one."""
    d = []
    for r in recs:
        msg = r.get("msg") or {}
        e = (msg.get("data") or {}).get("E") if isinstance(msg.get("data"), dict) else None
        e = e or msg.get("ts")
        if e and r.get("recv_ms"):
            d.append(float(e) - float(r["recv_ms"]))
        if len(d) >= 201:
            break
    if not d:
        return 0.0
    d.sort()
    return d[len(d) // 2]


def replay(prep_dir, live_dir, stream_path, profile_path=None, fee_bps=None, journal=None, window_end_iso=None,
           near_bps=10.0, max_chase_r=0.2, dry_run=False, verbose=False):
    with open(stream_path, encoding="utf-8") as f:
        recs = [json.loads(x) for x in f if x.strip()]
    symbols = stream_symbols(recs)
    offset = venue_offset(recs)
    first_ms = float(recs[0]["recv_ms"]) + offset if recs else None
    eng, mtickets, pre, info = prepare(prep_dir, live_dir, symbols, profile_path, fee_bps, window_end_iso, first_ms)
    eng.max_chase_r = max_chase_r
    eng.source = "replay:%s" % os.path.basename(stream_path)
    clock = [float(recs[0]["recv_ms"]) / 1000.0 if recs else 0.0]
    desk = mw.Desk(symbols, mtickets, live_dir or ".", int(first_ms or 0), near_bps=near_bps,
                   clock=lambda: clock[0], write_files=False)
    desk.offset_ms = offset
    seen = [0]
    sink = io.StringIO()

    def quotes():
        return {s: {"bid": st.bid, "ask": st.ask} for s, st in desk.syms.items()}

    def drain(venue_ms):
        new = desk.alerts[seen[0]:]
        seen[0] = len(desk.alerts)
        for k, a in enumerate(new, start=seen[0] - len(new) + 1):
            st = desk.syms.get(a["symbol"])
            q = {"bid": st.bid, "ask": st.ask} if st else {}
            eng.on_alert(a, "%s#%d" % (eng.source, k), q, venue_ms)

    last_ms = first_ms
    prev_recv = None
    for r in recs:
        recv = float(r["recv_ms"])
        venue_ms = recv + offset
        if eng.window_end_ms and venue_ms >= eng.window_end_ms:
            eng.close_all(eng.window_end_ms, quotes(), "window_end")
            last_ms = eng.window_end_ms
            break
        with (contextlib.nullcontext() if verbose else contextlib.redirect_stdout(sink)):
            if prev_recv is not None:
                tk_ms = prev_recv + 1000.0
                steps = 0
                while tk_ms < recv and steps < 600:  # timer duties as in the live loop (quiet candle close)
                    clock[0] = tk_ms / 1000.0
                    desk.tick()
                    drain(tk_ms + offset)
                    tk_ms += 1000.0
                    steps += 1
            clock[0] = recv / 1000.0
            desk.on_raw(r.get("venue", "binance"), json.dumps(r["msg"]), recv)
            desk.tick()
            drain(venue_ms)
        for sym, p in trade_prices(r):
            st = desk.syms.get(sym)
            eng.on_trade(sym, venue_ms, p, {"bid": st.bid, "ask": st.ask} if st else {})
        prev_recv = recv
        last_ms = venue_ms
    if eng.open:
        eng.close_all(last_ms, quotes(), "stream_end")
    eng.ended = True
    skips, added, already = finish(eng, pre, live_dir, journal, dry_run)
    info.update({"mode": "replay", "stream": stream_path, "messages": len(recs), "symbols": symbols,
                 "venue_offset_ms": offset, "alerts": len(desk.alerts), "journal_added": added,
                 "journal_already": already})
    return eng.trades, skips, info


# ---------------------------------------------------------------- watch mode

class Watch:
    """Follows alerts.jsonl and live-state.json of a running market_watch; one step per poll."""

    def __init__(self, eng, live_dir, max_alert_age_ms=5000):
        self.eng, self.live_dir, self.max_age = eng, live_dir, max_alert_age_ms
        eng.source = "watch"
        self.alerts_path = os.path.join(live_dir, "alerts.jsonl")
        self.state_path = os.path.join(live_dir, "live-state.json")
        self.offset, self.n, self.state = 0, 0, {}

    def read_state(self):
        try:
            with open(self.state_path, encoding="utf-8") as f:
                self.state = json.load(f)
        except (OSError, ValueError):
            pass  # atomic replace in progress or not written yet; keep the last good state
        return self.state

    def quotes(self):
        return {s: {"bid": v.get("bid"), "ask": v.get("ask")} for s, v in (self.state.get("symbols") or {}).items()}

    def new_alerts(self):
        try:
            with open(self.alerts_path, "rb") as f:
                f.seek(self.offset)
                data = f.read()
        except OSError:
            return []
        out = []
        end = data.rfind(b"\n")
        if end < 0:
            return out
        for line in data[:end + 1].split(b"\n"):
            if line.strip():
                self.n += 1
                try:
                    out.append((self.n, json.loads(line.decode("utf-8"))))
                except ValueError:
                    pass
        self.offset += end + 1
        return out

    def ranges(self, pos, sym_state):
        """hi and lo since entry from 1 minute candles; the entry minute counts only polled last prices."""
        entry_min = pos["entry_ms"] // 60000 * 60000
        hs, ls = [], []
        cands = list(sym_state.get("candles_1m") or [])
        if sym_state.get("current_candle"):
            cands.append(sym_state["current_candle"])
        for c in cands:
            try:
                t = parse_iso_ms(c["t"])
            except (KeyError, ValueError, TypeError):
                continue
            if t > entry_min and c.get("h") is not None and c.get("l") is not None:
                hs.append(c["h"])
                ls.append(c["l"])
        if sym_state.get("last") is not None:
            hs.append(sym_state["last"])
            ls.append(sym_state["last"])
        return (max(hs), min(ls)) if hs else (None, None)

    def step(self, now_ms):
        eng = self.eng
        st = self.read_state()
        quotes = self.quotes()
        if eng.window_end_ms and now_ms >= eng.window_end_ms:
            eng.close_all(eng.window_end_ms, quotes, "window_end")
            return False
        for n, a in self.new_alerts():
            aid = "%s/alerts.jsonl#%d" % (eng.live_id, n)
            try:
                ats = parse_iso_ms(a.get("ts"))
            except (ValueError, TypeError):
                ats = now_ms
            tk = eng.tickets.get((a.get("ticket") or {}).get("index"))
            if tk and a.get("kind") == tk.trigger_kind and now_ms - ats > self.max_age:
                eng.events[tk.index].append({"alert": aid, "ts": a.get("ts"), "kind": a.get("kind"),
                                             "event": "stale_trigger", "age_ms": int(now_ms - ats)})
                continue
            st = self.read_state()
            quotes = self.quotes()
            eng.on_alert(a, aid, quotes.get(a.get("symbol"), {}), ats)
        syms = st.get("symbols") or {}
        for idx in sorted(eng.open):
            pos = eng.open.get(idx)
            if not pos:
                continue
            ss = syms.get(pos["t"].symbol) or {}
            hi, lo = self.ranges(pos, ss)
            eng.update(pos, now_ms, hi, lo, quotes.get(pos["t"].symbol, {}), ambiguous_ok=True)
        if st.get("summary"):
            if eng.open:
                eng.close_all(now_ms, quotes, "stream_end")
            eng.ended = True
            return False
        return True


def watch(prep_dir, live_dir, profile_path=None, fee_bps=None, journal=None, window_end_iso=None,
          max_chase_r=0.2, poll_s=0.5, dry_run=False, max_minutes=None):
    probe = Watch(Engine([], None, None, None, {}), live_dir)
    t0 = time.time()
    while not (probe.read_state().get("symbols")):
        if time.time() - t0 > 120:
            raise SystemExit("no live-state.json with symbols in %s after 120 s; is market_watch running?" % live_dir)
        time.sleep(poll_s)
    symbols = sorted(probe.state["symbols"])
    eng, _, pre, info = prepare(prep_dir, live_dir, symbols, profile_path, fee_bps, window_end_iso, time.time() * 1000)
    eng.max_chase_r, eng.source = max_chase_r, "watch"
    w = Watch(eng, live_dir)
    print("paper_sim %s watch: %d tickets on %s, window end %s, fees %s" % (
        VERSION, len(eng.tickets), ",".join(symbols), info["window_end"], info["fees"]["source"]), flush=True)
    end = time.time() + max_minutes * 60 if max_minutes else None
    done_n = 0
    try:
        while w.step(time.time() * 1000):
            if len(eng.trades) > done_n and not dry_run:
                append_journal(journal, eng.trades[done_n:])
                for t in eng.trades[done_n:]:
                    print("TRADE %s %s %s %s R" % (t["symbol"], t["direction"], t["exit_reason"], t["result_r"]), flush=True)
                done_n = len(eng.trades)
            if end and time.time() >= end:
                eng.close_all(time.time() * 1000, w.quotes(), "stream_end")
                break
            time.sleep(poll_s)
    except KeyboardInterrupt:
        eng.close_all(time.time() * 1000, w.quotes(), "stream_end")
    eng.ended = True
    skips, added, already = finish(eng, pre, live_dir, journal, dry_run)
    info.update({"mode": "watch", "symbols": symbols, "alerts_read": w.n, "journal_added": added + done_n,
                 "journal_already": already})
    return eng.trades, skips, info


# ---------------------------------------------------------------- CLI

def main(argv=None):
    ap = argparse.ArgumentParser(description="Paper fills for a prep run's tickets (no orders, R21).")
    ap.add_argument("--prep-run")
    ap.add_argument("--live-run")
    ap.add_argument("--replay", help="recorded raw stream jsonl (market_watch --record format)")
    ap.add_argument("--fee-bps", type=float, default=None)
    ap.add_argument("--profile", default=os.path.join(WS, "_config", "SETUP.md"))
    ap.add_argument("--journal", default=os.path.join(WS, "journal", "trades.jsonl"))
    ap.add_argument("--window-end", help="ISO time; overrides the profile session window end")
    ap.add_argument("--max-chase-r", type=float, default=0.2)
    ap.add_argument("--near-bps", type=float, default=10.0, help="replay: the watcher's --near-bps")
    ap.add_argument("--poll-s", type=float, default=0.5)
    ap.add_argument("--max-minutes", type=float, default=None)
    ap.add_argument("--dry-run", action="store_true", help="print trades, write nothing")
    ap.add_argument("--verbose", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    if not a.prep_run or not a.live_run:
        ap.error("--prep-run and --live-run are required")
    if a.replay:
        trades, skips, info = replay(a.prep_run, a.live_run, a.replay, a.profile, a.fee_bps, a.journal,
                                     a.window_end, a.near_bps, a.max_chase_r, a.dry_run, a.verbose)
    else:
        trades, skips, info = watch(a.prep_run, a.live_run, a.profile, a.fee_bps, a.journal, a.window_end,
                                    a.max_chase_r, a.poll_s, a.dry_run, a.max_minutes)
    for t in trades:
        print(json.dumps(t))
    for s in skips:
        print(json.dumps(s))
    print("summary " + json.dumps({"trades": len(trades), "skipped": len(skips),
                                   "sum_r": r6(sum(t["result_r"] for t in trades)), "info": info}))
    return 0


# ---------------------------------------------------------------- selftest

def selftest():
    fails, count = [], [0]

    def ok(cond, label):
        count[0] += 1
        if not cond:
            fails.append(label)
        print("%s %s" % ("ok  " if cond else "FAIL", label))

    def near(a, b, tol=1e-6):
        return a is not None and b is not None and abs(a - b) <= tol

    tmp = tempfile.mkdtemp(prefix="paper-selftest-")
    if not os.path.isdir(FIXTURE_DIR):
        shutil.rmtree(tmp, ignore_errors=True)
        print("SKIP fixtures/paper not shipped; replay selftest skipped")
        with open(os.path.abspath(__file__), encoding="utf-8") as f:
            src = f.read()
        bad = [w_ for w_ in ("urllib", "http.client", "socket.", "requests", "WsClient(", "Feed(")
               if w_ in src.split("# ---------------------------------------------------------------- selftest")[0]]
        ok(not bad, "paper only: no network client used outside the selftest (%s)" % (", ".join(bad) or "none"))
        print("RESULT: %s (%d/%d checks)" % ("PASS" if not fails else "FAIL",
                                            count[0] - len(fails), count[0]))
        return 0 if not fails else 1
    try:
        prep = os.path.join(tmp, "runs", "2026-11-12-prep")
        shutil.copytree(os.path.join(FIXTURE_DIR, "runs", "2026-11-12-prep"), prep)
        profile = os.path.join(FIXTURE_DIR, "_config", "SETUP.md")
        stream = os.path.join(FIXTURE_DIR, "stream-2026-11-12.jsonl")
        text = read_text(profile)

        # 1. profile and snapshot parsing
        fz = profile_fees(text)
        ok(near(fz["maker"], 0.0002, 1e-12) and near(fz["taker"], 0.0005, 1e-12), "profile: maker 0.02%, taker 0.05%")
        ok(profile_fees("- Crypto venue, maker and taker fee: FILL IN")["taker"] is None, "profile: FILL IN fee stays unknown")
        ok(near(profile_fees("- Crypto venue fee: bybit maker 1 bps taker 5.5 bps")["taker"], 0.00055, 1e-12),
           "profile: fee in bps")
        ok(profile_attempts(text) == 2 and profile_attempts("- Versuche pro Idee: bis zu 3") == 3, "profile: attempts EN and DE")
        ok(profile_window(text) == ("20:00", "21:00") and profile_window(
            "- Session window per market: FILL IN (for example crypto 20:00 to 22:00)") is None,
           "profile: crypto window 20:00 to 21:00; a FILL IN example line is ignored")
        w = window_ms("2026-11-12", ("20:00", "21:00"), "Europe/Malta")
        if w is None:
            print("INFO zoneinfo has no Europe/Malta here; window end comes from --window-end")
        else:
            ok(iso(w[1]) == "2026-11-12T20:00:00.000Z", "window: 21:00 Malta on 2026-11-12 is 20:00 UTC")
        ok(window_ms("2026-11-12", ("22:00", "01:00"), "UTC")[1] - window_ms("2026-11-12", ("22:00", "01:00"), "UTC")[0]
           == 3 * 3600000, "window: crossing midnight ends the next day")
        st, _ = snapshot_slippage(prep)
        ok(st.get("TESTUSDT") == (0.0004, 4012.0), "snapshot: slippage 0.04% at 4012 USD for TESTUSDT")
        ok(trigger_kind_of({"setup": "Breakout below 50.2"}) == "break_close"
           and trigger_kind_of({"setup": "Breakout retest of 100"}) == "retest_hold"
           and trigger_kind_of({}) == "retest_hold", "trigger: breakout setup uses break_close, otherwise retest_hold")

        # 2. replay of the scripted stream
        live1 = os.path.join(tmp, "a", "runs", "2026-11-12-live")
        j1 = os.path.join(tmp, "a", "journal", "trades.jsonl")
        trades, skips, info = replay(prep, live1, stream, profile, None, j1, window_end_iso="2026-11-12T20:00:00Z")
        by = {t["ticket_index"]: t for t in trades}
        ok(len(trades) == 2 and set(by) == {0, 1}, "replay: two trades (ticket 0 long, ticket 1 short)")
        L, S = by.get(0, {}), by.get(1, {})
        # long, hand check: slip = 0.0004 * sqrt(10 * 100.3 / 4012) = 0.0002
        #   entry = ask 100.31 * 1.0002 = 100.330062; target limit exit 102.3
        #   fee_entry = 100.330062 * 10 * 0.0005 = 0.50165031; fee_exit = 102.3 * 10 * 0.0002 = 0.2046
        #   result = (102.3 - 100.330062) * 10 - 0.50165031 - 0.2046 = 18.99312969 -> 1.899313 R
        #   cost = 0.50165031 + 0.2046 + |100.330062 - 100.30| * 10 = 1.00687031 -> 0.100687 R
        #   (2R from the mid minus 0.100687 R cost = 1.899313 R)
        #   MAE: low 100.1 -> (100.1 - 100.330062) * 10 / 10 = -0.230062; MFE: high 102.35 -> 2.019938
        ok(L.get("direction") == "long" and L.get("exit_reason") == "target" and near(L.get("entry"), 100.330062),
           "long: retest_hold fill at the ask 100.31 plus 2 bps slippage = 100.330062")
        ok(near(L.get("exit"), 102.3) and near(L.get("result_money"), 18.99313) and near(L.get("result_r"), 1.899313),
           "long: target 102.3, result 18.99313 money = 1.899313 R (hand checked)")
        ok(near(L.get("cost_r"), 0.100687) and near(L.get("costs", {}).get("fee_entry"), 0.50165031)
           and near(L.get("costs", {}).get("fee_exit"), 0.2046), "long: taker fee in, maker fee out, cost 0.100687 R")
        ok(near(L.get("mae_r"), -0.230062) and near(L.get("mfe_r"), 2.019938), "long: MAE -0.230062 R, MFE 2.019938 R")
        ok(near(L["result_r"], 2.0 - L["cost_r"]), "long: result_r equals 2R from the mid minus cost_r")
        # short, hand check: slip = 0.0006 * sqrt(20 * 50.15 / 4012) = 0.0003
        #   entry = bid 50.14 * 0.9997 = 50.124958; stop 50.65 gapped, exit at ask 50.70 * 1.0003 = 50.71521
        #   fee_entry = 50.124958 * 20 * 0.0005 = 0.50124958; fee_exit = 50.71521 * 20 * 0.0005 = 0.5071521
        #   result = (50.124958 - 50.71521) * 20 - 1.00840168 = -12.81344168 -> -1.281344 R
        #   cost = 1.00840168 + |50.124958 - 50.15| * 20 + |50.71521 - 50.69| * 20 = 2.01344168 -> 0.201344 R
        #   (-1.08R from mid 50.15 to mid 50.69 minus 0.201344 R cost = -1.281344 R)
        #   MAE: high 50.7 -> -1.150084; MFE: low 50.05 -> 0.149916
        ok(S.get("direction") == "short" and S.get("trigger_alert", {}).get("kind") == "break_close"
           and near(S.get("entry"), 50.124958), "short: breakout setup fills on break_close at the bid 50.14 minus 3 bps")
        ok(S.get("exit_reason") == "stop" and near(S.get("exit"), 50.71521) and near(S.get("result_r"), -1.281344),
           "short: stop gapped to the ask 50.70 plus slippage, -1.281344 R (hand checked)")
        ok(near(S.get("cost_r"), 0.201344) and near(S.get("mae_r"), -1.150084) and near(S.get("mfe_r"), 0.149916),
           "short: cost 0.201344 R, MAE -1.150084 R, MFE 0.149916 R")
        need = ["date", "symbol", "market", "direction", "entry", "exit", "qty", "result_money", "result_r", "cost_r",
                "mae_r", "mfe_r", "exit_reason", "trigger_alert", "prep_run", "live_run", "mode"]
        ok(all(all(k in t for k in need) and t["mode"] == "paper" and t["date"] == "2026-11-12"
               and t["prep_run"] == "2026-11-12-prep" and t["live_run"] == "2026-11-12-live" for t in trades),
           "trade lines carry every required field, mode paper")
        sk = {s["ticket_index"]: s for s in skips}
        ok(len(skips) == 2 and sk.get(2, {}).get("reason") == "trigger_never_fired" and sk.get(3, {}).get("reason") == "ran_away"
           and all(s["skipped"] is True for s in skips), "skipped: ticket 2 trigger never fired, ticket 3 ran away")
        ok(sk.get(3, {}).get("events", [{}])[0].get("chase_r", 0) > 0.2, "skipped: ran away beyond 0.2R past the limit")
        with open(os.path.join(live1, "paper-skipped.jsonl"), encoding="utf-8") as f:
            ok(len([x for x in f if x.strip()]) == 2, "paper-skipped.jsonl written in the live run")
        with open(j1, encoding="utf-8") as f:
            j1_text = f.read()
        ok(len(j1_text.splitlines()) == 2, "journal/trades.jsonl has two lines")

        # 3. determinism and idempotence
        live2 = os.path.join(tmp, "b", "runs", "2026-11-12-live")
        j2 = os.path.join(tmp, "b", "journal", "trades.jsonl")
        replay(prep, live2, stream, profile, None, j2, window_end_iso="2026-11-12T20:00:00Z")
        with open(j2, encoding="utf-8") as f:
            j2_text = f.read()
        with open(os.path.join(live1, "paper-skipped.jsonl"), "rb") as f1, \
                open(os.path.join(live2, "paper-skipped.jsonl"), "rb") as f2:
            same_skip = f1.read() == f2.read()
        ok(j1_text == j2_text and same_skip and hashlib.sha256(j1_text.encode()).hexdigest()
           == hashlib.sha256(j2_text.encode()).hexdigest(), "replay determinism: two replays give byte identical output")
        _, _, info3 = replay(prep, live1, stream, profile, None, j1, window_end_iso="2026-11-12T20:00:00Z")
        with open(j1, encoding="utf-8") as f:
            ok(len(f.read().splitlines()) == 2 and info3["journal_already"] == 2,
               "replay re run: journal deduplicated by trade_id, still two lines")
        if w is not None:
            t_prof, _, info_p = replay(prep, live2, stream, profile, None, None, dry_run=True)
            ok([t["result_r"] for t in t_prof] == [t["result_r"] for t in trades] and info_p["window_end_source"] == "profile",
               "replay: window end from the profile gives the same trades")
        t_fee, _, _ = replay(prep, live2, stream, profile, 0, None, window_end_iso="2026-11-12T20:00:00Z", dry_run=True)
        Lf = [t for t in t_fee if t["ticket_index"] == 0][0]
        ok(near(Lf["result_r"], (102.3 - 100.330062) * 10 / 10) and near(Lf["cost_r"], 0.030062),
           "--fee-bps 0: only slippage and spread remain (cost 0.030062 R)")

        # 4. window end, stream end and attempts on the engine directly
        tk = PaperTicket(0, {"market": "crypto", "setup": "retest"}, "XUSDT", 1, 10.0, 10.0, 9.0, 13.0, 5.0, 5.0,
                         "retest_hold", 1, 0.001, "test")
        eng = Engine([tk], "p", "l", "2026-11-12", {"maker": 0.0, "taker": 0.001}, window_end_ms=1000000)
        al = {"symbol": "XUSDT", "kind": "retest_hold", "ts": "x", "ticket": {"index": 0}}
        eng.on_alert(al, "a#1", {"bid": 9.99, "ask": 10.01}, 1000)
        eng.on_trade("XUSDT", 2000, 10.5, {"bid": 10.49, "ask": 10.51})
        eng.close_all(1000000, {"XUSDT": {"bid": 10.4, "ask": 10.42}}, "window_end")
        t0 = eng.trades[0] if eng.trades else {}
        # entry 10.01 * 1.001 = 10.02001; exit 10.4 * 0.999 = 10.3896
        # result = (10.3896 - 10.02001) * 5 - 0.001 * 5 * (10.02001 + 10.3896) = 1.84795 - 0.10204805 = 1.74590195 -> 0.349180 R
        ok(t0.get("exit_reason") == "window_end" and near(t0.get("exit"), 10.3896) and near(t0.get("result_r"), 0.34918),
           "window_end: exit at the bid with slippage and taker fee, 0.349180 R (hand checked)")
        eng.on_alert(al, "a#2", {"bid": 9.99, "ask": 10.01}, 2000000)
        ok(len(eng.trades) == 1 and eng.events[0][-1]["event"] == "after_window_end", "no entry after the window end")
        eng2 = Engine([tk], "p", "l", "2026-11-12", {"maker": 0.0, "taker": 0.0})
        eng2.on_alert(al, "a#1", {"bid": 9.99, "ask": 10.01}, 1000)
        eng2.on_alert(al, "a#2", {"bid": 9.99, "ask": 10.01}, 1500)
        eng2.on_trade("XUSDT", 2000, 8.9, {"bid": 8.89, "ask": 8.91})
        eng2.on_alert(al, "a#3", {"bid": 9.99, "ask": 10.01}, 3000)
        kinds = [e["event"] for e in eng2.events[0]]
        ok(kinds == ["filled", "in_position", "attempts_used"] and len(eng2.trades) == 1
           and eng2.trades[0]["exit_reason"] == "stop" and near(eng2.trades[0]["exit"], 8.89 * 0.999),
           "one position per ticket, no re entry beyond 1 attempt; stop fills at the bid below the stop")

        # 5. watch mode on growing files
        wl = os.path.join(tmp, "w", "runs", "2026-11-12-live")
        os.makedirs(wl)
        T = parse_iso_ms("2026-11-12T19:03:01Z")

        def state(bid, ask, last, candles, cur=None, summary=None):
            mw.atomic_write_json(os.path.join(wl, "live-state.json"), {"symbols": {"TESTUSDT": {
                "bid": bid, "ask": ask, "last": last, "candles_1m": candles, "current_candle": cur}}, "summary": summary})

        def alert(rec):
            with open(os.path.join(wl, "alerts.jsonl"), "a", encoding="utf-8") as f:
                f.write(json.dumps(rec) + "\n")

        state(100.29, 100.31, 100.35, [], None)
        weng, _, wpre, _ = prepare(prep, wl, ["TESTUSDT", "SHRTUSDT"], profile, None, "2026-11-12T20:00:00Z")
        wt = Watch(weng, wl)
        ok(wt.step(T) is True and not weng.open, "watch: no alerts yet, nothing open")
        alert({"ts": "2026-11-12T19:03:01.000Z", "symbol": "TESTUSDT", "kind": "retest_hold", "venue": "binance",
               "values": {}, "latency_ms": 30.0, "ticket": {"index": 0, "direction": "long"}})
        alert({"ts": "2026-11-12T19:03:01.000Z", "symbol": "TESTUSDT", "kind": "near_limit", "venue": "binance",
               "values": {}, "latency_ms": 30.0, "ticket": {"index": 3, "direction": "long"}})
        with open(os.path.join(wl, "alerts.jsonl"), "a", encoding="utf-8") as f:
            f.write('{"ts": "2026-11-12T19:03:02.000Z", "sym')  # a half written line waits for its newline
        wt.step(T + 200)
        ok(0 in weng.open and near(weng.open[0]["entry"], 100.330062) and wt.n == 2,
           "watch: entry on the ticket's own alert at the live-state ask, a half line is not read")
        state(100.0, 100.02, 100.1, [], {"t": "2026-11-12T19:03:00.000Z", "h": 100.4, "l": 99.0, "c": 100.1})
        wt.step(T + 20000)
        ok(0 in weng.open, "watch: entry minute candle low before the entry does not stop the trade")
        state(102.29, 102.31, 102.3, [{"t": "2026-11-12T19:03:00.000Z", "h": 100.4, "l": 99.0, "c": 100.1}],
              {"t": "2026-11-12T19:04:00.000Z", "h": 102.4, "l": 100.05, "c": 102.3})
        wt.step(T + 99000)
        ok(len(weng.trades) == 1 and weng.trades[0]["exit_reason"] == "target" and weng.trades[0]["source"] == "watch"
           and near(weng.trades[0]["result_r"], 1.899313) and weng.trades[0]["trigger_alert"]["id"] == "2026-11-12-live/alerts.jsonl#1",
           "watch: target from the next minute candle high, same R as the replay")
        with open(os.path.join(wl, "alerts.jsonl"), "a", encoding="utf-8") as f:
            f.write('bol": "TESTUSDT", "kind": "level_cross", "values": {}, "ticket": {"index": 3}}\n')  # rest of the half line
        alert({"ts": "2026-11-12T19:00:00.000Z", "symbol": "SHRTUSDT", "kind": "break_close", "venue": "binance",
               "values": {}, "latency_ms": 30.0, "ticket": {"index": 1, "direction": "short"}})
        state(102.29, 102.31, 102.3, [], None, summary={"reason": "duration end"})
        ok(wt.step(T + 100000) is False and weng.events[1][-1]["event"] == "stale_trigger" and wt.n == 4,
           "watch: the completed half line is read, an old trigger line is not filled (stale), watcher summary ends the watch")
        wskips = weng.skipped(wpre)
        ok({s["ticket_index"]: s["reason"] for s in wskips} == {1: "stale_trigger", 2: "trigger_never_fired", 3: "trigger_never_fired"},
           "watch: skip reasons per ticket")

        # 6. paper only: no order path anywhere in this tool
        with open(os.path.abspath(__file__), encoding="utf-8") as f:
            src = f.read()
        bad = [w_ for w_ in ("urllib", "http.client", "socket.", "requests", "WsClient(", "Feed(") if w_ in src.split("# ---------------------------------------------------------------- selftest")[0]]
        ok(not bad, "paper only: no network client used outside the selftest (%s)" % (", ".join(bad) or "none"))
        ok(all(t["places_orders"] is False for t in trades), "trade lines say places_orders false")
        print("example trade " + json.dumps(L))
        print("example skip  " + json.dumps(sk.get(3)))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("RESULT: %s (%d/%d checks)" % ("PASS" if not fails else "FAIL", count[0] - len(fails), count[0]))
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
