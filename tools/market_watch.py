#!/usr/bin/env python3
"""Market watch: streamed public market data for the live mode, crypto first.

Watches only. It places no orders, opens no private channel and sends no
credentials (owner ruling R21 allows paper and testnet orders elsewhere; this
tool needs none). Stdlib only, Python 3.9+, with a minimal RFC 6455 websocket
client (TLS, client masking, ping and pong, close, reconnect with backoff).

Venues, public streams only, host allowlist:
  binance  spot  wss://stream.binance.com:9443  bookTicker, aggTrade, kline_1m, depth10
           perps wss://fstream.binance.com       same plus markPrice@1s (funding);
           in spot mode a second connection reads markPrice@1s for funding
  bybit    v5 public linear wss://stream.bybit.com/v5/public/linear
           tickers, publicTrade, orderbook.50, kline.1
The --venue given goes first, the other is the fallback.

Writes runs/<live-run>/live-state.json (atomic replace, at most once per
second) and appends alerts to runs/<live-run>/alerts.jsonl, one JSON line per
event: level_cross, break_close, retest_hold, near_limit, stop_hit,
spread_wide, funding_soon, stale. Each alert fires once until its condition
resets.

Usage:
  python3 tools/market_watch.py --prep-run runs/<id> --live-run runs/<id> \
      --symbols BTCUSDT,ETHUSDT --venue binance [--perp] [--duration-min N] \
      [--anchor ISO] [--near-bps 10] [--spread-bps 15] [--record N]
  python3 tools/market_watch.py --selftest
"""
import argparse
import base64
import hashlib
import json
import os
import random
import re
import socket
import ssl
import struct
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime, timezone

VERSION = "1.0"
HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE_DIR = os.path.join(HERE, "fixtures", "watch")

WS_HOSTS = {"stream.binance.com", "fstream.binance.com", "stream.bybit.com"}
REST_HOSTS = {"api.binance.com", "fapi.binance.com", "api.bybit.com"}
REFUSED_PARTS = ("private", "order", "account", "wallet", "position", "listenkey",
                 "userdata", "execution", "auth", "trade/")
PRIVATE_TOPICS = {"order", "execution", "position", "wallet", "greeks", "dcp"}

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
OP_CONT, OP_TEXT, OP_BIN, OP_CLOSE, OP_PING, OP_PONG = 0, 1, 2, 8, 9, 10
MAX_FRAME = 16 * 1024 * 1024

ALERT_KINDS = ("level_cross", "break_close", "retest_hold", "near_limit", "stop_hit",
               "spread_wide", "funding_soon", "stale")
NUM = re.compile(r"-?\d+(?:[.,]\d+)?")


class Refused(Exception):
    pass


class WsError(Exception):
    pass


class WsClosed(WsError):
    pass


# ---------------------------------------------------------------- safety gate

def check_url(url, ws=True):
    """Allowlisted host, TLS scheme, no refused path part; raises Refused."""
    u = urllib.parse.urlsplit(url)
    want = "wss" if ws else "https"
    if u.scheme != want:
        raise Refused("scheme %s refused (need %s): %s" % (u.scheme, want, url))
    hosts = WS_HOSTS if ws else REST_HOSTS
    if (u.hostname or "") not in hosts:
        raise Refused("host %s not on the allowlist" % u.hostname)
    path, query = u.path.lower(), u.query.lower()
    for bad in REFUSED_PARTS:
        # stream lists in the query are joined by '/', so 'aggTrade/' is not a trade path there
        if bad in path or (bad != "trade/" and bad in query):
            raise Refused("path part '%s' refused: %s" % (bad, url))
    return u


def check_outgoing(msg):
    """Only public subscribe and ping messages may leave; auth and private topics are refused."""
    op = str(msg.get("op", "")).lower()
    if op not in ("subscribe", "ping"):
        raise Refused("outgoing op '%s' refused" % op)
    for arg in msg.get("args") or []:
        if str(arg).split(".")[0].lower() in PRIVATE_TOPICS:
            raise Refused("private topic '%s' refused" % arg)
    return msg


# ---------------------------------------------------------------- websocket

def accept_key(key):
    return base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()


def apply_mask(data, key):
    n = len(data)
    if n == 0:
        return b""
    k = (key * (n // 4 + 1))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(k, "big")).to_bytes(n, "big")


def encode_frame(opcode, payload=b"", mask=True, mask_key=None, fin=True):
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    b0 = (0x80 if fin else 0) | opcode
    mbit = 0x80 if mask else 0
    n = len(payload)
    if n < 126:
        head = struct.pack("!BB", b0, mbit | n)
    elif n < 65536:
        head = struct.pack("!BBH", b0, mbit | 126, n)
    else:
        head = struct.pack("!BBQ", b0, mbit | 127, n)
    if not mask:
        return head + payload
    key = mask_key if mask_key is not None else os.urandom(4)
    return head + key + apply_mask(payload, key)


def decode_frame(buf):
    """One frame from the start of buf: (fin, opcode, payload, consumed), or None when incomplete."""
    if len(buf) < 2:
        return None
    b0, b1 = buf[0], buf[1]
    if b0 & 0x70:
        raise WsError("reserved bits set")
    fin, opcode = bool(b0 & 0x80), b0 & 0x0F
    masked, n, pos = bool(b1 & 0x80), b1 & 0x7F, 2
    if n == 126:
        if len(buf) < 4:
            return None
        n, pos = struct.unpack_from("!H", buf, 2)[0], 4
    elif n == 127:
        if len(buf) < 10:
            return None
        n, pos = struct.unpack_from("!Q", buf, 2)[0], 10
    if n > MAX_FRAME:
        raise WsError("frame too large: %d" % n)
    if opcode >= 8 and (n > 125 or not fin):
        raise WsError("bad control frame")
    key = None
    if masked:
        if len(buf) < pos + 4:
            return None
        key, pos = bytes(buf[pos:pos + 4]), pos + 4
    if len(buf) < pos + n:
        return None
    payload = bytes(buf[pos:pos + n])
    if masked:
        payload = apply_mask(payload, key)
    return fin, opcode, payload, pos + n


class WsClient:
    """Minimal RFC 6455 client. All sends happen on the reading thread."""

    def __init__(self, url, timeout=10.0):
        u = check_url(url, ws=True)
        self.url, self.host, self.port = url, u.hostname, u.port or 443
        self.path = (u.path or "/") + ("?" + u.query if u.query else "")
        self.timeout = timeout
        self.sock = None
        self.buf = bytearray()
        self.frag_op, self.frag = None, []
        self.pings_in = 0
        self.last_pong = None

    def connect(self):
        raw = socket.create_connection((self.host, self.port), timeout=self.timeout)
        try:
            s = ssl.create_default_context().wrap_socket(raw, server_hostname=self.host)
            key = base64.b64encode(os.urandom(16)).decode()
            host = self.host if self.port == 443 else "%s:%d" % (self.host, self.port)
            req = ("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                   "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n"
                   "User-Agent: trading-desk-watch/%s (read-only public data)\r\n\r\n"
                   % (self.path, host, key, VERSION))
            s.sendall(req.encode())
            head = b""
            while b"\r\n\r\n" not in head:
                chunk = s.recv(4096)
                if not chunk:
                    raise WsError("closed during handshake")
                head += chunk
                if len(head) > 65536:
                    raise WsError("handshake header too long")
        except Exception:
            raw.close()
            raise
        head, rest = head.split(b"\r\n\r\n", 1)
        lines = head.decode("latin-1").split("\r\n")
        if len(lines[0].split()) < 2 or lines[0].split()[1] != "101":
            s.close()
            raise WsError("handshake refused: %s" % lines[0])
        hdr = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                hdr[k.strip().lower()] = v.strip()
        if hdr.get("sec-websocket-accept") != accept_key(key):
            s.close()
            raise WsError("bad Sec-WebSocket-Accept")
        s.settimeout(1.0)
        self.sock, self.buf = s, bytearray(rest)
        return self

    def send(self, opcode, payload=b""):
        self.sock.sendall(encode_frame(opcode, payload, mask=True))

    def send_text(self, text):
        self.send(OP_TEXT, text)

    def recv(self):
        """Next whole message (opcode, bytes); None on a read timeout. Answers pings, raises WsClosed on close."""
        while True:
            fr = decode_frame(self.buf)
            if fr is None:
                try:
                    chunk = self.sock.recv(65536)
                except (socket.timeout, ssl.SSLWantReadError):
                    return None
                if not chunk:
                    raise WsClosed("eof")
                self.buf += chunk
                continue
            fin, op, payload, used = fr
            del self.buf[:used]
            if op == OP_PING:
                self.pings_in += 1
                self.send(OP_PONG, payload)
                continue
            if op == OP_PONG:
                self.last_pong = time.time()
                continue
            if op == OP_CLOSE:
                code = struct.unpack("!H", payload[:2])[0] if len(payload) >= 2 else 1005
                try:
                    self.send(OP_CLOSE, payload[:2])
                except Exception:
                    pass
                raise WsClosed("server close %d %s" % (code, payload[2:].decode("utf-8", "replace")))
            if op == OP_CONT:
                if self.frag_op is None:
                    raise WsError("continuation without a start frame")
                self.frag.append(payload)
                if fin:
                    data, o = b"".join(self.frag), self.frag_op
                    self.frag_op, self.frag = None, []
                    return o, data
                continue
            if not fin:
                self.frag_op, self.frag = op, [payload]
                continue
            return op, payload

    def close(self, code=1000):
        if not self.sock:
            return
        try:
            self.send(OP_CLOSE, struct.pack("!H", code))
            end = time.time() + 1.0
            while time.time() < end:
                try:
                    if self.recv() is None:
                        continue
                except WsClosed:
                    break
        except Exception:
            pass
        self.abort()

    def abort(self):
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
        self.sock = None


# ---------------------------------------------------------------- helpers

def num(v):
    m = NUM.search(str(v).replace("'", "")) if v is not None else None
    return float(m.group(0).replace(",", ".")) if m else None


def iso(ms):
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000.0, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso_ms(text):
    t = str(text).strip().replace("Z", "+00:00")
    d = datetime.fromisoformat(t)
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def lat_stats(seq):
    vals = sorted(x for x in seq if x is not None)
    if not vals:
        return {"last": None, "median": None, "p95": None, "n": 0}
    n = len(vals)
    med = vals[n // 2] if n % 2 else (vals[n // 2 - 1] + vals[n // 2]) / 2.0
    return {"last": round(seq[-1], 1) if seq[-1] is not None else None, "median": round(med, 1),
            "p95": round(vals[min(n - 1, int(round(0.95 * (n - 1))))], 1), "n": n}


def rnd(x, d=8):
    return None if x is None else round(x, d)


def atomic_write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=1)
        f.flush()
        os.fsync(f.fileno())
    for i in range(5):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            time.sleep(0.05 * (i + 1))
    os.replace(tmp, path)


def http_json(url, timeout=5.0):
    check_url(url, ws=False)
    req = urllib.request.Request(url, headers={"User-Agent": "trading-desk-watch/%s" % VERSION})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def match_symbol(s, symbols):
    n = re.sub(r"[^A-Z0-9]", "", str(s or "").upper())
    for w in symbols:
        if n in (w, w.replace("USDT", "")) or n + "USDT" == w or n + "T" == w or n.replace("PERP", "") == w:
            return w
    return None


def load_tickets(prep_dir, symbols):
    """Tickets from <prep>/04-gate.json candidates that match a watched symbol; (tickets, skipped)."""
    tickets, skipped = [], []
    if not prep_dir:
        return tickets, skipped
    path = os.path.join(prep_dir, "04-gate.json")
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    for i, c in enumerate(doc.get("candidates") or []):
        sym = match_symbol(c.get("symbol"), symbols)
        d = str(c.get("direction", "")).lower()
        direction = 1 if d.startswith("l") else -1 if d.startswith("s") else 0
        if not sym or c.get("market") not in (None, "crypto") or not direction:
            skipped.append({"index": i, "symbol": c.get("symbol"), "market": c.get("market"),
                            "reason": "not a watched crypto symbol or no direction"})
            continue
        tickets.append(Ticket(i, sym, direction, num(c.get("key_level")), num(c.get("limit")),
                              num(c.get("stop")), num(c.get("target")), c))
    return tickets, skipped


class Ticket:
    def __init__(self, index, symbol, direction, level, limit, stop, target, raw=None):
        self.index, self.symbol, self.dir = index, symbol, direction
        self.level, self.limit, self.stop, self.target = level, limit, stop, target
        self.raw = raw or {}
        self.side = None          # +1 above level, -1 below (with hysteresis)
        self.near_on = False
        self.stop_on = False
        self.brk = "armed"        # armed, broken, held
        self.touched = False
        self.break_t = None

    def view(self):
        return {"index": self.index, "symbol": self.symbol, "direction": "long" if self.dir > 0 else "short",
                "key_level": self.level, "limit": self.limit, "stop": self.stop, "target": self.target,
                "key_level_text": self.raw.get("key_level"),
                "state": {"side": {1: "above", -1: "below"}.get(self.side), "near_limit": self.near_on,
                          "stop_hit": self.stop_on, "break": self.brk, "retest_touched": self.touched}}


class SymState:
    def __init__(self, sym):
        self.sym = sym
        self.last = self.last_ts = None
        self.bid = self.ask = self.bid_qty = self.ask_qty = None
        self.book_b, self.book_a = {}, {}      # bybit full book (50 levels)
        self.top_b, self.top_a = [], []        # top 10 [(price, qty)]
        self.candles = deque(maxlen=60)
        self.cur = None
        self.closed_pv = self.closed_v = 0.0   # VWAP totals of closed candles at or after the anchor
        self.vwap_first_t = None
        self.mark = self.index_px = self.funding = self.next_funding_ms = None
        self.last_msg = None
        self.lat = deque(maxlen=5000)
        self.msgs = 0
        self.late_trades = 0
        self.spread_on = False
        self.stale_on = False
        self.funding_fired = None
        self.backfill = None
        self.epoch = None


def new_candle(t, partial):
    return {"t": t, "o": None, "h": None, "l": None, "c": None, "v": 0.0, "pv": 0.0,
            "buy_v": 0.0, "sell_v": 0.0, "n": 0, "partial": partial, "delta_source": "aggTrade"}


def candle_view(c):
    return {"t": iso(c["t"]), "o": c["o"], "h": c["h"], "l": c["l"], "c": c["c"], "v": rnd(c["v"]),
            "buy_v": rnd(c["buy_v"]), "sell_v": rnd(c["sell_v"]),
            "delta": rnd(c["buy_v"] - c["sell_v"]) if c.get("delta_source") else None,
            "vwap": rnd(c["pv"] / c["v"]) if c["v"] else None, "n": c["n"], "partial": c["partial"],
            "delta_source": c.get("delta_source")}


# ---------------------------------------------------------------- desk state and alerts

class Desk:
    def __init__(self, symbols, tickets, live_dir, anchor_ms, near_bps=10.0, spread_bps=15.0,
                 stale_s=5.0, hyst_bps=2.0, clock=time.time, write_files=True):
        self.lock = threading.RLock()
        self.clock = clock
        self.syms = {s: SymState(s) for s in symbols}
        self.tickets = tickets
        self.live_dir = live_dir
        self.alerts_path = os.path.join(live_dir, "alerts.jsonl")
        self.state_path = os.path.join(live_dir, "live-state.json")
        self.anchor_ms = anchor_ms
        self.anchor_floor = anchor_ms // 60000 * 60000
        self.near_bps, self.spread_bps, self.stale_s, self.hyst_bps = near_bps, spread_bps, stale_s, hyst_bps
        self.write_files = write_files
        self.start_local = clock()
        self.start_ms = int(self.start_local * 1000)
        self.offset_ms = 0.0
        self.clock_info = {"offset_ms": 0.0, "rtt_ms": None, "source": None}
        self.alerts = []
        self.fired = {k: 0 for k in ALERT_KINDS}
        self.msgs = 0
        self.lat = deque(maxlen=20000)
        self.rate_win = deque()  # (local_s, msgs) samples
        self.venue = None
        self.events = []
        self.record_left, self.record_fh = 0, None
        self.anchor_from_start = False
        self.epoch = 0
        self.lat_ready = True     # main() holds latency samples until the clock sync has run

    # -- utilities
    def venue_now_ms(self):
        return self.clock() * 1000.0 + self.offset_ms

    def now_iso(self):
        """Time stamps use the venue clock (local clock plus the measured offset)."""
        return iso(self.venue_now_ms())

    def note(self, text):
        with self.lock:
            self.events.append({"ts": self.now_iso(), "event": text})
            del self.events[:-50]

    def fire(self, st, kind, values, lat=None, ticket=None):
        rec = {"ts": self.now_iso(), "symbol": st.sym, "kind": kind, "venue": self.venue,
               "values": values, "latency_ms": None if lat is None else round(lat, 1)}
        if ticket is not None:
            rec["ticket"] = {"index": ticket.index, "direction": "long" if ticket.dir > 0 else "short",
                             "key_level": ticket.level, "limit": ticket.limit, "stop": ticket.stop}
        self.alerts.append(rec)
        self.fired[kind] += 1
        if self.write_files:
            with open(self.alerts_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec) + "\n")
        print("ALERT %s %s %s %s" % (rec["ts"][11:19], st.sym, kind, json.dumps(values)), flush=True)

    def latency(self, st, event_ms, recv_ms):
        if not event_ms or not self.lat_ready:
            return None
        lat = recv_ms + self.offset_ms - float(event_ms)
        st.lat.append(lat)
        self.lat.append(lat)
        return lat

    # -- dispatch
    def on_raw(self, venue, text, recv_ms):
        try:
            obj = json.loads(text)
        except ValueError:
            return
        if self.record_fh and self.record_left > 0:
            self.record_fh.write(json.dumps({"venue": venue, "recv_ms": recv_ms, "msg": obj}) + "\n")
            self.record_left -= 1
            if self.record_left == 0:
                self.record_fh.close()
                self.record_fh = None
        with self.lock:
            if venue == "bybit":
                self.on_bybit(obj, recv_ms)
            else:
                self.on_binance(obj, recv_ms)

    def touch(self, st, recv_ms):
        st.last_msg = recv_ms / 1000.0
        st.msgs += 1
        self.msgs += 1
        st.stale_on = False

    def on_binance(self, obj, recv_ms):
        data = obj.get("data", obj)
        stream = obj.get("stream", "")
        if not isinstance(data, dict):
            return
        sym = str(data.get("s") or stream.split("@")[0]).upper()
        st = self.syms.get(sym)
        if st is None:
            return
        self.touch(st, recv_ms)
        kind = stream.split("@", 1)[1] if "@" in stream else str(data.get("e", ""))
        lat = self.latency(st, data.get("E"), recv_ms)
        if kind == "aggTrade":
            self.on_trade(st, float(data["p"]), float(data["q"]), not data.get("m"), int(data["T"]), lat)
        elif kind == "bookTicker":
            self.on_top(st, float(data["b"]), float(data["B"]), float(data["a"]), float(data["A"]), lat)
        elif kind.startswith("depth"):
            bids = data.get("bids") or data.get("b") or []
            asks = data.get("asks") or data.get("a") or []
            st.top_b = [(float(p), float(q)) for p, q in bids[:10]]
            st.top_a = [(float(p), float(q)) for p, q in asks[:10]]
            if data.get("e") == "depthUpdate" and st.top_b and st.top_a:  # perps: no bookTicker stream
                self.on_top(st, st.top_b[0][0], st.top_b[0][1], st.top_a[0][0], st.top_a[0][1], lat)
        elif kind.startswith("kline"):
            k = data.get("k") or {}
            if k.get("x"):
                self.on_kline_close(st, int(k["t"]), float(k["o"]), float(k["h"]), float(k["l"]),
                                    float(k["c"]), float(k["v"]), float(k["q"]), float(k["V"]), lat)
        elif kind.startswith("markPrice"):
            st.mark = float(data["p"])
            st.index_px = float(data["i"]) if data.get("i") else None
            st.funding = float(data["r"]) if data.get("r") not in (None, "") else None
            st.next_funding_ms = int(data["T"]) if data.get("T") else None

    def on_bybit(self, obj, recv_ms):
        topic = obj.get("topic")
        if not topic:
            return
        parts = topic.split(".")
        st = self.syms.get(parts[-1].upper())
        if st is None:
            return
        self.touch(st, recv_ms)
        lat = self.latency(st, obj.get("ts"), recv_ms)
        data = obj.get("data")
        if parts[0] == "publicTrade":
            for t in data or []:
                self.on_trade(st, float(t["p"]), float(t["v"]), t.get("S") == "Buy", int(t["T"]), lat)
        elif parts[0] == "orderbook":
            if obj.get("type") == "snapshot" or data.get("u") == 1:
                st.book_b, st.book_a = {}, {}
            for side, book in (("b", st.book_b), ("a", st.book_a)):
                for p, q in data.get(side) or []:
                    if float(q) == 0:
                        book.pop(float(p), None)
                    else:
                        book[float(p)] = float(q)
            st.top_b = sorted(st.book_b.items(), reverse=True)[:10]
            st.top_a = sorted(st.book_a.items())[:10]
            if st.top_b and st.top_a:
                self.on_top(st, st.top_b[0][0], st.top_b[0][1], st.top_a[0][0], st.top_a[0][1], lat)
        elif parts[0] == "tickers":
            d = data or {}
            if d.get("markPrice"):
                st.mark = float(d["markPrice"])
            if d.get("indexPrice"):
                st.index_px = float(d["indexPrice"])
            if d.get("fundingRate") not in (None, ""):
                st.funding = float(d["fundingRate"])
            if d.get("nextFundingTime"):
                st.next_funding_ms = int(d["nextFundingTime"])
            if st.last is None and d.get("lastPrice"):
                st.last = float(d["lastPrice"])
        elif parts[0] == "kline":
            for k in data or []:
                if k.get("confirm"):
                    self.on_kline_close(st, int(k["start"]), float(k["open"]), float(k["high"]),
                                        float(k["low"]), float(k["close"]), float(k["volume"]),
                                        float(k["turnover"]), None, lat)

    # -- book
    def on_top(self, st, bid, bid_q, ask, ask_q, lat):
        st.bid, st.bid_qty, st.ask, st.ask_qty = bid, bid_q, ask, ask_q
        sp = self.spread(st)
        if sp is None:
            return
        if not st.spread_on and sp > self.spread_bps:
            st.spread_on = True
            self.fire(st, "spread_wide", {"spread_bps": round(sp, 2), "bid": bid, "ask": ask,
                                          "threshold_bps": self.spread_bps}, lat)
        elif st.spread_on and sp < 0.8 * self.spread_bps:
            st.spread_on = False

    @staticmethod
    def spread(st):
        if st.bid and st.ask and st.ask >= st.bid:
            mid = (st.bid + st.ask) / 2.0
            return (st.ask - st.bid) / mid * 1e4
        return None

    @staticmethod
    def imbalance(st):
        qb = sum(q for _, q in st.top_b)
        qa = sum(q for _, q in st.top_a)
        return qb / (qb + qa) if qb + qa > 0 else None

    # -- trades and candles
    def on_trade(self, st, price, qty, is_buy, ts_ms, lat):
        m = ts_ms // 60000 * 60000
        if st.cur is not None and m > st.cur["t"]:
            self.close_candle(st, lat)
        if st.cur is not None and m < st.cur["t"]:
            st.late_trades += 1
            return
        if st.cur is None:
            if st.candles and m <= st.candles[-1]["t"]:
                st.late_trades += 1
                return
            # partial: first live candle of the symbol, or the first after a (re)connect
            st.cur = new_candle(m, partial=st.epoch != self.epoch)
            st.epoch = self.epoch
        c = st.cur
        if c["o"] is None:
            c["o"] = c["h"] = c["l"] = price
        c["h"], c["l"], c["c"] = max(c["h"], price), min(c["l"], price), price
        c["v"] += qty
        c["pv"] += price * qty
        c["n"] += 1
        if is_buy:
            c["buy_v"] += qty
        else:
            c["sell_v"] += qty
        st.last, st.last_ts = price, ts_ms
        self.price_alerts(st, price, lat)

    def vwap_add(self, st, c, sign=1):
        if c["t"] >= self.anchor_floor and c["v"]:
            st.closed_pv += sign * c["pv"]
            st.closed_v += sign * c["v"]
            if st.vwap_first_t is None or c["t"] < st.vwap_first_t:
                st.vwap_first_t = c["t"]

    def vwap(self, st):
        pv, v = st.closed_pv, st.closed_v
        if st.cur is not None and st.cur["t"] >= self.anchor_floor:
            pv += st.cur["pv"]
            v += st.cur["v"]
            if st.vwap_first_t is None:
                st.vwap_first_t = st.cur["t"]
        return pv / v if v else None

    def close_candle(self, st, lat=None):
        c = st.cur
        st.cur = None
        if c is None or c["o"] is None:
            return
        prev = st.candles[-1] if st.candles else None
        st.candles.append(c)
        self.vwap_add(st, c)
        self.candle_alerts(st, c, prev, lat)

    def on_kline_close(self, st, t, o, h, l, cl, v, q, taker_buy, lat):
        """Official closed 1m candle: patch OHLCV, fill delta for partial candles from taker buy volume."""
        def patch(c, counted):
            if counted:
                self.vwap_add(st, c, -1)
            c.update({"o": o, "h": h, "l": l, "c": cl})
            if (c["partial"] or c["n"] == 0) and taker_buy is not None:
                c["buy_v"], c["sell_v"], c["delta_source"] = taker_buy, v - taker_buy, "kline"
            elif c["partial"] or c["n"] == 0:
                # no taker volume on this venue: keep the trade delta of the part we saw, flagged
                c["delta_source"] = "aggTrade_partial" if c["n"] else None
            c["v"], c["pv"] = v, q
            if counted:
                self.vwap_add(st, c, 1)
        if st.cur is not None and st.cur["t"] == t:
            patch(st.cur, False)
            self.close_candle(st, lat)
            return
        for c in reversed(st.candles):
            if c["t"] == t:
                patch(c, True)
                return
        if (not st.candles or t > st.candles[-1]["t"]) and (st.cur is None or t < st.cur["t"]):
            c = new_candle(t, partial=False)
            c["n"] = 0
            patch(c, False)
            self.vwap_add(st, c)
            prev = st.candles[-1] if st.candles else None
            st.candles.append(c)
            self.candle_alerts(st, c, prev, lat)

    # -- alert rules
    def price_alerts(self, st, p, lat):
        for t in self.tickets:
            if t.symbol != st.sym:
                continue
            if t.level:
                h = t.level * self.hyst_bps / 1e4
                side = 1 if p > t.level + h else -1 if p < t.level - h else None
                if side and t.side and side != t.side:
                    self.fire(st, "level_cross", {"level": t.level, "price": p,
                                                  "from": "below" if side > 0 else "above",
                                                  "to": "above" if side > 0 else "below"}, lat, t)
                if side:
                    t.side = side
                if t.brk == "broken" and (p - t.level * (1 + t.dir * self.near_bps / 1e4)) * t.dir <= 0:
                    t.touched = True
            if t.limit:
                d = abs(p - t.limit) / t.limit * 1e4
                if not t.near_on and d <= self.near_bps:
                    t.near_on = True
                    self.fire(st, "near_limit", {"limit": t.limit, "price": p, "distance_bps": round(d, 2),
                                                 "near_bps": self.near_bps}, lat, t)
                elif t.near_on and d > 2 * self.near_bps:
                    t.near_on = False
            if t.stop:
                hit = (p - t.stop) * t.dir <= 0
                if hit and not t.stop_on:
                    t.stop_on = True
                    self.fire(st, "stop_hit", {"stop": t.stop, "price": p}, lat, t)
                elif t.stop_on and (p - t.stop) * t.dir / t.stop * 1e4 > self.near_bps:
                    t.stop_on = False

    def candle_alerts(self, st, c, prev, lat):
        for t in self.tickets:
            if t.symbol != st.sym or not t.level:
                continue
            beyond = (c["c"] - t.level) * t.dir > 0
            vals = {"level": t.level, "candle_t": iso(c["t"]), "open": c["o"], "high": c["h"], "low": c["l"],
                    "close": c["c"], "volume": rnd(c["v"]), "delta": rnd(c["buy_v"] - c["sell_v"])}
            if t.brk == "armed":
                adjacent = prev is not None and prev["t"] == c["t"] - 60000
                was_inside = (prev["c"] if adjacent else c["o"]) - t.level
                was_inside = was_inside * t.dir <= 0
                if beyond and was_inside:
                    t.brk, t.touched, t.break_t = "broken", False, c["t"]
                    self.fire(st, "break_close", vals, lat, t)
            elif t.brk == "broken" and c["t"] > (t.break_t or 0):
                tol = t.level * (1 + t.dir * self.near_bps / 1e4)
                wick = c["l"] if t.dir > 0 else c["h"]
                if (wick - tol) * t.dir <= 0:
                    t.touched = True
                if not beyond:
                    t.brk, t.touched = "armed", False
                elif t.touched:
                    t.brk = "held"
                    self.fire(st, "retest_hold", vals, lat, t)
            elif t.brk == "held" and not beyond:
                t.brk, t.touched = "armed", False

    def tick(self):
        """Timer duties: close quiet candles, funding_soon, stale."""
        with self.lock:
            now_v = self.venue_now_ms()
            now_l = self.clock()
            for st in self.syms.values():
                if st.cur is not None and now_v >= st.cur["t"] + 61500:
                    self.close_candle(st)
                if st.next_funding_ms:
                    left = st.next_funding_ms - now_v
                    if 0 < left <= 600000 and st.funding_fired != st.next_funding_ms:
                        st.funding_fired = st.next_funding_ms
                        self.fire(st, "funding_soon", {"next_funding_utc": iso(st.next_funding_ms),
                                                       "minutes_left": round(left / 60000.0, 2),
                                                       "funding_rate": st.funding})
                age = now_l - (st.last_msg if st.last_msg else self.start_local)
                if age > self.stale_s and not st.stale_on:
                    st.stale_on = True
                    self.fire(st, "stale", {"last_msg_age_s": round(age, 2), "stale_s": self.stale_s,
                                            "ever_received": st.last_msg is not None})
            self.rate_win.append((now_l, self.msgs))
            while self.rate_win and now_l - self.rate_win[0][0] > 10.5:
                self.rate_win.popleft()

    def rate(self):
        if len(self.rate_win) < 2:
            return None
        (t0, m0), (t1, m1) = self.rate_win[0], self.rate_win[-1]
        return (m1 - m0) / (t1 - t0) if t1 > t0 else None

    # -- output
    def snapshot(self, feed=None, summary=None):
        with self.lock:
            now_l = self.clock()
            syms = {}
            for s, st in self.syms.items():
                vw = self.vwap(st)
                syms[s] = {
                    "last": st.last, "last_trade_utc": iso(st.last_ts), "bid": st.bid, "ask": st.ask,
                    "bid_qty": st.bid_qty, "ask_qty": st.ask_qty, "spread_bps": rnd(self.spread(st), 3),
                    "imbalance_top10": rnd(self.imbalance(st), 4),
                    "book_qty_top10": {"bid": rnd(sum(q for _, q in st.top_b)), "ask": rnd(sum(q for _, q in st.top_a))},
                    "vwap": {"value": rnd(vw), "anchor": iso(self.anchor_ms), "from_candle": iso(st.vwap_first_t),
                             "partial": bool(st.vwap_first_t is None or st.vwap_first_t > self.anchor_floor),
                             "volume": rnd(st.closed_v + (st.cur["v"] if st.cur else 0.0))},
                    "mark_price": st.mark, "index_price": st.index_px, "funding_rate": st.funding,
                    "next_funding_utc": iso(st.next_funding_ms),
                    "candles_1m": [candle_view(c) for c in st.candles],
                    "current_candle": candle_view(st.cur) if st.cur and st.cur["o"] is not None else None,
                    "latency_ms": lat_stats(list(st.lat)),
                    "last_msg_age_s": round(now_l - st.last_msg, 2) if st.last_msg else None,
                    "stale": st.stale_on, "msgs": st.msgs, "late_trades": st.late_trades,
                    "backfill": st.backfill,
                }
            out = {
                "tool": "market_watch", "version": VERSION, "places_orders": False,
                "live_run": self.live_dir, "venue": self.venue,
                "started_at": iso(self.start_ms + self.offset_ms), "updated_at": self.now_iso(),
                "anchor": iso(self.anchor_ms), "clock": self.clock_info,
                "health": feed.health() if feed else None,
                "msgs": self.msgs, "msgs_per_s_10s": rnd(self.rate(), 2),
                "latency_ms": lat_stats(list(self.lat)),
                "symbols": syms,
                "tickets": [t.view() for t in self.tickets],
                "alerts_fired": dict(self.fired), "alerts_total": len(self.alerts),
                "events": list(self.events),
                "summary": summary,
            }
            return out

    def write_state(self, feed=None, summary=None):
        snap = self.snapshot(feed, summary)
        if self.write_files:
            atomic_write_json(self.state_path, snap)
        return snap


# ---------------------------------------------------------------- venues and connections

def venue_plan(venue, symbols, perp):
    """Connection specs for one venue: list of dicts (name, url, subscribe, app_ping, primary)."""
    low = [s.lower() for s in symbols]
    if venue == "binance":
        # USD-M futures serve book streams on /public and trade, kline, mark price on /market
        # (the legacy /stream route still sends bookTicker but no longer markPrice, probe 2026-11-12)
        if perp:
            # perp bookTicker runs above 1000 msg/s per symbol and backlogged the reader in the probe
            # (latency grew to seconds); depth10@100ms gives bid, ask and top 10 at 10 msg/s
            book = ["%s@depth10@100ms" % s for s in low]
            market = ["%s@%s" % (s, k) for s in low for k in ("aggTrade", "kline_1m", "markPrice@1s")]
            return {"instrument": "usdm_perp", "conns": [
                {"name": "binance-perp-market", "url": "wss://fstream.binance.com/market/stream?streams=" + "/".join(market),
                 "subscribe": [], "app_ping": None, "primary": True},
                {"name": "binance-perp-book", "url": "wss://fstream.binance.com/public/stream?streams=" + "/".join(book),
                 "subscribe": [], "app_ping": None, "primary": False}]}
        core = ["bookTicker", "aggTrade", "kline_1m", "depth10@100ms"]
        streams = ["%s@%s" % (s, k) for s in low for k in core]
        funding = ["%s@markPrice@1s" % s for s in low]
        return {"instrument": "spot", "conns": [
            {"name": "binance-spot", "url": "wss://stream.binance.com:9443/stream?streams=" + "/".join(streams),
             "subscribe": [], "app_ping": None, "primary": True},
            {"name": "binance-funding", "url": "wss://fstream.binance.com/market/stream?streams=" + "/".join(funding),
             "subscribe": [], "app_ping": None, "primary": False}]}
    if venue == "bybit":
        args = ["%s.%s" % (k, s) for s in symbols for k in ("tickers", "publicTrade", "orderbook.50", "kline.1")]
        subs = [{"op": "subscribe", "args": args[i:i + 10]} for i in range(0, len(args), 10)]
        return {"instrument": "linear_perp", "conns": [
            {"name": "bybit-linear", "url": "wss://stream.bybit.com/v5/public/linear", "subscribe": subs,
             "app_ping": {"op": "ping"}, "primary": True}]}
    raise ValueError("unknown venue %s" % venue)


class Conn(threading.Thread):
    def __init__(self, desk, venue, spec, global_stop):
        threading.Thread.__init__(self, name=spec["name"], daemon=True)
        self.desk, self.venue, self.spec = desk, venue, spec
        self.url, self.primary = spec["url"], spec["primary"]
        check_url(self.url, ws=True)
        for m in spec["subscribe"]:
            check_outgoing(m)
        if spec["app_ping"]:
            check_outgoing(spec["app_ping"])
        self.stop_ev, self.global_stop = threading.Event(), global_stop
        self.connected = False
        self.last_msg = None
        self.msgs = 0
        self.connects = 0
        self.reconnects = 0
        self.fail_streak = 0
        self.last_error = None

    def stopped(self):
        return self.stop_ev.is_set() or self.global_stop.is_set()

    def run(self):
        backoff = 0.5
        while not self.stopped():
            ws = WsClient(self.url)
            try:
                ws.connect()
                self.connected = True
                self.connects += 1
                if self.connects > 1:
                    self.reconnects += 1
                with self.desk.lock:
                    self.desk.epoch += 1
                self.desk.note("%s connected" % self.spec["name"])
                for m in self.spec["subscribe"]:
                    ws.send_text(json.dumps(check_outgoing(m)))
                last_ping = time.time()
                got_any = False
                while not self.stopped():
                    msg = ws.recv()
                    now = time.time()
                    if msg is not None:
                        op, data = msg
                        if op == OP_TEXT:
                            self.last_msg = now
                            self.msgs += 1
                            self.desk.on_raw(self.venue, data.decode("utf-8", "replace"), now * 1000.0)
                            if not got_any:
                                got_any, self.fail_streak, backoff = True, 0, 0.5
                    if now - last_ping >= 20:
                        if self.spec["app_ping"]:
                            ws.send_text(json.dumps(self.spec["app_ping"]))
                        else:
                            ws.send(OP_PING, b"hb")
                        last_ping = now
                    if self.last_msg and now - self.last_msg > 30:
                        raise WsError("no message for 30 s")
                ws.close()
            except Exception as e:  # network errors must never kill the watcher
                self.last_error = "%s: %s" % (type(e).__name__, e)
                self.fail_streak += 1
                self.desk.note("%s error %s" % (self.spec["name"], self.last_error))
                ws.abort()
            self.connected = False
            if self.stopped():
                break
            wait = backoff * (0.8 + 0.4 * random.random())
            end = time.time() + wait
            while time.time() < end and not self.stopped():
                time.sleep(0.1)
            backoff = min(backoff * 2, 15.0)


class Feed:
    """Runs the active venue's connections; rotates to the fallback after 3 straight failures."""

    def __init__(self, desk, venue_order, symbols, perp, backfill=True):
        self.desk, self.order, self.symbols, self.perp = desk, venue_order, symbols, perp
        self.global_stop = threading.Event()
        self.idx = 0
        self.conns = []
        self.all_conns = []
        self.switches = 0
        self.do_backfill = backfill
        self.backfilled = False
        self.reached = {}
        self.instrument = None

    def start(self):
        self.start_venue(self.order[self.idx])

    def start_venue(self, venue):
        plan = venue_plan(venue, self.symbols, self.perp)
        self.instrument = plan["instrument"]
        with self.desk.lock:
            self.desk.venue = venue
        self.desk.note("venue %s (%s)" % (venue, self.instrument))
        self.conns = [Conn(self.desk, venue, spec, self.global_stop) for spec in plan["conns"]]
        self.all_conns.extend(self.conns)
        for c in self.conns:
            c.start()
        threading.Thread(target=self.prepare, args=(venue,), daemon=True).start()

    def prepare(self, venue):
        sync_clock(self.desk, venue, self.perp)
        if self.do_backfill and not self.backfilled:
            self.backfilled = True
            for s in self.symbols:
                backfill(self.desk, venue, s, self.perp)

    def supervise(self):
        prim = [c for c in self.conns if c.primary]
        for c in prim:
            if c.msgs:
                self.reached[c.venue] = True
            elif c.fail_streak:
                self.reached.setdefault(c.venue, False)
        if len(self.order) > 1 and prim and prim[0].fail_streak >= 3:
            for c in self.conns:
                c.stop_ev.set()
            self.idx = (self.idx + 1) % len(self.order)
            self.switches += 1
            self.desk.note("switch to %s after 3 failures: %s" % (self.order[self.idx], prim[0].last_error))
            self.start_venue(self.order[self.idx])

    def stop(self):
        self.global_stop.set()
        for c in self.all_conns:
            c.join(timeout=3)

    def health(self):
        now = time.time()
        return {
            "venue_order": self.order, "active_venue": self.order[self.idx], "instrument": self.instrument,
            "venue_switches": self.switches, "venue_reached": dict(self.reached),
            "connections": [{"name": c.spec["name"], "host": urllib.parse.urlsplit(c.url).hostname,
                             "active": c in self.conns, "connected": c.connected, "msgs": c.msgs,
                             "last_msg_age_s": round(now - c.last_msg, 2) if c.last_msg else None,
                             "reconnects": c.reconnects, "fail_streak": c.fail_streak,
                             "last_error": c.last_error} for c in self.all_conns],
            "reconnects": sum(c.reconnects for c in self.all_conns),
        }


def sync_clock(desk, venue, perp):
    """Venue clock offset (venue minus local) from the lowest round trip of 3 public time calls."""
    if venue == "binance":
        url = "https://fapi.binance.com/fapi/v1/time" if perp else "https://api.binance.com/api/v3/time"
    else:
        url = "https://api.bybit.com/v5/market/time"
    best = None
    for _ in range(3):
        try:
            t0 = time.time() * 1000.0
            doc = http_json(url, timeout=4)
            t1 = time.time() * 1000.0
            server = doc.get("serverTime") or doc.get("time")
            if server is None:
                continue
            rtt = t1 - t0
            if best is None or rtt < best[0]:
                best = (rtt, float(server) - (t0 + t1) / 2.0)
        except Exception as e:
            desk.note("clock sync %s failed: %s" % (url, e))
            break
    with desk.lock:
        if best and abs(best[1]) > 5000:
            desk.events.append({"ts": iso(time.time() * 1000 + best[1]),
                                "event": "local clock is off by %.1f s against %s; stamps, candles and backfill use the venue clock"
                                         % (best[1] / 1000.0, url)})
        if best:
            if desk.anchor_from_start:
                desk.anchor_ms = int(desk.start_ms + best[1])
                desk.anchor_floor = desk.anchor_ms // 60000 * 60000
            desk.offset_ms = best[1]
            desk.clock_info = {"offset_ms": round(best[1], 1), "rtt_ms": round(best[0], 1), "source": url,
                               "note": "latency = local receive + offset - venue event time"}
        else:
            desk.clock_info = {"offset_ms": 0.0, "rtt_ms": None, "source": None,
                               "note": "clock sync failed; latency is raw local minus venue time"}
        desk.lat_ready = True


def backfill(desk, venue, sym, perp):
    """Seed closed 1m candles and the anchored VWAP from public REST klines (best effort)."""
    now_ms = int(desk.venue_now_ms())
    start = min(desk.anchor_floor, now_ms // 60000 * 60000 - 60 * 60000)
    try:
        rows = []
        if venue == "binance":
            base = "https://fapi.binance.com/fapi/v1/klines" if perp else "https://api.binance.com/api/v3/klines"
            doc = http_json("%s?symbol=%s&interval=1m&startTime=%d&limit=1000" % (base, sym, start))
            for k in doc:
                if int(k[6]) < now_ms:
                    rows.append((int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                                 float(k[5]), float(k[7]), float(k[9]), int(k[8])))
        else:
            doc = http_json("https://api.bybit.com/v5/market/kline?category=linear&symbol=%s&interval=1&start=%d&limit=1000"
                            % (sym, start))
            for k in reversed(doc.get("result", {}).get("list", [])):
                if int(k[0]) + 60000 <= now_ms:
                    rows.append((int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                                 float(k[5]), float(k[6]), None, 0))
    except Exception as e:
        with desk.lock:
            desk.syms[sym].backfill = {"ok": False, "error": "%s: %s" % (type(e).__name__, e)}
        return
    with desk.lock:
        st = desk.syms[sym]
        earliest = st.candles[0]["t"] if st.candles else (st.cur["t"] if st.cur else None)
        seed = []
        for t, o, h, l, c, v, q, tb, n in rows:
            if earliest is not None and t >= earliest:
                continue
            cd = new_candle(t, partial=False)
            cd.update({"o": o, "h": h, "l": l, "c": c, "v": v, "pv": q, "n": n})
            if tb is not None:
                cd["buy_v"], cd["sell_v"], cd["delta_source"] = tb, v - tb, "kline"
            else:
                cd["delta_source"] = None
            desk.vwap_add(st, cd)
            seed.append(cd)
        live = list(st.candles)
        st.candles.clear()
        for cd in (seed + live)[-60:]:
            st.candles.append(cd)
        st.backfill = {"ok": True, "candles": len(seed), "from": iso(seed[0]["t"]) if seed else None,
                       "source": venue, "vwap_covers_anchor": bool(seed and seed[0]["t"] <= desk.anchor_floor)}


# ---------------------------------------------------------------- CLI

def run_start_ms(live_dir):
    path = os.path.join(live_dir, "run.json")
    try:
        with open(path, encoding="utf-8") as f:
            doc = json.load(f)
    except (OSError, ValueError):
        return None
    cands = []
    for key in ("started_at", "start"):
        if doc.get(key):
            cands.append(doc[key])
    for v in (doc.get("timing") or {}).values():
        if isinstance(v, dict) and v.get("started_at"):
            cands.append(v["started_at"])
    ms = []
    for c in cands:
        try:
            ms.append(parse_iso_ms(c))
        except ValueError:
            pass
    return min(ms) if ms else None


def heartbeat(desk, feed):
    snap = desk.snapshot(feed)
    h = snap["health"]
    up = sum(1 for c in h["connections"] if c["active"] and c["connected"])
    act = sum(1 for c in h["connections"] if c["active"])
    parts = ["%s %s %s %d/%d" % (snap["updated_at"][11:19], h["active_venue"], h["instrument"], up, act),
             "%s msg/s" % (snap["msgs_per_s_10s"] if snap["msgs_per_s_10s"] is not None else "-"),
             "lat med %s p95 %s ms" % (snap["latency_ms"]["median"], snap["latency_ms"]["p95"])]
    for s, v in snap["symbols"].items():
        parts.append("%s %s sp %s imb %s" % (s, v["last"], v["spread_bps"], v["imbalance_top10"]))
    parts.append("alerts %d reconn %d" % (snap["alerts_total"], h["reconnects"]))
    print(" | ".join(parts), flush=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description="Live public market data watcher (no orders).")
    ap.add_argument("--prep-run", help="runs/<id>-prep holding 04-gate.json")
    ap.add_argument("--live-run", help="runs/<id>-live; live-state.json and alerts.jsonl go here")
    ap.add_argument("--symbols", default="BTCUSDT,ETHUSDT")
    ap.add_argument("--venue", default="binance", choices=["binance", "bybit"])
    ap.add_argument("--perp", action="store_true", help="watch USD-M perps instead of spot")
    ap.add_argument("--duration-min", type=float, default=None)
    ap.add_argument("--anchor", help="VWAP anchor ISO time (default: live run start)")
    ap.add_argument("--near-bps", type=float, default=10.0)
    ap.add_argument("--spread-bps", type=float, default=15.0)
    ap.add_argument("--stale-s", type=float, default=5.0)
    ap.add_argument("--no-backfill", action="store_true")
    ap.add_argument("--record", type=int, default=0, help="save the first N raw messages to raw-sample.jsonl")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    if not a.live_run:
        ap.error("--live-run is required")
    symbols = [s.strip().upper() for s in a.symbols.split(",") if s.strip()]
    os.makedirs(a.live_run, exist_ok=True)
    tickets, skipped = load_tickets(a.prep_run, symbols)
    if a.anchor:
        anchor = parse_iso_ms(a.anchor)
        anchor_src = "--anchor"
    else:
        anchor = run_start_ms(a.live_run)
        anchor_src = "run.json" if anchor else "watch start"
        anchor = anchor or int(time.time() * 1000)
    desk = Desk(symbols, tickets, a.live_run, anchor, a.near_bps, a.spread_bps, a.stale_s)
    desk.anchor_from_start = anchor_src == "watch start"
    desk.lat_ready = False
    desk.note("anchor from %s; %d tickets, %d skipped" % (anchor_src, len(tickets), len(skipped)))
    if a.record:
        desk.record_left = a.record
        desk.record_fh = open(os.path.join(a.live_run, "raw-sample.jsonl"), "w", encoding="utf-8")
    order = [a.venue] + [v for v in ("binance", "bybit") if v != a.venue]
    feed = Feed(desk, order, symbols, a.perp, backfill=not a.no_backfill)
    print("market_watch %s: %s on %s, %d tickets, writing %s" % (VERSION, ",".join(symbols), order, len(tickets),
                                                                   desk.state_path), flush=True)
    t_start = time.time()
    end = t_start + a.duration_min * 60 if a.duration_min else None
    feed.start()
    last_write = last_hb = 0.0
    reason = "duration end"
    try:
        while True:
            time.sleep(0.2)
            now = time.time()
            desk.tick()
            feed.supervise()
            if now - last_write >= 1.0:
                desk.write_state(feed)
                last_write = now
            if now - last_hb >= 10.0:
                heartbeat(desk, feed)
                last_hb = now
            if end and now >= end:
                break
    except KeyboardInterrupt:
        reason = "ctrl+c"
    feed.stop()
    elapsed = time.time() - t_start
    h = feed.health()
    summary = {"stopped_at": desk.now_iso(), "reason": reason, "elapsed_s": round(elapsed, 1),
               "msgs": desk.msgs, "msgs_per_s": round(desk.msgs / elapsed, 2) if elapsed else None,
               "latency_ms": lat_stats(list(desk.lat)), "reconnects": h["reconnects"],
               "venue_switches": h["venue_switches"], "venue_reached": h["venue_reached"],
               "alerts_fired": dict(desk.fired), "alerts_total": len(desk.alerts),
               "tickets_skipped": skipped}
    desk.write_state(feed, summary)
    print("summary " + json.dumps(summary), flush=True)
    return 0


# ---------------------------------------------------------------- selftest

class FakeSock:
    def __init__(self, chunks):
        self.chunks, self.sent = list(chunks), []

    def recv(self, n):
        if not self.chunks:
            raise socket.timeout()
        return self.chunks.pop(0)

    def sendall(self, data):
        self.sent.append(data)

    def close(self):
        pass


def load_fixture(name):
    with open(os.path.join(FIXTURE_DIR, name), encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def selftest():
    fails = []
    count = [0]

    def ok(cond, label):
        count[0] += 1
        if not cond:
            fails.append(label)
        print("%s %s" % ("ok  " if cond else "FAIL", label))

    # 1. frames (RFC 6455 section 5.7 examples plus lengths)
    ok(encode_frame(OP_TEXT, "Hello", mask=False) == bytes([0x81, 0x05, 0x48, 0x65, 0x6c, 0x6c, 0x6f]),
       "frame: unmasked Hello matches RFC bytes")
    key = bytes([0x37, 0xfa, 0x21, 0x3d])
    masked = encode_frame(OP_TEXT, "Hello", mask=True, mask_key=key)
    ok(masked == bytes([0x81, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58]),
       "frame: masked Hello matches RFC bytes")
    ok(decode_frame(masked)[:3] == (True, OP_TEXT, b"Hello"), "frame: masked decode")
    ok(decode_frame(encode_frame(OP_PING, b"Hello", mask=False))[1:3] == (OP_PING, b"Hello"), "frame: ping")
    cl = decode_frame(encode_frame(OP_CLOSE, struct.pack("!H", 1000) + b"bye", mask=True))
    ok(cl[1] == OP_CLOSE and struct.unpack("!H", cl[2][:2])[0] == 1000 and cl[2][2:] == b"bye", "frame: close 1000")
    for n, hl in ((125, 2), (126, 4), (65535, 4), (65536, 10), (70000, 10)):
        p = os.urandom(n)
        f = encode_frame(OP_BIN, p, mask=False)
        fm = encode_frame(OP_BIN, p, mask=True)
        ok(len(f) == hl + n and decode_frame(f)[2] == p and decode_frame(fm)[2] == p and decode_frame(f)[3] == len(f),
           "frame: length %d header %d (masked and unmasked)" % (n, hl))
    ok(decode_frame(encode_frame(OP_TEXT, "x" * 300, mask=False)[:100]) is None, "frame: incomplete returns None")
    try:
        decode_frame(bytes([0x89, 126, 0, 200]) + b"x" * 200)
        ok(False, "frame: oversize ping refused")
    except WsError:
        ok(True, "frame: oversize ping refused")
    ok(accept_key("dGhlIHNhbXBsZSBub25jZQ==") == "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", "handshake: accept key RFC example")
    # client recv: ping answered with a masked pong, fragments joined, close raises
    raw = (encode_frame(OP_PING, b"p1", mask=False) + encode_frame(OP_TEXT, "Hel", mask=False, fin=False)
           + encode_frame(OP_CONT, "lo", mask=False))
    ws = WsClient("wss://stream.binance.com:9443/stream?streams=btcusdt@aggTrade")
    ws.sock = FakeSock([raw[:3], raw[3:9], raw[9:], encode_frame(OP_CLOSE, struct.pack("!H", 1001), mask=False)])
    got = ws.recv()
    pong = decode_frame(ws.sock.sent[0]) if ws.sock.sent else None
    ok(got == (OP_TEXT, b"Hello"), "client: fragmented message joined across partial reads")
    ok(pong is not None and pong[1] == OP_PONG and pong[2] == b"p1" and ws.sock.sent[0][1] & 0x80,
       "client: ping answered with masked pong")
    try:
        ws.recv()
        ok(False, "client: server close raises WsClosed")
    except WsClosed as e:
        ok("1001" in str(e) and decode_frame(ws.sock.sent[-1])[1] == OP_CLOSE, "client: server close raises WsClosed and echoes close")
    ws.sock = FakeSock([])
    ok(ws.recv() is None, "client: read timeout returns None")

    # 2. allowlist
    for url in ("wss://evil.example.com/ws", "ws://stream.binance.com:9443/ws/btcusdt@aggTrade",
                "wss://stream.bybit.com/v5/private", "wss://stream.binance.com:9443/ws/listenKey123",
                "wss://stream.binance.com.evil.io/ws"):
        try:
            WsClient(url)
            ok(False, "allowlist: refused %s" % url)
        except Refused:
            ok(True, "allowlist: refused %s" % url)
    for url in ("https://api.binance.com/api/v3/order", "https://api.bybit.com/v5/account/wallet-balance",
                "https://example.com/time"):
        try:
            check_url(url, ws=False)
            ok(False, "allowlist: REST refused %s" % url)
        except Refused:
            ok(True, "allowlist: REST refused %s" % url)
    for msg in ({"op": "auth", "args": ["k", 1, "sig"]}, {"op": "subscribe", "args": ["order"]},
                {"op": "subscribe", "args": ["position.linear"]}):
        try:
            check_outgoing(msg)
            ok(False, "allowlist: outgoing refused %s" % json.dumps(msg))
        except Refused:
            ok(True, "allowlist: outgoing refused %s" % json.dumps(msg))
    ok(check_outgoing({"op": "subscribe", "args": ["orderbook.50.BTCUSDT"]}) is not None,
       "allowlist: public orderbook.50 topic allowed")
    for v, perp in (("binance", False), ("binance", True), ("bybit", True)):
        try:
            for spec in venue_plan(v, ["BTCUSDT", "ETHUSDT"], perp)["conns"]:
                check_url(spec["url"])
                for m in spec["subscribe"]:
                    check_outgoing(m)
            ok(True, "allowlist: built-in %s %s plan passes the gate" % (v, "perp" if perp else "spot"))
        except Refused as e:
            ok(False, "allowlist: built-in plan passes the gate (%s)" % e)

    tmp = tempfile.mkdtemp(prefix="watch-selftest-")

    if os.path.isdir(FIXTURE_DIR):
        # 3. candles, delta, VWAP from the aggTrade fixture
        fx = load_fixture("binance_aggtrade_btcusdt.jsonl")
        t0 = fx[0]["data"]["T"] // 60000 * 60000
        clock = [t0 / 1000.0 - 5]
        desk = Desk(["BTCUSDT"], [], tmp, t0, clock=lambda: clock[0], write_files=False)
        for m in fx:
            clock[0] = (m["data"]["E"] + 25) / 1000.0
            desk.on_raw("binance", json.dumps(m), clock[0] * 1000)
        st = desk.syms["BTCUSDT"]
        c0, c1 = st.candles[0], st.candles[1]
        ok(len(st.candles) == 2 and st.cur is not None and st.cur["n"] == 1, "candles: two closed, one open")
        ok((c0["o"], c0["h"], c0["l"], c0["c"]) == (100.0, 101.0, 99.5, 100.5) and abs(c0["v"] - 5.0) < 1e-9,
           "candles: minute 0 OHLCV")
        ok(abs(c0["buy_v"] - 3.0) < 1e-9 and abs(c0["sell_v"] - 2.0) < 1e-9 and
           abs(candle_view(c0)["delta"] - 1.0) < 1e-9, "candles: minute 0 delta +1.0 from aggTrade side")
        ok((c1["o"], c1["h"], c1["l"], c1["c"]) == (100.6, 100.8, 100.2, 100.2) and abs(candle_view(c1)["delta"]) < 1e-9,
           "candles: minute 1 OHLC and delta 0")
        ok(abs(desk.vwap(st) - 100.525) < 1e-9, "vwap: anchored at minute 0 = 100.525")
        desk.anchor_floor = t0 + 60000
        st.closed_pv = st.closed_v = 0.0
        st.vwap_first_t = None
        for c in st.candles:
            desk.vwap_add(st, c)
        ok(abs(desk.vwap(st) - (603.4 + 100.4) / 7.0) < 1e-9, "vwap: anchor moved to minute 1")
        lt = lat_stats(list(st.lat))
        ok(lt["median"] == 25.0 and lt["n"] == len(fx), "latency: event time to receive = 25 ms on every message")
        ok(lat_stats([10, 20, 30, 40, 50, 60, 70, 80, 90, 100])["p95"] == 100 and lat_stats([1, 3])["median"] == 2.0,
           "latency: median and p95 math")
        # kline close patches a partial candle's delta from taker buy volume
        desk2 = Desk(["BTCUSDT"], [], tmp, t0, clock=lambda: (t0 + 30000) / 1000.0, write_files=False)
        desk2.on_raw("binance", json.dumps(fx[2]), t0 + 30000)
        k = {"stream": "btcusdt@kline_1m", "data": {"e": "kline", "E": t0 + 60010, "s": "BTCUSDT", "k": {
            "t": t0, "T": t0 + 59999, "o": "100.0", "h": "101.0", "l": "99.5", "c": "100.5", "v": "5.0",
            "q": "502.5", "V": "3.0", "x": True}}}
        desk2.on_raw("binance", json.dumps(k), t0 + 60030)
        kc = desk2.syms["BTCUSDT"].candles[-1]
        ok(kc["partial"] and kc["delta_source"] == "kline" and abs(candle_view(kc)["delta"] - 1.0) < 1e-9
           and abs(desk2.vwap(desk2.syms["BTCUSDT"]) - 100.5) < 1e-9, "kline: partial candle patched, delta from taker buy")

        # 3b. replay of real Binance spot messages recorded on 2026-11-12 (--record)
        rec = load_fixture("recorded_binance_spot_2026-11-12.jsonl")
        rclock = [rec[0]["recv_ms"] / 1000.0]
        rdesk = Desk(["BTCUSDT", "ETHUSDT"], [], tmp, rec[0]["recv_ms"], clock=lambda: rclock[0], write_files=False)
        rdesk.offset_ms = 3599452.4  # measured on the recording PC (local clock 1 h behind the venue)
        want_v = {}
        for r in rec:
            rclock[0] = r["recv_ms"] / 1000.0
            rdesk.on_raw("binance", json.dumps(r["msg"]), r["recv_ms"])
            d = r["msg"]["data"]
            if r["msg"]["stream"].endswith("@aggTrade"):
                key = (d["s"], d["T"] // 60000 * 60000)
                want_v[key] = want_v.get(key, 0.0) + float(d["q"])
        got_v = {}
        for s_, st_ in rdesk.syms.items():
            for c in list(st_.candles) + ([st_.cur] if st_.cur else []):
                if c["delta_source"] == "aggTrade":
                    got_v[(s_, c["t"])] = c["v"]
        ok(got_v and all(abs(got_v[k] - want_v[k]) < 1e-9 for k in got_v),
           "recorded: %d aggTrades replayed, candle volume equals an independent per minute sum" %
           sum(1 for r in rec if r["msg"]["stream"].endswith("@aggTrade")))
        rb = rdesk.syms["BTCUSDT"]
        ok(rb.funding is not None and rb.next_funding_ms and rb.mark and rb.bid and rb.ask
           and Desk.imbalance(rdesk.syms["ETHUSDT"]) is not None, "recorded: mark price, funding, next funding, top 10 imbalance, bid and ask parsed")
        rl = lat_stats(list(rdesk.lat))
        ok(rl["n"] > 100 and 0 < rl["median"] < 2000, "recorded: latency median %s ms over %d samples" % (rl["median"], rl["n"]))

        # 4. imbalance: Binance depth10 and Bybit book with deltas
        dp = load_fixture("binance_depth10_btcusdt.jsonl")[0]
        desk.on_raw("binance", json.dumps(dp), clock[0] * 1000)
        ok(abs(Desk.imbalance(st) - 0.6) < 1e-9, "imbalance: depth10 Qbid 6 / (6 + 4) = 0.6")
        bb = load_fixture("bybit_linear_btcusdt.jsonl")
        bclock = [bb[0]["ts"] / 1000.0]
        bdesk = Desk(["BTCUSDT"], [], tmp, bb[0]["ts"], clock=lambda: bclock[0], write_files=False)
        for m in bb:
            bclock[0] = (m.get("ts", 0) + 40) / 1000.0
            bdesk.on_raw("bybit", json.dumps(m), bclock[0] * 1000)
        bs = bdesk.syms["BTCUSDT"]
        ok(bs.bid == 99.9 and bs.ask == 100.1 and abs(Desk.imbalance(bs) - 3.0 / 5.0) < 1e-9,
           "bybit: book snapshot plus delta, best 99.9/100.1, imbalance 0.6")
        ok(bs.cur and abs(bs.cur["buy_v"] - 0.3) < 1e-9 and abs(bs.cur["sell_v"] - 0.2) < 1e-9 and bs.last == 100.0,
           "bybit: publicTrade side to buy and sell volume")
        ok(bs.funding == 0.0001 and bs.mark == 100.02 and bs.next_funding_ms == 1762963200000,
           "bybit: tickers mark, funding, next funding (delta keeps fields)")
        ok(lat_stats(list(bs.lat))["median"] == 40.0, "bybit: latency from ts = 40 ms")

    else:
        print("SKIP fixtures/watch not shipped; replay sections skipped")

    # 5. every alert kind on a scripted price path
    T = 1762934400000  # 2025-11-12T08:00:00Z
    sclock = [T / 1000.0]
    tk = Ticket(0, "TESTUSDT", 1, 100.0, 100.2, 99.0, 103.0)
    sd = Desk(["TESTUSDT"], [tk], tmp, T, clock=lambda: sclock[0], write_files=True)
    seq = [0]

    def trade(minute, sec, p, q=1.0, buy=True):
        ts = T + minute * 60000 + int(sec * 1000)
        seq[0] += 1
        sclock[0] = (ts + 30) / 1000.0
        sd.on_raw("binance", json.dumps({"stream": "testusdt@aggTrade", "data": {
            "e": "aggTrade", "E": ts, "s": "TESTUSDT", "a": seq[0], "p": str(p), "q": str(q),
            "T": ts, "m": not buy}}), sclock[0] * 1000)

    def book(minute, sec, bid, ask):
        ts = T + minute * 60000 + int(sec * 1000)
        sclock[0] = (ts + 30) / 1000.0
        sd.on_raw("binance", json.dumps({"stream": "testusdt@bookTicker", "data": {
            "u": 1, "s": "TESTUSDT", "b": str(bid), "B": "1", "a": str(ask), "A": "1"}}), sclock[0] * 1000)

    def kinds():
        return [a["kind"] for a in sd.alerts]

    trade(0, 1, 99.5)
    trade(0, 30, 99.8)
    trade(1, 1, 100.05)
    ok(kinds() == ["level_cross"], "alert: level_cross below to above at 100.05")
    trade(1, 10, 100.25)
    ok(kinds()[-1] == "near_limit", "alert: near_limit at 100.25 (5 bps from 100.2)")
    trade(1, 50, 100.5)
    trade(2, 1, 100.4)
    ok(kinds()[-1] == "break_close" and sd.alerts[-1]["values"]["close"] == 100.5,
       "alert: break_close when minute 1 closes 100.5 above 100")
    trade(2, 20, 100.08)
    ok(tk.touched and tk.brk == "broken", "alert: retest touch recorded at 100.08")
    trade(2, 50, 100.3)
    trade(3, 1, 100.35)
    ok(kinds()[-1] == "retest_hold", "alert: retest_hold when minute 2 closes 100.3 back above")
    trade(3, 5, 100.25)
    ok(kinds().count("near_limit") == 2, "alert: near_limit does not refire while near (second fire was at 100.3 after 100.5 reset it)")
    trade(3, 10, 101.0)
    trade(3, 15, 100.2)
    ok(kinds().count("near_limit") == 3, "alert: near_limit refires after reset (moved 79 bps away)")
    trade(3, 20, 98.9)
    ok(kinds()[-2:] == ["level_cross", "stop_hit"], "alert: level_cross down and stop_hit at 98.9")
    trade(3, 25, 98.8)
    ok(kinds().count("stop_hit") == 1, "alert: stop_hit fires once")
    book(3, 26, 100.0, 100.3)
    book(3, 27, 100.0, 100.35)
    ok(kinds().count("spread_wide") == 1 and sd.alerts[-1]["values"]["spread_bps"] > 15,
       "alert: spread_wide once at 29.96 bps")
    nf = T + 3 * 60000 + 28000 + 5 * 60000
    sclock[0] = (T + 3 * 60000 + 28000) / 1000.0
    sd.on_raw("binance", json.dumps({"stream": "testusdt@markPrice@1s", "data": {
        "e": "markPriceUpdate", "E": T + 3 * 60000 + 28000, "s": "TESTUSDT", "p": "98.85", "i": "98.84",
        "r": "0.00010000", "T": nf}}), sclock[0] * 1000)
    sd.tick()
    sd.tick()
    ok(kinds().count("funding_soon") == 1 and sd.syms["TESTUSDT"].funding == 0.0001,
       "alert: funding_soon once, 5 minutes before funding")
    sclock[0] += 6.0
    sd.tick()
    sd.tick()
    ok(kinds().count("stale") == 1, "alert: stale once after 6 s without a message")
    want = {"level_cross": 2, "break_close": 1, "retest_hold": 1, "near_limit": 3, "stop_hit": 1,
            "spread_wide": 1, "funding_soon": 1, "stale": 1}
    ok(sd.fired == want, "alert: totals %s" % json.dumps(sd.fired))
    with open(sd.alerts_path, encoding="utf-8") as f:
        lines = [json.loads(x) for x in f]
    ok(len(lines) == 11 and all(set(("ts", "symbol", "kind", "values", "latency_ms")) <= set(x) for x in lines)
       and lines[0]["latency_ms"] == 30.0, "alerts.jsonl: 11 lines with ts, symbol, kind, values, latency_ms")
    # short ticket: break below and retest from below
    sclock2 = [T / 1000.0]
    ts_ = Ticket(1, "TESTUSDT", -1, 100.0, 99.8, 101.0, 97.0)
    sd2 = Desk(["TESTUSDT"], [ts_], tmp, T, clock=lambda: sclock2[0], write_files=False)
    for i, (mi, sec, p) in enumerate(((0, 1, 100.4), (0, 50, 100.2), (1, 1, 99.7), (1, 50, 99.6),
                                      (2, 10, 99.95), (2, 50, 99.7), (3, 1, 99.7))):
        ts = T + mi * 60000 + sec * 1000
        sclock2[0] = ts / 1000.0
        sd2.on_raw("binance", json.dumps({"stream": "testusdt@aggTrade", "data": {
            "E": ts, "s": "TESTUSDT", "p": str(p), "q": "1", "T": ts, "m": True}}), ts)
    ok([a["kind"] for a in sd2.alerts if a["kind"] in ("break_close", "retest_hold")] == ["break_close", "retest_hold"],
       "alert: short ticket break_close below and retest_hold")

    # 6. state file
    snap = sd.write_state()
    with open(sd.state_path, encoding="utf-8") as f:
        back = json.load(f)
    ok(back["symbols"]["TESTUSDT"]["last"] == 98.8 and len(back["symbols"]["TESTUSDT"]["candles_1m"]) == 3
       and back["places_orders"] is False and snap["alerts_total"] == 11, "state: atomic live-state.json round trip")
    ok(match_symbol("BTC/USDT", ["BTCUSDT"]) == "BTCUSDT" and match_symbol("ETH", ["BTCUSDT", "ETHUSDT"]) == "ETHUSDT"
       and match_symbol("SPY", ["BTCUSDT"]) is None, "tickets: symbol matching")

    import shutil
    shutil.rmtree(tmp, ignore_errors=True)
    print("selftest: %d checks, %d failed%s" % (count[0], len(fails), (": " + "; ".join(fails)) if fails else ""))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
