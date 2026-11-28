#!/usr/bin/env python3
"""tradingview_reader.py - passive read-only reader for TradingView Desktop.

Attaches to the already-running TradingView Desktop over the Chrome DevTools
Protocol (default 127.0.0.1:9226), enables Network on every page and worker
target, and passively decodes TradingView's own market-data websocket frames
(~m~ framed JSON in Network.webSocketFrameReceived events).

Read-only contract:
  * never opens a browser, never reloads or clicks anything in TradingView
  * opens only CDP control websockets to ws://127.0.0.1; no new market-data
    socket, no auth, no cookies
  * CDP method allowlist: Target.getTargets, Network.enable/disable,
    Runtime.evaluate restricted to registered read-only expressions;
    everything else refused
  * no token, cookie, user id or session id is printed or saved

Decoder core (qsd, du, timescale_update, series/study tracking, delay
detection, privacy scrub, skew-corrected latency) is ported from the tested
tv_reader.py so this file ships standalone.

Stdlib only, Python 3.9+.
"""

import argparse
import base64
import json
import os
import re
import socket
import struct
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

VERSION = "1.0"
HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE_DIR = os.path.join(HERE, "fixtures", "tradingview")


# ----------------------------------------------------------------------
# Read only guard
# ----------------------------------------------------------------------
ALLOWED_CDP = {
    "Target.getTargets",       # list targets (read)
    "Network.enable",          # passive frame events
    "Network.disable",
    "Runtime.evaluate",        # only the exact READ_EXPRESSIONS below
}
# Exact expressions allowed for Runtime.evaluate. Each only reads and returns JSON text.
READ_EXPRESSIONS = {
    "chart_meta": (
        "(function(){try{var o={href:location.pathname,charts:[]};"
        "var a=window.TradingViewApi;o.api=!!a;if(!a)return JSON.stringify(o);"
        "var n=a.chartsCount?a.chartsCount():1;"
        "for(var i=0;i<n;i++){var c=a.chart?a.chart(i):a.activeChart();"
        "o.charts.push({symbol:c.symbol(),resolution:c.resolution(),"
        "studies:c.getAllStudies().map(function(s){return {id:s.id,name:s.name};})});}"
        "return JSON.stringify(o);}catch(e){return JSON.stringify({error:String(e)});}})()"
    ),
    "chart_state": (
        "(function(){"
        "var c=window._exposed_chartWidgetCollection;"
        "var d=c&&c._chartWidgetsDefs&&c._chartWidgetsDefs[0];"
        "var w=d&&d.chartWidget;"
        "if(!w) return JSON.stringify({error:'no widget'});"
        "var sym=null,res=null,bars=[],studies=[];"
        "try{sym=w._symbolWV&&w._symbolWV.value?w._symbolWV.value():null;}catch(e){}"
        "try{res=w._resolutionWV&&w._resolutionWV.value?w._resolutionWV.value():null;}catch(e){}"
        "try{"
        "var m=w._modelWV&&w._modelWV.value?w._modelWV.value():null;"
        "if(m){"
        "var s=m.mainSeries&&m.mainSeries();"
        "if(s&&s.bars){"
        "var b=s.bars(), items=b&&b._items;"
        "if(items&&items.length){"
        "var st=items.length>300?items.length-300:0;"
        "for(var i=st;i<items.length;i++){"
        "var it=items[i], v=it&&it.value;"
        "if(v&&typeof v[0]==='number') bars.push({time:v[0],open:v[1],high:v[2],low:v[3],close:v[4],volume:v[5]});"
        "}"
        "}"
        "}"
        "try{"
        "var ss=m.getAllStudies?m.getAllStudies():[];"
        "for(var j=0;j<ss.length;j++){var sj=ss[j];var mi=sj.metaInfo?sj.metaInfo():null;studies.push(sj.name?sj.name():(mi?mi.id:null));}"
        "}catch(e2){}"
        "}"
        "}catch(e3){}"
        "return JSON.stringify({symbol:sym,resolution:res,bars:bars,studies:studies});"
        "})()"
    ),
}
_READ_EXPR_SET = set(READ_EXPRESSIONS.values())


class RefusedCommand(Exception):
    pass


def cdp_guard(method, params=None):
    """Refuse any CDP method outside the allowlist; Runtime.evaluate only
    for registered read expressions."""
    if method not in ALLOWED_CDP:
        raise RefusedCommand("CDP method %r is not on the read only allowlist" % method)
    params = params or {}
    if method == "Runtime.evaluate":
        if params.get("expression") not in _READ_EXPR_SET:
            raise RefusedCommand("Runtime.evaluate expression is not a registered read expression")
        extra = set(params) - {"expression", "returnByValue"}
        if extra:
            raise RefusedCommand("Runtime.evaluate params not allowed: %s" % sorted(extra))
    if method == "Network.enable" and set(params) - {"maxTotalBufferSize", "maxResourceBufferSize"}:
        raise RefusedCommand("Network.enable params not allowed")
    return True


# ----------------------------------------------------------------------
# Privacy scrub: no token, cookie, user id or session id leaves this process
# ----------------------------------------------------------------------
SECRET_KEY_RE = re.compile(r"(token|auth|cookie|session_id|sessionid|user_?id|userid|username|"
                           r"email|password|private|signature|session_hash|^id$|^user$)", re.I)
SECRET_METHODS = {"set_auth_token", "set_locale_auth", "auth"}
JWT_RE = re.compile(r"eyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}")


def _scrub_obj(o):
    if isinstance(o, dict):
        out = {}
        for k, v in o.items():
            if SECRET_KEY_RE.search(str(k)) and not isinstance(v, (dict, list)):
                out[k] = "<removed>"
            else:
                out[k] = _scrub_obj(v)
        return out
    if isinstance(o, list):
        return [_scrub_obj(x) for x in o]
    if isinstance(o, str):
        return JWT_RE.sub("<removed>", o)
    return o


def scrub_message(msg):
    """Scrub one decoded TradingView message (dict). Auth messages lose all params."""
    if not isinstance(msg, dict):
        return msg
    m = msg.get("m")
    if m in SECRET_METHODS:
        return {"m": m, "p": ["<removed>"]}
    if "session_id" in msg or "javastudies" in msg:   # server hello
        return {k: ("<removed>" if k in ("session_id", "auth_scheme_vsn", "via") else v)
                for k, v in msg.items() if k != "javastudies"}
    return _scrub_obj(msg)


def scrub_payload(raw):
    """Scrub a raw ~m~ framed payload; returns a re-framed payload."""
    parts = []
    for item in decode_frames(raw):
        if isinstance(item, dict):
            parts.append(encode_frame(json.dumps(scrub_message(item), separators=(",", ":"))))
        else:
            parts.append(encode_frame(item))
    return "".join(parts)


# ----------------------------------------------------------------------
# TradingView ~m~ framing
# ----------------------------------------------------------------------
def decode_frames(raw):
    """`~m~<len>~m~<payload>` repeated. JSON payloads become dicts; heartbeats stay `~h~N` strings."""
    out = []
    i = 0
    n = len(raw)
    while i < n:
        if not raw.startswith("~m~", i):
            break
        j = raw.find("~m~", i + 3)
        if j < 0:
            break
        try:
            ln = int(raw[i + 3:j])
        except ValueError:
            break
        body = raw[j + 3:j + 3 + ln]
        i = j + 3 + ln
        if body.startswith("~h~"):
            out.append(body)
            continue
        try:
            out.append(json.loads(body))
        except ValueError:
            out.append(body)
    return out


def encode_frame(body):
    return "~m~%d~m~%s" % (len(body), body)


# ----------------------------------------------------------------------
# Minimal RFC 6455 client for the CDP control connection (ws:// to 127.0.0.1 only)
# ----------------------------------------------------------------------
class WSClosed(Exception):
    pass


class MiniWS:
    def __init__(self, url, timeout=10):
        u = urllib.parse.urlparse(url)
        if u.scheme != "ws" or u.hostname not in ("127.0.0.1", "localhost"):
            raise ValueError("CDP websocket must be ws:// on localhost")
        self.sock = socket.create_connection((u.hostname, u.port or 80), timeout=timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        req = ("GET %s HTTP/1.1\r\nHost: %s:%d\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n"
               % (u.path or "/", u.hostname, u.port or 80, key))
        self.sock.sendall(req.encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise WSClosed("handshake closed")
            buf += chunk
        head, self.buf = buf.split(b"\r\n\r\n", 1)
        if b" 101 " not in head.split(b"\r\n", 1)[0]:
            raise WSClosed("handshake refused: %r" % head.split(b"\r\n", 1)[0])

    def _read(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(max(65536, n - len(self.buf)))
            if not chunk:
                raise WSClosed("socket closed")
            self.buf += chunk
        d, self.buf = self.buf[:n], self.buf[n:]
        return d

    def send_text(self, text):
        data = text.encode("utf-8")
        hdr = bytearray([0x81])
        ln = len(data)
        if ln < 126:
            hdr.append(0x80 | ln)
        elif ln < 65536:
            hdr.append(0x80 | 126)
            hdr += struct.pack(">H", ln)
        else:
            hdr.append(0x80 | 127)
            hdr += struct.pack(">Q", ln)
        mask = os.urandom(4)
        hdr += mask
        self.sock.sendall(bytes(hdr) + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def _send_ctrl(self, op, payload=b""):
        mask = os.urandom(4)
        self.sock.sendall(bytes([0x80 | op, 0x80 | len(payload)]) + mask
                          + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))

    def recv_text(self):
        """One complete text message (handles fragments, ping, close)."""
        parts = []
        while True:
            b0, b1 = self._read(2)
            op = b0 & 0x0F
            ln = b1 & 0x7F
            if ln == 126:
                ln = struct.unpack(">H", self._read(2))[0]
            elif ln == 127:
                ln = struct.unpack(">Q", self._read(8))[0]
            mask = self._read(4) if b1 & 0x80 else None
            data = self._read(ln)
            if mask:
                data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
            if op == 0x8:
                raise WSClosed("close frame")
            if op == 0x9:
                self._send_ctrl(0xA, data)
                continue
            if op == 0xA:
                continue
            parts.append(data)
            if b0 & 0x80:
                return b"".join(parts).decode("utf-8", "replace")

    def settimeout(self, t):
        self.sock.settimeout(t)

    def close(self):
        try:
            self._send_ctrl(0x8)
        except OSError:
            pass
        self.sock.close()


class CDP:
    """CDP session on one target; every send passes cdp_guard()."""

    def __init__(self, ws):
        self.ws = ws
        self.mid = 0
        self.pending = []

    def send(self, method, params=None):
        cdp_guard(method, params)
        self.mid += 1
        self.ws.send_text(json.dumps({"id": self.mid, "method": method, "params": params or {}}))
        return self.mid

    def call(self, method, params=None, timeout=5.0):
        mid = self.send(method, params)
        end = time.time() + timeout
        while time.time() < end:
            m = json.loads(self.ws.recv_text())
            if m.get("id") == mid:
                return m
            self.pending.append(m)
        raise TimeoutError(method)

    def recv_event(self, timeout=0.5):
        """Next CDP message (event or stashed reply); None on timeout."""
        if self.pending:
            return self.pending.pop(0)
        self.ws.settimeout(timeout)
        try:
            return json.loads(self.ws.recv_text())
        except socket.timeout:
            return None
        except WSClosed:
            raise
        except Exception:
            return None


# ----------------------------------------------------------------------
# Multi-target attach: the market-data socket can live on any page or
# worker target, so every target gets its own CDP session.
# ----------------------------------------------------------------------
def list_targets(cdp_http):
    with urllib.request.urlopen(cdp_http.rstrip("/") + "/json/list",
                                timeout=5) as r:
        return json.loads(r.read().decode())


def attach_all(cdp_http):
    """Connect a CDP session to every target that exposes a debugger URL.
    Returns (sessions, chart_cdp_or_None)."""
    targets = list_targets(cdp_http)
    sessions = []
    chart = None
    for t in targets:
        ws_url = t.get("webSocketDebuggerUrl")
        if not ws_url:
            continue
        try:
            ws = MiniWS(ws_url)
            cdp = CDP(ws)
            cdp.call("Network.enable", {"maxTotalBufferSize": 10000000})
            # drain pending events from the enable call
            while cdp.recv_event(0.05):
                pass
        except Exception:
            continue
        sess = {"target": t, "ws": ws, "cdp": cdp,
                "kind": t.get("type"), "url": t.get("url") or ""}
        sessions.append(sess)
        if chart is None and "tradingview.com/chart" in sess["url"]:
            chart = sess
    return sessions, chart, targets


def read_chart_meta(cdp):
    try:
        r = cdp.call("Runtime.evaluate",
                     {"expression": READ_EXPRESSIONS["chart_meta"],
                      "returnByValue": True})
        return json.loads(r.get("result", {}).get("result", {}).get("value") or "{}")
    except Exception as e:
        return {"error": str(e)[:200]}


def read_chart_state(cdp):
    try:
        r = cdp.call("Runtime.evaluate",
                     {"expression": READ_EXPRESSIONS["chart_state"],
                      "returnByValue": True})
        return json.loads(r.get("result", {}).get("result", {}).get("value") or "{}")
    except Exception as e:
        return {"error": str(e)[:200]}


def sanitize_url(url):
    try:
        p = urllib.parse.urlparse(url)
        return "%s://%s%s" % (p.scheme, p.netloc, p.path)
    except Exception:
        return (url or "").split("?")[0]


# ----------------------------------------------------------------------
# State model (ported from tv_reader.py, tested decoder)
# ----------------------------------------------------------------------
def iso(ts):
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


QUOTE_FIELDS = {"lp": "last", "bid": "bid", "ask": "ask", "volume": "volume", "ch": "change",
                "chp": "change_pct", "lp_time": "last_time", "high_price": "high", "low_price": "low",
                "open_price": "open", "prev_close_price": "prev_close", "currency_code": "currency",
                "update_mode": "update_mode", "type": "type", "exchange": "exchange",
                "description": "description", "current_session": "session", "pro_name": "pro_name"}


def is_delayed(update_mode, delay_s=None):
    if delay_s:
        try:
            if float(delay_s) > 0:
                return True
        except (TypeError, ValueError):
            pass
    um = str(update_mode or "")
    return "delayed" in um or um == "endofday"


def delay_seconds(update_mode):
    """`delayed_streaming_900` means 900 s delay; `endofday` has no number."""
    m = re.search(r"delayed\w*?_(\d+)$", str(update_mode or ""))
    return int(m.group(1)) if m else None


def norm_symbol(n):
    """Quote names come as `EX:SYM` or `={"symbol":"EX:SYM",...}`; keep variants distinct."""
    if isinstance(n, str) and n.startswith("="):
        try:
            d = json.loads(n[1:])
        except ValueError:
            return n
        s = d.get("symbol") or n
        if d.get("currency-id"):
            s += "@" + str(d["currency-id"])
        if d.get("session") and d.get("session") != "regular":
            s += "#" + str(d["session"])
        return s
    return n


def canon(sym):
    """CME_MINI_DL:NQ1! is the delayed feed of CME_MINI:NQ1!: same instrument, delay marked."""
    if not isinstance(sym, str) or ":" not in sym:
        return sym, False
    ex, rest = sym.split(":", 1)
    if ex.endswith("_DL"):
        return ex[:-3] + ":" + rest, True
    return sym, False


TF_SECONDS = {"S": 1, "": 60, "D": 86400, "W": 604800, "M": 2592000}


def tf_seconds(tf):
    m = re.match(r"^(\d*)([SDWMT]?)$", str(tf or ""))
    if not m or m.group(2) == "T":
        return None
    return int(m.group(1) or 1) * TF_SECONDS[m.group(2)]


def session_bars(bars, tf):
    """Bars of the current session: after the last gap above 3 bar lengths, never before
    the UTC day start of the last bar for intraday 24x7 feeds. Daily and up: last 60 bars."""
    if not bars:
        return []
    step = tf_seconds(tf)
    if not step or step >= 86400:
        return bars[-60:]
    start = 0
    for i in range(len(bars) - 1, 0, -1):
        if bars[i]["time"] - bars[i - 1]["time"] > 3 * step:
            start = i
            break
    day0 = bars[-1]["time"] - (bars[-1]["time"] % 86400)
    if start == 0:
        start = next((i for i, b in enumerate(bars) if b["time"] >= day0), 0)
    return bars[start:]


BUILTIN_PLOTS = {"Volume": ["volume", "up_down", "volume_ma"]}


class TVState:
    def __init__(self):
        self.quotes = {}       # symbol -> fields
        self.sym_req = {}      # (cs, sym_id) -> requested symbol (from sent resolve_symbol)
        self.sym_info = {}     # (cs, sym_id) -> resolved info
        self.series = {}       # (cs, series_id) -> {sym_id, timeframe, bars{t: bar}}
        self.studies = {}      # (cs, study_id) -> {name, parent, values, graphics, ...}
        self.counts = {"frames": 0, "messages": 0, "by_method": {}}
        self.latency_ms = []   # local receive minus server send stamp (t_ms)
        self.quote_age_ms = []  # local receive minus last trade time (lp_time), real time feeds
        self.delayed_age_ms = []  # same for feeds TradingView marks delayed
        self.first_recv = None
        self.last_recv = None
        self.meta = {}
        self.widget = {}       # chart_state evaluate result (symbol, bars, studies)

    # -- frame entry points
    def on_frame(self, raw, recv_ts, sent=False, target_kind=None):
        if not sent:
            self.counts["frames"] += 1
            self.first_recv = self.first_recv or recv_ts
            self.last_recv = recv_ts
        for msg in decode_frames(raw):
            if not isinstance(msg, dict):
                continue
            if sent:
                self.on_sent(msg)
            else:
                self.counts["messages"] += 1
                m = msg.get("m") or ("hello" if "session_id" in msg else "?")
                self.counts["by_method"][m] = self.counts["by_method"].get(m, 0) + 1
                self.on_msg(msg, recv_ts)

    def on_sent(self, msg):
        m, p = msg.get("m"), msg.get("p") or []
        if m == "resolve_symbol" and len(p) >= 3:
            s = p[2]
            if isinstance(s, str) and s.startswith("="):
                try:
                    s = json.loads(s[1:]).get("symbol", s)
                except ValueError:
                    pass
            if isinstance(s, dict):
                s = s.get("symbol")
            self.sym_req[(p[0], p[1])] = s
        elif m in ("create_series", "modify_series") and len(p) >= 5:
            ser = self.series.setdefault((p[0], p[1]), {"bars": {}})
            ser["sym_id"] = p[3]
            ser["timeframe"] = p[4]
        elif m in ("create_study", "modify_study") and len(p) >= 4:
            st = self.studies.setdefault((p[0], p[1]), {"values": {}, "graphics": {}})
            if m == "create_study":
                st["parent"] = p[3]
                st["script"] = p[4] if len(p) > 4 else None
                st["name"] = study_name(p[4] if len(p) > 4 else "", p[5] if len(p) > 5 else {})
        elif m == "remove_study" and len(p) >= 2:
            self.studies.pop((p[0], p[1]), None)

    def server_time(self, msg, fallback=None):
        t = msg.get("t_ms")
        if isinstance(t, (int, float)):
            return t / 1000.0
        t = msg.get("t")
        if isinstance(t, (int, float)):
            return float(t)
        return fallback

    def on_msg(self, msg, recv_ts):
        m, p = msg.get("m"), msg.get("p") or []
        if m == "qsd" and len(p) >= 2 and isinstance(p[1], dict):
            self.on_quote(p[1], msg, recv_ts)
        elif m == "symbol_resolved" and len(p) >= 3 and isinstance(p[2], dict):
            info = p[2]
            self.sym_info[(p[0], p[1])] = {
                k: info.get(k) for k in ("name", "pro_name", "full_name", "description", "exchange",
                                         "type", "currency_code", "delay", "timezone", "session",
                                         "minmov", "pricescale")}
        elif m in ("timescale_update", "du") and len(p) >= 2 and isinstance(p[1], dict):
            st = self.server_time(msg)
            for oid, obj in p[1].items():
                if isinstance(obj, dict):
                    self.on_data(p[0], oid, obj, st, recv_ts)
            if st:
                self.latency_ms.append((recv_ts - st) * 1000.0)
        elif m == "series_completed" and len(p) >= 3:
            ser = self.series.setdefault((p[0], p[1]), {"bars": {}})
            ser["update_mode"] = p[2]
        elif m == "study_error" and len(p) >= 2:
            s = self.studies.setdefault((p[0], p[1]), {"values": {}, "graphics": {}})
            e = p[3] if len(p) > 3 else p[2:]
            s["error"] = str(e.get("error") if isinstance(e, dict) else e)[:200]

    def on_quote(self, d, msg, recv_ts):
        sym, dl = canon(norm_symbol(d.get("n")))
        if not sym:
            return
        q = self.quotes.setdefault(sym, {"symbol": sym})
        if dl:
            q["dl_feed"] = True
        q["status"] = d.get("s")
        v = d.get("v") or {}
        for src, dst in QUOTE_FIELDS.items():
            if src in v:
                q[dst] = v[src]
        if "delay" in v:            # rare; seconds of delay
            q["delay_s"] = v["delay"]
        elif delay_seconds(q.get("update_mode")):
            q["delay_s"] = delay_seconds(q.get("update_mode"))
        if q.get("update_mode") or q.get("dl_feed"):
            q["delay"] = is_delayed(q.get("update_mode"), q.get("delay_s")) or bool(q.get("dl_feed"))
        else:
            q["delay"] = None        # not marked in the frames seen (attached after the first full quote)
        st = self.server_time(msg)
        if st is not None:
            self.latency_ms.append((recv_ts - st) * 1000.0)
        if "lp_time" in v and isinstance(v["lp_time"], (int, float)):
            st = st or float(v["lp_time"])
            # age of the last trade when its update arrived (delayed feeds are kept apart)
            q["lp_age_s"] = recv_ts - float(v["lp_time"])
            if "lp" not in v:
                pass                 # snapshot of a quiet or closed market, not a fresh trade
            elif not q.get("delay"):
                self.quote_age_ms.append((recv_ts - float(v["lp_time"])) * 1000.0)
            else:
                self.delayed_age_ms.append((recv_ts - float(v["lp_time"])) * 1000.0)
        if st is not None:
            q["server_time"] = iso(st)
        q["recv_time"] = iso(recv_ts)

    def on_data(self, cs, oid, obj, st, recv_ts):
        if "s" in obj and isinstance(obj["s"], list):           # series bars
            ser = self.series.setdefault((cs, oid), {"bars": {}})
            for row in obj["s"]:
                v = row.get("v") if isinstance(row, dict) else None
                if isinstance(v, list) and len(v) >= 5:
                    ser["bars"][v[0]] = v[:6]
            ser["server_time"] = iso(st)
            ser["recv_time"] = iso(recv_ts)
            if isinstance(obj.get("lbs"), dict) and obj["lbs"].get("bar_close_time"):
                ser["bar_close_time"] = obj["lbs"]["bar_close_time"]
        if "st" in obj and isinstance(obj["st"], list):         # study plots
            stu = self.studies.setdefault((cs, oid), {"values": {}, "graphics": {}})
            for row in obj["st"]:
                v = row.get("v") if isinstance(row, dict) else None
                if isinstance(v, list) and len(v) >= 2:
                    stu["values"][v[0]] = v[1:]
            stu["server_time"] = iso(st)
            stu["recv_time"] = iso(recv_ts)
        ns = obj.get("ns")
        if isinstance(ns, dict) and isinstance(ns.get("d"), str) and ns["d"]:
            stu = self.studies.setdefault((cs, oid), {"values": {}, "graphics": {}})
            try:
                stu["graphics"] = merge_graphics(stu.get("graphics") or {}, json.loads(ns["d"]))
            except ValueError:
                pass
            stu["server_time"] = iso(st)
            stu["recv_time"] = iso(recv_ts)

    # -- views
    def series_symbol(self, cs, ser):
        sid = ser.get("sym_id")
        info = self.sym_info.get((cs, sid)) or {}
        return info.get("pro_name") or info.get("full_name") or self.sym_req.get((cs, sid)) or sid, info

    def snapshot(self, now=None):
        now = now or time.time()
        syms = {}
        ref0 = sorted(self.latency_ms) or sorted(self.quote_age_ms)
        lo = ref0[int(len(ref0) * 0.1)] if ref0 else 0.0   # freshest updates carry the clock offset
        skew0 = round(lo / 900000.0) * 900.0 if abs(lo) > 120000 else 0.0
        for q in self.quotes.values():
            if q.get("delay") is None and q.get("lp_age_s") is not None and q["lp_age_s"] - skew0 > 300:
                q["delay"], q["delay_source"] = True, "age"
                q["delay_s"] = q.get("delay_s") or int(round((q["lp_age_s"] - skew0) / 60.0) * 60)
        for sym, q in self.quotes.items():
            if "@" in sym and sym.split("@", 1)[0] in self.quotes:
                continue             # currency variant of a symbol already listed
            e = syms.setdefault(sym, {"quote": None, "charts": []})
            e["quote"] = {k: q.get(k) for k in ("last", "bid", "ask", "volume", "change", "change_pct",
                                                 "high", "low", "open", "prev_close", "currency", "type",
                                                 "exchange", "description", "session", "update_mode",
                                                 "delay", "delay_s", "delay_source", "server_time", "recv_time", "status")}
        meta_charts = [c for c in (self.meta.get("charts") or []) if isinstance(c, dict)]
        meta_names = {s.get("id"): s.get("name") for c in meta_charts for s in c.get("studies") or []
                      if isinstance(s, dict)}
        with_bars = [(k, v) for k, v in self.series.items() if v.get("bars")]
        for (cs, oid), ser in with_bars:
            sym, info = self.series_symbol(cs, ser)
            tf = ser.get("timeframe")
            if (not sym or sym == ser.get("sym_id")) and len(with_bars) == 1 and len(meta_charts) == 1:
                sym, tf = meta_charts[0].get("symbol") or sym, tf or meta_charts[0].get("resolution")
            sym, dl = canon(norm_symbol(sym))
            sym = sym or "unknown:%s" % oid
            e = syms.setdefault(sym, {"quote": None, "charts": []})
            allbars = [dict(zip(("time", "open", "high", "low", "close", "volume"), b))
                       for _, b in sorted(ser["bars"].items())]
            bars = session_bars(allbars, tf)
            for b in bars:
                b["time_utc"] = iso(b["time"])
            studies = {}
            for (scs, sid), stu in self.studies.items():
                if scs != cs or (stu.get("parent") and stu.get("parent") != oid):
                    continue
                if not stu.get("values") and not stu.get("graphics") and not stu.get("error"):
                    continue
                name = meta_names.get(sid) or stu.get("name") or sid
                if name in studies:
                    name = "%s (%s)" % (name, sid)
                view = study_view(sid, stu, name)
                if view["plots"] or any(k in view for k in ("levels", "lines", "labels", "boxes", "error")):
                    studies[name] = view
            q = self.quotes.get(sym) or {}
            um = ser.get("update_mode")
            delay_s = info.get("delay") or delay_seconds(um) or q.get("delay_s")
            e["charts"].append({
                "chart_session": cs, "series_id": oid, "timeframe": tf,
                "description": info.get("description"), "type": info.get("type") or q.get("type"),
                "currency": info.get("currency_code") or q.get("currency"), "update_mode": um,
                "delay": (is_delayed(um, delay_s) or bool(q.get("delay")) or dl)
                         if (um or q.get("delay") is not None or dl) else None, "delay_s": delay_s,
                "server_time": ser.get("server_time"), "recv_time": ser.get("recv_time"),
                "bars_loaded": len(allbars), "bar_count": len(bars), "bars": bars, "studies": studies})
        lat = sorted(self.latency_ms)
        ages = sorted(self.quote_age_ms)
        skew_ms = 0.0
        ref = lat or ages
        if skew0:
            # local clock off by whole time zone steps (seen: one hour); remove it in 15 min steps
            skew_ms = skew0 * 1000.0
        cor = [x - skew_ms for x in lat]
        span = (self.last_recv - self.first_recv) if self.first_recv and self.last_recv else 0

        def pct(xs, f):
            return round(xs[min(len(xs) - 1, int(len(xs) * f))], 1) if xs else None
        return {
            "tool": "tradingview_reader.py", "version": VERSION, "generated_utc": iso(now),
            "source": "passive CDP read of the TradingView chart websocket (read only, no new data socket)",
            "chart": {"api": self.meta.get("api"), "charts": meta_charts,
                      "widget": self.widget or None},
            "stats": {"frames": self.counts["frames"], "messages": self.counts["messages"],
                      "span_s": round(span, 1),
                      "messages_per_s": round(self.counts["messages"] / span, 2) if span > 0 else None,
                      "by_method": self.counts["by_method"],
                      "symbols_quoted": len(self.quotes), "series": len(with_bars),
                      "local_clock_skew_s": round(skew_ms / 1000.0),
                      "latency_ms_median": pct(cor, 0.5), "latency_ms_p95": pct(cor, 0.95),
                      "latency_raw_ms_median": pct(lat, 0.5),
                      "quote_age_ms_median": pct([x - skew_ms for x in ages], 0.5),
                      "quote_age_ms_p95": pct([x - skew_ms for x in ages], 0.95),
                      "quote_age_samples": len(ages),
                      "delayed_quote_age_ms_median": pct(sorted(x - skew_ms for x in self.delayed_age_ms), 0.5),
                      "delayed_quote_age_samples": len(self.delayed_age_ms),
                      "latency_note": ("local clock is %+d s off TradingView server time; latency shown "
                                       "with that offset removed" % round(skew_ms / 1000.0)) if skew_ms else
                                      "local receive minus TradingView server time",
                      "latency_samples": len(lat)},
            "symbols": syms,
        }


def study_name(script, inputs):
    """Readable name from a create_study script id: VWAP@tv-basicstudies-1 gives VWAP;
    Script@tv-scripting-101! gives the pineId (for example PUB;abc or STD;VWAP)."""
    base = str(script or "").split("@", 1)[0]
    pid = inputs.get("pineId") if isinstance(inputs, dict) else None
    if isinstance(pid, dict):
        pid = pid.get("v")
    if base == "Script" and pid:
        return str(pid)
    return base or (str(pid) if pid else "study")


def merge_graphics(old, new):
    """Collect a study's non series output: Pine drawings (graphicsCmds) and
    built in level data such as Pivot Points (`data.pivots`, last entry current)."""
    out = dict(old)
    if isinstance(new, dict) and isinstance(new.get("data"), dict):
        lv = {}
        for k, v in new["data"].items():
            if isinstance(v, list) and v and isinstance(v[-1], dict):
                lv[k] = {a: b for a, b in v[-1].items() if isinstance(b, (int, float)) and "Index" not in a}
        if lv:
            out["levels"] = lv
    cmds = new.get("graphicsCmds") if isinstance(new, dict) else None
    if not isinstance(cmds, dict):
        return out
    if cmds.get("erase"):
        for er in cmds["erase"]:
            if isinstance(er, dict) and er.get("action") == "all":
                if er.get("type"):
                    out.pop(er["type"], None)
                else:
                    out = {}
    create = cmds.get("create") or {}
    for gtype, groups in create.items():
        items = []
        for g in groups or []:
            for it in (g.get("data") if isinstance(g, dict) else None) or []:
                items.append(it)
        if items:
            out[gtype] = items
    return out


def study_view(sid, stu, name=None):
    vals = stu.get("values") or {}
    last_t = max(vals) if vals else None
    last = vals.get(last_t) if last_t is not None else None
    pn = BUILTIN_PLOTS.get(name or "", [])
    plots = {}
    for i, x in enumerate(last or []):
        plots[pn[i] if i < len(pn) else "plot_%d" % i] = x
    view = {"study_id": sid, "script": stu.get("script"),
            "time": last_t, "time_utc": iso(last_t) if isinstance(last_t, (int, float)) else None,
            "plots": plots,
            "server_time": stu.get("server_time"), "recv_time": stu.get("recv_time")}
    g = stu.get("graphics") or {}
    if g.get("levels"):
        view["levels"] = g["levels"]
    if g.get("dwglines") or g.get("lines"):
        view["lines"] = [{"y1": l.get("y1"), "y2": l.get("y2"), "x1": l.get("x1"), "x2": l.get("x2")}
                         for l in (g.get("dwglines") or g.get("lines"))][:60]
    if g.get("dwglabels") or g.get("labels"):
        view["labels"] = [{"text": l.get("t"), "y": l.get("y"), "x": l.get("x")}
                          for l in (g.get("dwglabels") or g.get("labels"))][:60]
    if g.get("dwgboxes") or g.get("boxes"):
        view["boxes"] = [{"top": b.get("y1"), "bottom": b.get("y2")}
                         for b in (g.get("dwgboxes") or g.get("boxes"))][:30]
    if stu.get("error"):
        view["error"] = stu["error"]
    return view


# ----------------------------------------------------------------------
# Readings rows (UPGRADE-2026-11-12.md section 2)
# ----------------------------------------------------------------------
KEY_MAP = [  # (regex on symbol without exchange, market, key)
    (r"^BTCUSDT?(\.P)?$|^BTCUSD$|^XBTUSD$", "crypto", "btc_price"),
    (r"^ETHUSDT?(\.P)?$|^ETHUSD$", "crypto", "eth_price"),
    (r"^BTC\.D$", "crypto", "btc_dominance"),
    (r"^ES1!$|^ES[FGHJKMNQUVXZ]\d{2,4}$|^MES1!$", "us_stocks", "es_futures"),
    (r"^NQ1!$|^NQ[FGHJKMNQUVXZ]\d{2,4}$|^MNQ1!$", "us_stocks", "nq_futures"),
    (r"^VIX$", "us_stocks", "vix"),
    (r"^DXY$", "us_stocks", "dxy"),
    (r"^US10Y$", "us_stocks", "us10y"),
]
TYPE_MARKET = {"stock": "us_stocks", "fund": "us_stocks", "index": "us_stocks", "futures": "futures",
               "crypto": "crypto", "spot": "crypto", "forex": "fx", "cfd": "fx", "bond": "us_stocks"}


def slug(s):
    return re.sub(r"[^a-z0-9]+", "_", str(s).lower()).strip("_")


def readings_rows(snap):
    """One row per symbol last price, bid, ask, volume, change; study plots as extra rows."""
    rows = {}
    used = {}
    for sym, e in snap["symbols"].items():
        q = e.get("quote") or {}
        short = re.split(r"[@#]", sym.split(":", 1)[-1])[0]
        market, key = None, None
        for rx, mk, k in KEY_MAP:
            if re.search(rx, short, re.I):
                market, key = mk, k
                break
        typ = q.get("type") or next((c.get("type") for c in e.get("charts") or [] if c.get("type")), None)
        market = market or TYPE_MARKET.get(str(typ or "").lower(), "us_stocks")
        base = key or ("tv_" + slug(short))
        if base in used.setdefault(market, set()):
            base = "tv_" + slug(sym)
        used[market].add(base)
        flags = [q.get("delay")] + [c.get("delay") for c in e.get("charts") or []]
        delayed = True if any(x is True for x in flags) else (False if any(x is False for x in flags) else None)
        last = q.get("last")
        as_of = q.get("server_time") or q.get("recv_time")
        if last is None:
            for c in e.get("charts") or []:
                if c.get("bars"):
                    last, as_of = c["bars"][-1]["close"], c.get("server_time") or c.get("recv_time")
        unit = q.get("currency") or next((c.get("currency") for c in e.get("charts") or [] if c.get("currency")), "") or "price"
        src = "tradingview:%s" % sym
        out = rows.setdefault(market, [])

        def row(k, v, u=unit, ts=as_of):
            ok = v is not None and ts
            out.append({"key": k, "value": v if ok else None, "unit": u, "source": src,
                        "as_of": ts if ok else None, "status": "read" if ok else "unavailable",
                        "delayed": delayed})
        row(base, last)
        for f in ("bid", "ask", "volume", "change", "change_pct"):
            if q.get(f) is not None:
                row("%s_%s" % (base, f), q[f], {"volume": "contracts_or_shares", "change_pct": "pct"}.get(f, unit))
        for c in e.get("charts") or []:
            for sname, sv in (c.get("studies") or {}).items():
                sk = "%s_%s_%s" % (base, slug(c.get("timeframe")), slug(sname))
                sts = sv.get("server_time") or sv.get("recv_time")
                for pk, pv in (sv.get("plots") or {}).items():
                    if isinstance(pv, (int, float)) and abs(pv) < 1e30:
                        row("%s_%s" % (sk, pk), pv, unit, sts)
                for grp, lv in (sv.get("levels") or {}).items():
                    for lk, lval in lv.items():
                        row("%s_%s" % (sk, slug(lk)), lval, unit, sts)
    return rows


def rv20_from_bars(bars):
    """rv_20 (ann.) from daily closes; None when fewer than 21 bars."""
    import math
    closes = [b["close"] for b in bars if isinstance(b.get("close"), (int, float))]
    if len(closes) < 21:
        return None
    rets = [math.log(closes[i] / closes[i - 1]) for i in range(len(closes) - 20, len(closes))]
    mean = sum(rets) / len(rets)
    var = sum((r - mean) ** 2 for r in rets) / (len(rets) - 1)
    return round((var ** 0.5) * (252 ** 0.5), 6)


# ----------------------------------------------------------------------
# Live loop
# ----------------------------------------------------------------------
def atomic_write(path, obj):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False)
    os.replace(tmp, path)


def run(cdp_http, seconds, run_dir=None, capture_out=None, once=False):
    sessions, chart_sess, targets = attach_all(cdp_http)
    if not sessions:
        raise SystemExit("no debuggable targets on %s" % cdp_http)
    state = TVState()
    if chart_sess is not None:
        meta = read_chart_meta(chart_sess["cdp"])
        state.meta = meta if isinstance(meta, dict) else {}
    t0 = time.time()
    last_write = 0.0
    last_meta = time.time()
    state_path = os.path.join(run_dir, "tv-state.json") if run_dir else None
    tv_sockets = set()
    cap = open(capture_out, "w", encoding="utf-8") if capture_out else None
    try:
        while seconds <= 0 or time.time() - t0 < seconds:
            now = time.time()
            progressed = False
            for sess in sessions:
                try:
                    ev = sess["cdp"].recv_event(0.05)
                except WSClosed:
                    continue
                except Exception:
                    continue
                if not ev:
                    continue
                progressed = True
                meth = ev.get("method")
                if meth in ("Network.webSocketFrameReceived", "Network.webSocketFrameSent"):
                    prm = ev.get("params") or {}
                    raw = (prm.get("response") or {}).get("payloadData") or ""
                    if raw.startswith("~m~"):
                        tv_sockets.add((sess["kind"], prm.get("requestId")))
                        sent = meth.endswith("Sent")
                        state.on_frame(raw, now, sent=sent,
                                       target_kind=sess["kind"])
                        if cap:
                            cap.write(json.dumps({"dir": "sent" if sent else "recv",
                                                  "recv_time": round(now, 3),
                                                  "target": sess["kind"],
                                                  "payload": scrub_payload(raw)}) + "\n")
            if chart_sess is not None and now - last_meta >= 15.0:
                last_meta = now
                m2 = read_chart_meta(chart_sess["cdp"])
                if isinstance(m2, dict) and m2.get("charts"):
                    state.meta = m2
            if state_path and not once and now - last_write >= 1.0 and state.counts["frames"]:
                atomic_write(state_path, state.snapshot(now))
                last_write = now
            if not progressed and not sessions:
                break
        # final chart widget pull while sessions are still open
        # (symbol, resolution, last bars, study names via read-only evaluate)
        if chart_sess is not None:
            cs = read_chart_state(chart_sess["cdp"])
            if isinstance(cs, dict) and "error" not in cs:
                state.widget = cs
    finally:
        if cap:
            cap.close()
        for sess in sessions:
            try:
                sess["cdp"].send("Network.disable")
            except Exception:
                pass
            try:
                sess["ws"].close()
            except Exception:
                pass
    snap = state.snapshot()
    snap["meta_run"] = {"cdp": cdp_http, "seconds": seconds,
                        "targets": [{"type": s["kind"], "url": sanitize_url(s["url"])}
                                    for s in sessions],
                        "chart_target": sanitize_url(chart_sess["url"]) if chart_sess else None}
    snap["stats"]["tv_sockets"] = len(tv_sockets)
    if state_path and not once:
        atomic_write(state_path, snap)
    return state, snap


def probe_summary(snap):
    s = snap["stats"]
    syms = snap.get("symbols") or {}
    delayed = {}
    for sym, e in syms.items():
        q = e.get("quote") or {}
        flags = [q.get("delay")] + [c.get("delay") for c in e.get("charts") or []]
        if any(x is True for x in flags):
            delayed[sym] = True
        elif all(x is False for x in flags if x is not None):
            delayed[sym] = False
    return {"messages": s["messages"], "frames": s["frames"],
            "messages_per_s": s["messages_per_s"], "span_s": s["span_s"],
            "symbols_quoted": s["symbols_quoted"], "series": s["series"],
            "tv_sockets": s.get("tv_sockets"),
            "local_clock_skew_s": s.get("local_clock_skew_s"),
            "latency_ms_median": s.get("latency_ms_median"),
            "latency_ms_p95": s.get("latency_ms_p95"),
            "latency_samples": s.get("latency_samples"),
            "quote_age_ms_median": s.get("quote_age_ms_median"),
            "quote_age_ms_p95": s.get("quote_age_ms_p95"),
            "delayed_symbols": delayed,
            "chart": snap.get("chart"),
            "by_method": s.get("by_method")}


def load_fixture_state(path):
    """Replay a JSONL capture (dir/recv_time/payload lines) into a snapshot."""
    state = TVState()
    n = 0
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            raw = rec.get("payload") or ""
            if raw.startswith("~m~"):
                state.on_frame(raw, float(rec.get("recv_time") or time.time()),
                               sent=(rec.get("dir") == "sent"))
                n += 1
    return state, n


# ----------------------------------------------------------------------
# Selftest (offline)
# ----------------------------------------------------------------------
def selftest():
    checks = []

    def check(name, cond, detail=""):
        checks.append(bool(cond))
        print(("PASS" if cond else "FAIL"), name,
              ("- " + str(detail) if detail else ""))

    # ~m~ framing
    inner = json.dumps({"m": "qsd", "p": ["sess",
                            {"n": "BINANCE:BTCUSDT", "s": "ok",
                             "v": {"lp": 72450.5, "bid": 72450.0, "ask": 72451.0,
                                   "volume": 1234.0, "ch": 10.5, "chp": 0.01,
                                   "lp_time": 1763000000, "update_mode": "real-time"}}]})
    payload = encode_frame(inner) + "~m~5~m~~h~77"
    msgs = decode_frames(payload)
    check("~m~ frame decodes", len(msgs) == 2 and msgs[0]["m"] == "qsd")
    check("~h~ heartbeat preserved", msgs[1] == "~h~77")

    # allowlist guard
    refused = []
    for bad in ("Page.navigate", "Input.dispatchMouseEvent",
                "Network.setCookie", "Runtime.evaluateXXX",
                "Fetch.enable", "Browser.close", "Target.createTarget"):
        try:
            cdp_guard(bad, {})
            refused.append(bad)
        except RefusedCommand:
            pass
    check("allowlist refuses non-listed methods", not refused, ",".join(refused))
    ok = True
    for m, p in (("Target.getTargets", {}), ("Network.enable", {}),
                 ("Network.disable", {}),
                 ("Runtime.evaluate", {"expression": READ_EXPRESSIONS["chart_meta"],
                                       "returnByValue": True})):
        try:
            cdp_guard(m, p)
        except RefusedCommand as e:
            ok = False
            print("  refused allowed:", m, e)
    check("allowlist permits listed methods+read exprs", ok)
    try:
        cdp_guard("Runtime.evaluate",
                  {"expression": "document.cookie", "returnByValue": True})
        check("evaluate refuses unregistered expression", False)
    except RefusedCommand:
        check("evaluate refuses unregistered expression", True)

    # scrub
    dirty = {"m": "qsd", "p": ["s", {"n": "X:TEST", "s": "ok",
            "v": {"lp": 1.5, "session_id": "abc", "token": "t"}}]}
    clean = scrub_message(dirty)
    v = clean["p"][1]["v"]
    check("scrub strips secret keys", v.get("session_id") == "<removed>"
          and v.get("token") == "<removed>" and v.get("lp") == 1.5,
          json.dumps(v)[:120])
    auth = {"m": "set_auth_token", "p": ["secret-token-123"]}
    check("scrub removes auth message params",
          scrub_message(auth)["p"] == ["<removed>"])

    # state decode
    st = TVState()
    st.on_frame(payload, 1763000100.0)
    q = st.quotes.get("BINANCE:BTCUSDT") or {}
    check("qsd quote decoded", q.get("last") == 72450.5 and q.get("bid") == 72450.0,
          json.dumps({k: q.get(k) for k in ("last", "bid", "ask", "delay")})[:120])
    check("quote fields mapped", q.get("volume") == 1234.0 and q.get("change") == 10.5)

    # bars + study decode (timescale_update shape)
    du = {"m": "timescale_update", "p": ["cs1", {"s1": {"s": [
        {"v": [1763000000, 100, 101, 99, 100.5, 500]}]},
        "st1": {"st": [{"v": [1763000000, 42.0]}]}}], "t_ms": 1763000000500}
    st2 = TVState()
    st2.on_frame(encode_frame(json.dumps(du)), 1763000000.6)
    ser = st2.series.get(("cs1", "s1"), {})
    check("series bars decoded", len(ser.get("bars", {})) == 1
          and ser["bars"][1763000000][4] == 100.5)
    stu = st2.studies.get(("cs1", "st1"), {})
    check("study values decoded", stu.get("values", {}).get(1763000000) == [42.0])
    check("latency recorded", len(st2.latency_ms) == 1
          and abs(st2.latency_ms[0] - 100.0) < 50, st2.latency_ms[:2])

    # delay detection
    check("delayed update_mode detected",
          is_delayed("delayed_streaming_900", None) is True
          and delay_seconds("delayed_streaming_900") == 900)
    check("real-time not delayed", is_delayed("real-time", None) is False)
    sym_dl, dl = canon("CME_MINI_DL:NQ1!")
    check("_DL suffix marks delayed", dl is True and sym_dl == "CME_MINI:NQ1!")
    sym_ok, dl2 = canon("NASDAQ:AAPL")
    check("plain symbol not delayed", dl2 is False and sym_ok == "NASDAQ:AAPL")

    # norm_symbol quote-name variants
    check("norm_symbol json name", norm_symbol('={"symbol":"FX:EURUSD","currency-id":"USD"}')
          == "FX:EURUSD@USD")

    # session_bars daily keeps last 60
    bars = [{"time": 1763000000 + i * 86400, "open": 1, "high": 1, "low": 1,
             "close": 1, "volume": 1} for i in range(100)]
    check("session_bars daily last60", len(session_bars(bars, "D")) == 60)

    # rv_20
    closes = [100 + i * 0.1 + (i % 7) * 0.01 for i in range(30)]
    dbars = [{"close": c} for c in closes]
    check("rv_20 computed", isinstance(rv20_from_bars(dbars), float)
          and rv20_from_bars(dbars) > 0)
    check("rv_20 None when short", rv20_from_bars(dbars[:10]) is None)

    # readings rows shape
    snap = {"symbols": {"BINANCE:BTCUSDT": {"quote": {
        "last": 72450.5, "bid": 72450.0, "ask": 72451.0, "volume": 100,
        "change": 10.0, "change_pct": 0.01, "delay": False,
        "server_time": "2026-11-12T10:00:00.000Z",
        "recv_time": "2026-11-12T10:00:00.100Z"}, "charts": []}}}
    rr = readings_rows(snap)
    keys = [r["key"] for r in rr.get("crypto", [])]
    check("readings rows emitted", "btc_price" in keys and "btc_price_bid" in keys
          and "btc_price_ask" in keys, ",".join(keys[:6]))
    check("readings row shape", all({"key", "value", "unit", "source", "as_of", "status"}
                                    <= set(r) for r in rr.get("crypto", [])))

    # fixture replay
    fx = os.path.join(FIXTURE_DIR, "capture60.jsonl")
    if os.path.exists(fx):
        stf, nf = load_fixture_state(fx)
        check("fixture frames replayed", nf > 0, "%d frames" % nf)
        check("fixture quotes decoded", len(stf.quotes) > 0,
              "%d symbols" % len(stf.quotes))
        check("fixture messages counted", stf.counts["messages"] > 0,
              json.dumps(stf.counts["by_method"])[:160])
        snapf = stf.snapshot()
        check("fixture snapshot stats", snapf["stats"]["frames"] > 0
              and snapf["stats"]["messages"] > 0,
              "frames=%s messages=%s" % (snapf["stats"]["frames"],
                                         snapf["stats"]["messages"]))
    else:
        print("SKIP fixture capture60.jsonl not present")

    n_fail = sum(1 for c in checks if not c)
    print("RESULT: %s (%d/%d checks)" %
          ("PASS" if n_fail == 0 else "FAIL", len(checks) - n_fail, len(checks)))
    return 0 if n_fail == 0 else 1


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--cdp", default="http://127.0.0.1:9226")
    ap.add_argument("--run", default=None, help="run dir for tv-state.json")
    ap.add_argument("--seconds", type=float, default=60.0)
    ap.add_argument("--once", action="store_true",
                    help="emit section-2 readings rows after the capture")
    ap.add_argument("--capture", default=None,
                    help="save scrubbed JSONL frame capture (fixtures)")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()
    if args.selftest:
        return selftest()
    state, snap = run(args.cdp, args.seconds, run_dir=args.run,
                      capture_out=args.capture, once=args.once)
    if args.once:
        rows = readings_rows(snap)
        # rv_20 from daily widget bars when the chart is daily
        w = (snap.get("chart") or {}).get("widget") or {}
        res = str(w.get("resolution") or "").lower()
        wbars = w.get("bars") or []
        if res in ("d", "1d", "day", "1day"):
            rv = rv20_from_bars(wbars)
        else:
            rv = None
        if rv is not None:
            rows.setdefault("crypto", []).append({
                "key": "rv_20", "value": rv, "unit": "decimal_ann",
                "source": "tradingview:%s daily bars" % (w.get("symbol") or "chart"),
                "as_of": snap.get("generated_utc"), "status": "read"})
        else:
            rows.setdefault("crypto", []).append({
                "key": "rv_20", "value": None, "unit": "decimal_ann",
                "source": "tradingview:chart", "as_of": snap.get("generated_utc"),
                "status": "unavailable",
                "error": "chart resolution %r is not daily; no daily bars" % res})
        print(json.dumps({"readings": rows}, indent=1))
    else:
        print(json.dumps(probe_summary(snap), indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
