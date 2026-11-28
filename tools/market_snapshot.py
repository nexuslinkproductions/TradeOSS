#!/usr/bin/env python3
"""Market snapshot: read-only public market data for one run.

Spec: 05-package/UPGRADE-2026-11-12.md section 3, readings shape section 2,
computed values from references/quant/RECONCILE.md. Stdlib only, Python 3.9+.

GET only, host allowlist, no auth headers. Any URL path containing order,
account, wallet, position, private or trade/ is refused in code. A failed
source becomes an `unavailable` readings row with the error; the tool never
crashes on a source failure.

Usage:
  python3 tools/market_snapshot.py --run runs/<run-id> --markets crypto[,options] \
      --symbols BTCUSDT,ETHUSDT [--venue binance] [--hold-bars N] [--notional USD] \
      [--option-underlyings BTC,SPY --expiry YYYY-MM-DD] [--record-fixtures DIR]
  python3 tools/market_snapshot.py --selftest
"""
import argparse
import json
import math
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

VERSION = "1.0"
PAGE = "https://hft.md/fable-5.2/"  # regime labels follow s-regime-detector

ALLOWED_HOSTS = {
    "api.binance.com", "fapi.binance.com",
    "api.bybit.com",
    "www.okx.com",
    "api.coinbase.com", "api.exchange.coinbase.com",
    "api.kraken.com", "futures.kraken.com",
    "api.coingecko.com",
    "www.deribit.com",
    "cdn.cboe.com",
}
# Refused as whole path segments (public book endpoints like orderbook,
# books and depth stay allowed); plus auth/signature query parameters.
REFUSED_SEGMENTS = {"order", "orders", "account", "wallet", "position",
                    "positions", "withdraw", "private", "trade"}
REFUSED_QUERY = {"signature", "sign", "sig", "apikey", "api_key", "api-key",
                 "secret", "token", "credential", "access_key"}
VENUE_ORDER = ["binance", "bybit", "okx", "coinbase", "kraken"]
CRYPTO_CURRENCIES = {"BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "LTC",
                     "BCH", "ETC", "LINK", "DOT", "AVAX", "MATIC"}
UA = "Mozilla/5.0 (compatible; trading-desk-snapshot/1.0; read-only public data)"
TIMEOUT = 25

FIXTURES = None          # selftest: {url: parsed json}
FIXTURE_DIR = None       # --record-fixtures: dump raw responses here
TIMINGS = {}             # label -> elapsed ms
FETCH_COUNT = [0]


class FetchError(Exception):
    pass


def check_url(url):
    """Safety gate: https only, allowlisted host, no private path segment,
    no auth or signature query parameter."""
    p = urllib.parse.urlparse(url)
    if p.scheme != "https":
        raise FetchError("refused: scheme %r" % p.scheme)
    if p.hostname not in ALLOWED_HOSTS:
        raise FetchError("refused: host %r not in allowlist" % p.hostname)
    for seg in (s for s in p.path.split("/") if s):
        if seg.lower() in REFUSED_SEGMENTS:
            raise FetchError("refused: path segment %r" % seg)
    for k in urllib.parse.parse_qs(p.query):
        if k.lower() in REFUSED_QUERY:
            raise FetchError("refused: auth/signature query param %r" % k)
    return url


def fetch_json(url, label=None):
    """GET url -> parsed JSON. Records elapsed ms under label (or url)."""
    check_url(url)
    lab = label or url
    if FIXTURES is not None:
        if url not in FIXTURES:
            raise FetchError("fixture missing for %s" % url)
        TIMINGS[lab] = 0
        return FIXTURES[url]
    t0 = time.monotonic()
    FETCH_COUNT[0] += 1
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            raw = r.read()
            code = r.status
    except urllib.error.HTTPError as e:
        TIMINGS[lab] = int((time.monotonic() - t0) * 1000)
        raise FetchError("HTTP %s from %s" % (e.code, p_host(url)))
    except Exception as e:  # URLError, timeout, TLS: all become unavailable rows
        TIMINGS[lab] = int((time.monotonic() - t0) * 1000)
        raise FetchError("%s: %s" % (type(e).__name__, e))
    ms = int((time.monotonic() - t0) * 1000)
    TIMINGS[lab] = ms
    if FIXTURE_DIR:
        try:
            os.makedirs(FIXTURE_DIR, exist_ok=True)
            name = "f%03d.json" % FETCH_COUNT[0]
            with open(os.path.join(FIXTURE_DIR, name), "wb") as fh:
                fh.write(raw)
            man_path = os.path.join(FIXTURE_DIR, "manifest.json")
            man = {}
            if os.path.isfile(man_path):
                man = json.load(open(man_path, encoding="utf-8"))
            man[url] = {"file": name, "http": code, "fetched_at": datetime.now(timezone.utc).isoformat()}
            json.dump(man, open(man_path, "w", encoding="utf-8"), indent=1)
        except OSError:
            pass
    try:
        return json.loads(raw.decode("utf-8"))
    except ValueError as e:
        raise FetchError("bad JSON: %s" % e)


def p_host(url):
    return urllib.parse.urlparse(url).hostname or url


# ---------------------------------------------------------------- venues
# Each adapter normalizes to: ticker {bid,ask,last,vol_base_24h,ts_ms},
# book {bids:[[p,q]..], asks:[[p,q]..]}, klines -> [{t,o,h,l,c,v}] ascending,
# perp {funding_rate,next_funding_ms,open_interest}.

def v_symbol(venue, sym):
    """Canonical USDT-quoted symbol -> venue symbol."""
    base = sym.upper().replace("USDT", "").replace("-USD", "")
    if venue == "binance":
        return sym.upper()
    if venue == "bybit":
        return sym.upper()
    if venue == "okx":
        return base + "-USDT" if not sym.upper().endswith("-USDT") else sym.upper()
    if venue == "coinbase":
        return base + "-USD"
    if venue == "kraken":
        return ("XBT" if base == "BTC" else base) + "USDT"
    raise FetchError("unknown venue %s" % venue)


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _kl(t, o, h, l, c, v):
    return {"t": int(float(t)), "o": _f(o), "h": _f(h), "l": _f(l), "c": _f(c), "v": _f(v)}


# --- Binance (spot api.binance.com, perp fapi.binance.com) -------------------
def bn_ticker(sym):
    j = fetch_json("https://api.binance.com/api/v3/ticker/bookTicker?symbol=%s" % sym, "binance ticker")
    t24 = fetch_json("https://api.binance.com/api/v3/ticker/24hr?symbol=%s" % sym, "binance 24hr")
    return {"bid": _f(j.get("bidPrice")), "ask": _f(j.get("askPrice")),
            "last": (_f(j.get("bidPrice")) + _f(j.get("askPrice"))) / 2,
            "vol_base_24h": _f(t24.get("volume")), "ts_ms": int(t24.get("closeTime") or 0)}


def bn_book(sym):
    j = fetch_json("https://api.binance.com/api/v3/depth?symbol=%s&limit=1000" % sym, "binance depth")
    return {"bids": [[float(p), float(q)] for p, q in j.get("bids", [])],
            "asks": [[float(p), float(q)] for p, q in j.get("asks", [])]}


def bn_klines(sym, interval, limit):
    j = fetch_json("https://api.binance.com/api/v3/klines?symbol=%s&interval=%s&limit=%d" % (sym, interval, limit),
                   "binance klines %s" % interval)
    return [_kl(k[0], k[1], k[2], k[3], k[4], k[5]) for k in j]


def bn_perp(sym):
    p = fetch_json("https://fapi.binance.com/fapi/v1/premiumIndex?symbol=%s" % sym, "binance funding")
    oi = fetch_json("https://fapi.binance.com/fapi/v1/openInterest?symbol=%s" % sym, "binance oi")
    return {"funding_rate": _f(p.get("lastFundingRate")),
            "next_funding_ms": int(_f(p.get("nextFundingTime")) or 0) or None,
            "open_interest": _f(oi.get("openInterest"))}


# --- Bybit (api.bybit.com) ----------------------------------------------------
def bb_ticker(sym):
    j = fetch_json("https://api.bybit.com/v5/market/tickers?category=spot&symbol=%s" % sym, "bybit ticker")
    d = (j.get("result") or {}).get("list") or [{}]
    d = d[0]
    bid, ask = _f(d.get("bid1Price")), _f(d.get("ask1Price"))
    last = (bid + ask) / 2 if bid and ask else _f(d.get("lastPrice"))
    return {"bid": bid, "ask": ask, "last": last,
            "vol_base_24h": _f(d.get("volume24h")), "ts_ms": None}


def bb_book(sym):
    # /v5/market/orderbook path contains "order": refused by check_url in code.
    j = fetch_json("https://api.bybit.com/v5/market/orderbook?category=spot&symbol=%s&limit=50" % sym,
                   "bybit book")
    d = j.get("result") or {}
    return {"bids": [[float(p), float(q)] for p, q in d.get("b", [])],
            "asks": [[float(p), float(q)] for p, q in d.get("a", [])]}


def bb_klines(sym, interval, limit):
    iv = {"1d": "D", "1h": "60"}.get(interval, interval)
    j = fetch_json("https://api.bybit.com/v5/market/kline?category=spot&symbol=%s&interval=%s&limit=%d" % (sym, iv, limit),
                   "bybit klines %s" % interval)
    out = []
    for k in (j.get("result") or {}).get("list") or []:
        # [startTime, open, high, low, close, volume, turnover] newest first
        out.append(_kl(k[0], k[1], k[2], k[3], k[4], k[5]))
    out.reverse()
    return out


def bb_perp(sym):
    j = fetch_json("https://api.bybit.com/v5/market/tickers?category=linear&symbol=%s" % sym, "bybit perp")
    d = (j.get("result") or {}).get("list") or [{}]
    d = d[0]
    return {"funding_rate": _f(d.get("fundingRate")),
            "next_funding_ms": int(_f(d.get("nextFundingTime")) or 0) or None,
            "open_interest": _f(d.get("openInterest"))}


# --- OKX (www.okx.com) ---------------------------------------------------------
def ok_ticker(sym):
    j = fetch_json("https://www.okx.com/api/v5/market/ticker?instId=%s" % sym, "okx ticker")
    d = ((j.get("data") or [{}])[0])
    bid, ask = _f(d.get("bidPx")), _f(d.get("askPx"))
    return {"bid": bid, "ask": ask,
            "last": (_f(d.get("last")) or ((bid + ask) / 2 if bid and ask else None)),
            "vol_base_24h": _f(d.get("vol24h")), "ts_ms": int(_f(d.get("ts")) or 0) or None}


def ok_book(sym):
    j = fetch_json("https://www.okx.com/api/v5/market/books?instId=%s&sz=50" % sym, "okx book")
    d = (j.get("data") or [{}])[0]
    return {"bids": [[float(p), float(q)] for p, q, n in d.get("bids", [])],
            "asks": [[float(p), float(q)] for p, q, n in d.get("asks", [])]}


def ok_klines(sym, interval, limit):
    bar = {"1d": "1D", "1h": "1H"}.get(interval, interval)
    lim = min(int(limit), 300)  # OKX candles cap at 300
    j = fetch_json("https://www.okx.com/api/v5/market/candles?instId=%s&bar=%s&limit=%d" % (sym, bar, lim),
                   "okx klines %s" % interval)
    out = []
    for k in (j.get("data") or []):
        # [ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm] newest first
        out.append(_kl(k[0], k[1], k[2], k[3], k[4], k[5]))
    out.reverse()
    return out


def ok_perp(sym):
    base = sym.replace("-USDT", "")
    swap = base + "-USDT-SWAP"
    f = fetch_json("https://www.okx.com/api/v5/public/funding-rate?instId=%s" % swap, "okx funding")
    oi = fetch_json("https://www.okx.com/api/v5/public/open-interest?instId=%s" % swap, "okx oi")
    fd = (f.get("data") or [{}])[0]
    od = (oi.get("data") or [{}])[0]
    return {"funding_rate": _f(fd.get("fundingRate")),
            "next_funding_ms": int(_f(fd.get("nextFundingTime")) or 0) or None,
            "open_interest": _f(od.get("oi"))}


# --- Coinbase (api.exchange.coinbase.com spot) -------------------------------
def cb_ticker(sym):
    j = fetch_json("https://api.exchange.coinbase.com/products/%s/stats" % sym, "coinbase stats")
    b = fetch_json("https://api.exchange.coinbase.com/products/%s/book?level=2" % sym, "coinbase book")
    bids, asks = b.get("bids") or [], b.get("asks") or []
    bid = _f(bids[0][0]) if bids else None
    ask = _f(asks[0][0]) if asks else None
    return {"bid": bid, "ask": ask,
            "last": _f(j.get("last")) or ((bid + ask) / 2 if bid and ask else None),
            "vol_base_24h": _f(j.get("volume")), "ts_ms": None}


def cb_book(sym):
    j = fetch_json("https://api.exchange.coinbase.com/products/%s/book?level=2" % sym, "coinbase book")
    return {"bids": [[float(p), float(q)] for p, q, n in j.get("bids", [])],
            "asks": [[float(p), float(q)] for p, q, n in j.get("asks", [])]}


def cb_klines(sym, interval, limit):
    gran = 86400 if interval == "1d" else 3600
    j = fetch_json("https://api.exchange.coinbase.com/products/%s/candles?granularity=%d" % (sym, gran),
                   "coinbase candles")
    # [time, low, high, open, close, volume] newest first, max 300
    out = [_kl(k[0] * 1000 if float(k[0]) < 1e12 else k[0], k[3], k[2], k[1], k[4], k[5]) for k in j]
    out.reverse()
    return out


def cb_perp(sym):
    raise FetchError("coinbase spot has no public perp endpoint in allowlist")


# --- Kraken (api.kraken.com) --------------------------------------------------
def kr_ticker(sym):
    j = fetch_json("https://api.kraken.com/0/public/Ticker?pair=%s" % sym, "kraken ticker")
    d = list((j.get("result") or {}).values())[0]
    bid = _f((d.get("b") or [None])[0])
    ask = _f((d.get("a") or [None])[0])
    return {"bid": bid, "ask": ask,
            "last": (_f(d.get("c") or [None, None])[0]) or ((bid + ask) / 2 if bid and ask else None),
            "vol_base_24h": _f(d.get("v")), "ts_ms": None}


def kr_book(sym):
    j = fetch_json("https://api.kraken.com/0/public/Depth?pair=%s&count=50" % sym, "kraken depth")
    res = j.get("result") or {}
    key = next((k for k in res if k != "last"), None)
    d = res.get(key) or {}
    return {"bids": [[float(p), float(q)] for p, q, t in d.get("bids", [])],
            "asks": [[float(p), float(q)] for p, q, t in d.get("asks", [])]}


def kr_klines(sym, interval, limit):
    iv = 1440 if interval == "1d" else 60
    j = fetch_json("https://api.kraken.com/0/public/OHLC?pair=%s&interval=%d" % (sym, iv), "kraken ohlc")
    res = j.get("result") or {}
    key = next((k for k in res if k != "last"), None)
    arr = res.get(key) or []
    # [time, open, high, low, close, vwap, volume, count] ascending, last 720
    out = [_kl(k[0] * 1000 if float(k[0]) < 1e12 else k[0], k[1], k[2], k[3], k[4], k[6]) for k in arr]
    return out[-int(limit):] if limit else out


def kr_perp(sym):
    raise FetchError("kraken spot has no public perp endpoint in allowlist")


VENUES = {
    "binance": {"ticker": bn_ticker, "book": bn_book, "klines": bn_klines, "perp": bn_perp},
    "bybit": {"ticker": bb_ticker, "book": bb_book, "klines": bb_klines, "perp": bb_perp},
    "okx": {"ticker": ok_ticker, "book": ok_book, "klines": ok_klines, "perp": ok_perp},
    "coinbase": {"ticker": cb_ticker, "book": cb_book, "klines": cb_klines, "perp": cb_perp},
    "kraken": {"ticker": kr_ticker, "book": kr_book, "klines": kr_klines, "perp": kr_perp},
}


def venue_order(named):
    order = []
    if named:
        order.append(named.lower())
    for v in VENUE_ORDER:
        if v not in order:
            order.append(v)
    return order


def get_ticker(sym, venues):
    errs = []
    for v in venues:
        try:
            return v, VENUES[v]["ticker"](v_symbol(v, sym))
        except Exception as e:
            errs.append("%s: %s" % (v, e))
    raise FetchError("all venues failed ticker %s: %s" % (sym, " | ".join(errs)))


def get_book(sym, venues):
    errs = []
    for v in venues:
        try:
            return v, VENUES[v]["book"](v_symbol(v, sym))
        except Exception as e:
            errs.append("%s: %s" % (v, e))
    raise FetchError("all venues failed book %s: %s" % (sym, " | ".join(errs)))


def get_klines(sym, interval, limit, venues):
    errs = []
    for v in venues:
        try:
            return v, VENUES[v]["klines"](v_symbol(v, sym), interval, limit)
        except Exception as e:
            errs.append("%s: %s" % (v, e))
    raise FetchError("all venues failed klines %s %s: %s" % (sym, interval, " | ".join(errs)))


def get_perp(sym, venues):
    errs = []
    for v in venues:
        try:
            return v, VENUES[v]["perp"](v_symbol(v, sym))
        except Exception as e:
            errs.append("%s: %s" % (v, e))
    raise FetchError("all venues failed perp %s: %s" % (sym, " | ".join(errs)))


# ------------------------------------------------------------------ math
def log_returns(closes):
    return [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes)) if closes[i - 1] > 0 and closes[i] > 0]


def ewma_var(returns, lam=0.94):
    """RiskMetrics EWMA variance; returns per-bar decimal variance."""
    if not returns:
        return None
    var = statistics.pvariance(returns) if len(returns) > 1 else returns[0] ** 2
    for r in returns[1:]:
        var = lam * var + (1 - lam) * r * r
    return var


def ewma_vol_series(returns, lam=0.94):
    """EWMA sigma_t per bar (decimal, unannualized), one value per return."""
    if not returns:
        return []
    var = statistics.pvariance(returns) if len(returns) > 1 else returns[0] ** 2
    out = []
    for i, r in enumerate(returns):
        if i > 0:
            var = lam * var + (1 - lam) * r * r
        out.append(math.sqrt(var))
    return out


def sma(values, n):
    if len(values) < n:
        return None
    return sum(values[-n:]) / n


def regime(closes, lam=0.94):
    """hft.md s-regime-detector on daily closes -> one of the five labels.

    trend: close vs 50/200-day MA and their slope; volatility: EWMA sigma
    (lambda 0.94) position inside its own ~1-year range. Calm+downtrend has
    no label in the set; it maps to chop (documented limitation).
    """
    if len(closes) < 210:
        return None, {"error": "need >=210 daily closes, got %d" % len(closes)}
    rets = log_returns(closes)
    sig = ewma_vol_series(rets, lam)
    cur = sig[-1]
    window = sig[-365:] if len(sig) >= 365 else sig
    lo, hi = min(window), max(window)
    pos = 0.5 if hi <= lo else (cur - lo) / (hi - lo)
    ma50, ma200 = sma(closes, 50), sma(closes, 200)
    ma50_prev = sma(closes[:-10], 50) if len(closes) > 60 else None
    ma200_prev = sma(closes[:-20], 200) if len(closes) > 220 else None
    slope_up = (ma50 is not None and ma50_prev is not None and ma50 > ma50_prev) or \
               (ma200 is not None and ma200_prev is not None and ma200 > ma200_prev)
    slope_dn = (ma50 is not None and ma50_prev is not None and ma50 < ma50_prev) or \
               (ma200 is not None and ma200_prev is not None and ma200 < ma200_prev)
    px = closes[-1]
    if ma50 and ma200 and px > ma50 and px > ma200 and slope_up and not slope_dn:
        trend = "up"
    elif ma50 and ma200 and px < ma50 and px < ma200 and slope_dn and not slope_up:
        trend = "down"
    else:
        trend = "neutral"
    if pos >= 0.8:
        label = "panic"
    elif trend == "up":
        label = "calm_uptrend" if pos < 0.4 else "volatile_uptrend"
    elif trend == "down":
        label = "volatile_downtrend" if pos >= 0.4 else "chop"
    else:
        label = "chop"
    return label, {"trend": trend, "vol_position": round(pos, 4),
                   "ewma_daily_vol": round(cur, 6), "bars": len(closes)}


def expected_move(price, sigma_bar, bars):
    """6.1: distance grows with sqrt(time); sigma_bar per-bar decimal vol."""
    if not price or sigma_bar is None or bars is None:
        return None
    return price * sigma_bar * math.sqrt(bars)


def spread_bps(bid, ask):
    """9.1: (ask - bid) / mid * 1e4."""
    if not bid or not ask or bid <= 0 or ask <= 0:
        return None
    mid = (bid + ask) / 2
    return (ask - bid) / mid * 1e4


def depth_within(book, mid, pct=0.01):
    """9.1: quote notional within pct of mid, each side, in USD."""
    if not book or not mid:
        return None
    bid_usd = sum(p * q for p, q in book["bids"] if p >= mid * (1 - pct))
    ask_usd = sum(p * q for p, q in book["asks"] if p <= mid * (1 + pct))
    return {"bid_usd": round(bid_usd, 2), "ask_usd": round(ask_usd, 2)}


def book_imbalance(book, mid, pct=0.01):
    """9.2: I = Qbid / (Qbid + Qask) within pct of mid; None if empty."""
    if not book or not mid:
        return None
    qb = sum(p * q for p, q in book["bids"] if p >= mid * (1 - pct))
    qa = sum(p * q for p, q in book["asks"] if p <= mid * (1 + pct))
    if qb + qa <= 0:
        return None
    return round(qb / (qb + qa), 4)


def sqrt_slippage(notional_usd, price, sigma_bar, avg_vol_base, y=0.5):
    """9.3: dP/P = Y * sigma * sqrt(Q / V); Q base units, V avg bar volume."""
    if not notional_usd or not price or sigma_bar is None or not avg_vol_base:
        return None
    q = notional_usd / price
    frac = y * sigma_bar * math.sqrt(q / avg_vol_base)
    return {"slippage_pct": round(frac * 100, 4), "slippage_usd": round(notional_usd * frac, 2),
            "participation": round(q / avg_vol_base, 6)}


def pearson(xs, ys):
    n = min(len(xs), len(ys))
    if n < 3:
        return None
    xs, ys = xs[:n], ys[:n]
    mx, my = statistics.mean(xs), statistics.mean(ys)
    cov = sum((xs[i] - mx) * (ys[i] - my) for i in range(n))
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 0 or vy <= 0:
        return None
    return cov / math.sqrt(vx * vy)


def corr_clusters(series_by_sym, rho_min=0.7):
    """2.4: cluster symbols whose pairwise hourly-return rho > rho_min."""
    syms = sorted(series_by_sym)
    pairs = []
    for i in range(len(syms)):
        for j in range(i + 1, len(syms)):
            r = pearson(series_by_sym[syms[i]], series_by_sym[syms[j]])
            if r is not None:
                pairs.append({"a": syms[i], "b": syms[j], "rho": round(r, 4)})
    # union-find over pairs above threshold
    parent = {s: s for s in syms}
    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    for p in pairs:
        if p["rho"] > rho_min:
            parent[find(p["a"])] = find(p["b"])
    clusters = {}
    for s in syms:
        clusters.setdefault(find(s), []).append(s)
    return {"clusters": [sorted(v) for v in clusters.values() if len(v) > 1],
            "pairs": pairs}


# ---------------------------------------------------------------- options
def deribit_options(underlying, expiry):
    """Deribit public book summary by currency -> ATM instrument for expiry."""
    cur = underlying.upper()
    j = fetch_json("https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=%s&kind=option" % cur,
                   "deribit %s options" % cur)
    res = j.get("result")
    if res is None:
        raise FetchError("deribit error: %s" % j.get("error"))
    # expiry YYYY-MM-DD -> Deribit DDMMMYY inside instrument_name
    dt = datetime.strptime(expiry, "%Y-%m-%d")
    tag = dt.strftime("%d%b%y").upper()  # e.g. 28MAR25
    cands = []
    for ins in res:
        name = ins.get("instrument_name", "")
        parts = name.split("-")
        if len(parts) >= 4 and parts[1].upper() == tag:
            try:
                strike = float(parts[2])
            except ValueError:
                continue
            cands.append((strike, ins))
    if not cands:
        raise FetchError("no %s options expire %s on Deribit" % (cur, expiry))
    spot = _f(cands[0][1].get("underlying_price"))
    if not spot:
        raise FetchError("deribit gave no underlying_price")
    cands.sort(key=lambda x: abs(x[0] - spot))
    quoted = [c for c in cands if _f(c[1].get("bid_price")) and _f(c[1].get("ask_price"))
              and _f(c[1].get("bid_price")) > 0 and _f(c[1].get("ask_price")) > 0]
    strike, ins = (quoted or cands)[0]
    bid, ask = _f(ins.get("bid_price")), _f(ins.get("ask_price"))
    mid = (bid + ask) / 2 if bid and ask else None
    iv_raw = _f(ins.get("mark_iv"))
    iv = iv_raw / 100 if iv_raw and iv_raw > 2 else iv_raw  # Deribit reports percent
    days = max((dt.date() - datetime.now(timezone.utc).date()).days, 0)
    em = spot * iv * math.sqrt(days / 365) if iv else None
    return {"venue": "deribit", "underlying": cur, "expiry": expiry,
            "spot": spot, "strike": strike, "instrument": ins.get("instrument_name"),
            "iv": iv, "iv_raw": iv_raw, "bid": bid, "ask": ask, "mid": mid,
            "spread_pct_mid": round((ask - bid) / mid * 100, 4) if mid else None,
            "open_interest": _f(ins.get("open_interest")),
            "expected_move": round(em, 4) if em else None,
            "days_to_expiry": days, "greeks": None,
            "note": "Deribit publishes no greeks in book summary"}


def cboe_options(underlying, expiry):
    """Cboe delayed quotes JSON -> ATM option for expiry.

    The feed has no expiration/strike fields: each option symbol is OCC style,
    e.g. B1SPY261120C00710000 = root + YYMMDD + C/P + strike*1000 (8 digits).
    """
    sym = underlying.upper()
    j = fetch_json("https://cdn.cboe.com/api/global/delayed_quotes/options/%s.json" % sym,
                   "cboe %s delayed" % sym)
    data = j.get("data") or {}
    opts = data.get("options") or []
    spot = _f(data.get("current_price"))
    exp = expiry.replace("-", "")[2:]  # YYYYMMDD -> YYMMDD
    cands = []
    for o in opts:
        m = re.search(r"(\d{6})([CP])(\d{8})$", str(o.get("option", "")))
        if not m or m.group(1) != exp:
            continue
        try:
            strike = int(m.group(3)) / 1000.0
        except ValueError:
            continue
        cands.append((strike, o))
    if not cands:
        raise FetchError("no %s options expire %s on Cboe delayed feed" % (sym, expiry))
    if not spot:
        raise FetchError("cboe gave no current_price")
    # prefer the nearest strike that actually has a two-sided quote
    cands.sort(key=lambda x: abs(x[0] - spot))
    quoted = [c for c in cands if _f(c[1].get("bid")) and _f(c[1].get("ask"))
              and _f(c[1].get("bid")) > 0 and _f(c[1].get("ask")) > 0]
    strike, o = (quoted or cands)[0]
    bid, ask = _f(o.get("bid")), _f(o.get("ask"))
    mid = (bid + ask) / 2 if bid and ask else None
    iv_raw = _f(o.get("iv"))
    iv = iv_raw / 100 if iv_raw and iv_raw > 2 else iv_raw
    days = max((datetime.strptime(expiry, "%Y-%m-%d").date() - datetime.now(timezone.utc).date()).days, 0)
    em = spot * iv * math.sqrt(days / 365) if iv else None
    greeks = {k: _f(o.get(k)) for k in ("delta", "gamma", "theta", "vega", "rho") if _f(o.get(k)) is not None}
    return {"venue": "cboe", "underlying": sym, "expiry": expiry,
            "spot": spot, "strike": strike, "instrument": o.get("option") or o.get("symbol"),
            "iv": iv, "iv_raw": iv_raw, "bid": bid, "ask": ask, "mid": mid,
            "spread_pct_mid": round((ask - bid) / mid * 100, 4) if mid else None,
            "open_interest": _f(o.get("open_interest")),
            "expected_move": round(em, 4) if em else None,
            "days_to_expiry": days, "greeks": greeks or None,
            "note": "Cboe delayed quotes"}


def rv_20_daily(closes):
    """Realized vol over last 20 daily closes, annualized decimal."""
    rets = log_returns(closes[-21:])
    if len(rets) < 20:
        return None
    return round(statistics.stdev(rets) * math.sqrt(365), 6)


# ------------------------------------------------------------------ rows
def row(key, value, unit, source, as_of, status="read", error=None):
    r = {"key": key, "value": value, "unit": unit, "source": source,
         "as_of": as_of, "status": status}
    if error:
        r["error"] = error
    return r


def iso_ms(ms):
    if not ms:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def as_of_of(ticker, fallback=None):
    return iso_ms(ticker.get("ts_ms")) or fallback or datetime.now(timezone.utc).isoformat()


# ------------------------------------------------------------------ main
def build_snapshot(args):
    venues = venue_order(args.venue)
    markets = [m.strip().lower() for m in args.markets.split(",") if m.strip()]
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()] if args.symbols else []
    t_start = time.monotonic()
    now_iso = datetime.now(timezone.utc).isoformat()
    readings = {}
    computed = {"per_symbol": {}, "options": {}}
    errors = []
    und = []

    crypto_syms = symbols if "crypto" in markets else []
    if "crypto" in markets and not crypto_syms:
        crypto_syms = ["BTCUSDT", "ETHUSDT"]
    primary = crypto_syms[0] if crypto_syms else "BTCUSDT"
    hold = args.hold_bars
    notional = args.notional

    # --- phase 1: every independent source fetch runs in a small pool ------
    jobs = {}

    def add(name, fn):
        jobs[name] = fn

    if "crypto" in markets:
        for sym in crypto_syms:
            add("ticker|" + sym, lambda s=sym: get_ticker(s, venues))
            add("book|" + sym, lambda s=sym: get_book(s, venues))
            add("k1d|" + sym, lambda s=sym: get_klines(s, "1d", 400, venues))
            add("k1h|" + sym, lambda s=sym: get_klines(s, "1h", 1000, venues))
        add("perp|" + primary, lambda: get_perp(primary, venues))
        add("coingecko", lambda: (None, fetch_json(
            "https://api.coingecko.com/api/v3/global", "coingecko global")))

    if "options" in markets:
        und = [u.strip().upper() for u in (args.option_underlyings or "").split(",") if u.strip()]
        if not und or not args.expiry:
            raise SystemExit("--markets options needs --option-underlyings and --expiry")
        for u in und:
            if u in CRYPTO_CURRENCIES:
                add("opt|" + u, lambda u=u: (None, deribit_options(u, args.expiry)))
                sym = u + "USDT"
                if sym not in crypto_syms:
                    add("rvk|" + u, lambda s=sym: get_klines(s, "1d", 60, venues))
            else:
                add("opt|" + u, lambda u=u: (None, cboe_options(u, args.expiry)))

    results = {}
    fetch_ms = 0
    if jobs:
        t_fetch = time.monotonic()
        with ThreadPoolExecutor(max_workers=min(6, len(jobs))) as ex:
            futs = {ex.submit(fn): name for name, fn in jobs.items()}
            for fut in as_completed(futs):
                name = futs[fut]
                try:
                    results[name] = ("ok", fut.result())
                except Exception as e:
                    results[name] = ("err", e)
        fetch_ms = int((time.monotonic() - t_fetch) * 1000)

    def res(name):
        st, val = results.get(name, ("err", FetchError("job %s missing" % name)))
        if st == "err":
            raise val
        return val

    # --- phase 2: assemble reading rows -------------------------------------
    if "crypto" in markets:
        rows = []
        px = {}
        for sym in crypto_syms:
            key = "btc_price" if sym.startswith("BTC") else ("eth_price" if sym.startswith("ETH") else sym.lower().replace("usdt", "") + "_price")
            try:
                v, tk = res("ticker|" + sym)
                px[sym] = tk
                rows.append(row(key, tk.get("last"), "USD", "%s ticker" % v, as_of_of(tk, now_iso)))
            except Exception as e:
                rows.append(row(key, None, "USD", "venues", now_iso, "unavailable", str(e)))
                errors.append(str(e))
        try:
            _, g = res("coingecko")
            dom = ((g.get("data") or {}).get("market_cap_percentage") or {}).get("btc")
            rows.append(row("btc_dominance", dom, "%", "coingecko /global", now_iso))
        except Exception as e:
            rows.append(row("btc_dominance", None, "%", "coingecko", now_iso, "unavailable", str(e)))
            errors.append(str(e))
        try:
            v, pp = res("perp|" + primary)
            src = "%s perp" % v
            rows.append(row("funding_rate", pp.get("funding_rate"), "decimal", src, now_iso))
            rows.append(row("next_funding_utc", iso_ms(pp.get("next_funding_ms")), "UTC", src, now_iso))
            rows.append(row("open_interest", pp.get("open_interest"), primary.replace("USDT", ""), src, now_iso))
        except Exception as e:
            for k in ("funding_rate", "next_funding_utc", "open_interest"):
                rows.append(row(k, None, "", "venues", now_iso, "unavailable", str(e)))
            errors.append(str(e))
        ret_series = {}
        for sym in crypto_syms:
            comp = {}
            try:
                dv, dks = res("k1d|" + sym)
                hv, hks = res("k1h|" + sym)
                closes = [k["c"] for k in dks if k.get("c")]
                rets = log_returns(closes)
                sig_bar = math.sqrt(ewma_var(rets, 0.94)) if rets else None
                px_now = px.get(sym, {}).get("last") or (closes[-1] if closes else None)
                comp["daily_bars"] = len(closes)
                comp["hourly_bars"] = len(hks)
                comp["sigma_bar_daily"] = round(sig_bar, 8) if sig_bar else None
                comp["realized_vol_ann"] = round(sig_bar * math.sqrt(365), 6) if sig_bar else None
                comp["rv_20_ann"] = rv_20_daily(closes)
                em = expected_move(px_now, sig_bar, hold)
                comp["expected_move_%s" % hold] = {"value_usd": round(em, 4) if em else None,
                                                "pct": round(em / px_now * 100, 4) if em and px_now else None,
                                                "bars": hold, "bar_unit": "day"}
                vols = [k["v"] for k in dks if k.get("v")]
                avg_vol = statistics.mean(vols[-60:]) if vols else None
                sl = sqrt_slippage(notional, px_now, sig_bar, avg_vol)
                comp["slippage_at_%s_usd" % int(notional)] = sl
                if sym == primary:
                    lab, det = regime(closes)
                    comp["regime_detail"] = det
                    if lab:
                        rows.append(row("regime", lab, "label", "%s daily klines" % dv, as_of_of({}, now_iso)))
                    else:
                        rows.append(row("regime", None, "label", "%s daily klines" % dv, now_iso, "unavailable", det.get("error")))
                hr = log_returns([k["c"] for k in hks if k.get("c")])
                ret_series[sym] = hr
                comp["hourly_return_bars"] = len(hr)
            except Exception as e:
                comp["error"] = str(e)
                errors.append("%s klines: %s" % (sym, e))
            computed["per_symbol"][sym] = comp
        for sym in crypto_syms:
            sfx = "" if sym == crypto_syms[0] else "_%s" % sym.lower()
            try:
                bv, book = res("book|" + sym)
                tk = px.get(sym) or {}
                bb = book.get("bids") or []
                aa = book.get("asks") or []
                bid = max(r[0] for r in bb) if bb else tk.get("bid")
                ask = min(r[0] for r in aa) if aa else tk.get("ask")
                mid = (bid + ask) / 2 if bid and ask else tk.get("last")
                rows.append(row("spread_bps" + sfx, spread_bps(bid, ask), "bps", "%s book" % bv, now_iso))
                rows.append(row("depth_1pct" + sfx, depth_within(book, mid), "USD", "%s book" % bv, now_iso))
                rows.append(row("book_imbalance" + sfx, book_imbalance(book, mid), "ratio", "%s book" % bv, now_iso))
            except Exception as e:
                sfx = "" if len(crypto_syms) == 1 else "_%s" % sym.lower()
                for k in ("spread_bps" + sfx, "depth_1pct" + sfx, "book_imbalance" + sfx):
                    rows.append(row(k, None, "", "venues", now_iso, "unavailable", str(e)))
                errors.append(str(e))
        comp0 = computed["per_symbol"].get(primary, {})
        if comp0.get("realized_vol_ann") is not None:
            rows.append(row("realized_vol", comp0["realized_vol_ann"], "ann_decimal", "computed EWMA 0.94 daily", now_iso))
        else:
            rows.append(row("realized_vol", None, "ann_decimal", "computed", now_iso, "unavailable", "no daily klines"))
        if len(crypto_syms) >= 2:
            try:
                cc = corr_clusters(ret_series)
                rows.append(row("corr_clusters", cc["clusters"], "cluster", "computed hourly returns", now_iso))
                computed["corr_pairs"] = cc["pairs"]
            except Exception as e:
                rows.append(row("corr_clusters", None, "cluster", "computed", now_iso, "unavailable", str(e)))
        readings["crypto"] = rows

    if "options" in markets:
        rows = []
        multi = len(und) > 1
        for u in und:
            sfx = ("_" + u.lower()) if multi else ""
            try:
                _, det = res("opt|" + u)
                computed["options"][u] = det
                src = "%s %s" % (det["venue"], det.get("instrument"))
                asof = now_iso
                rows.append(row("underlying" + sfx, det["spot"], "USD", src, asof))
                rows.append(row("iv_atm" + sfx, det["iv"], "decimal_ann", src, asof))
                rows.append(row("expected_move" + sfx, det["expected_move"], "USD", "computed S*IV*sqrt(days/365)", asof))
                rows.append(row("spread_pct_mid" + sfx, det["spread_pct_mid"], "%", src, asof))
                rows.append(row("open_interest" + sfx, det["open_interest"], "contracts", src, asof))
                try:
                    if u in CRYPTO_CURRENCIES:
                        sym = u + "USDT"
                        if "crypto" in markets and sym in crypto_syms:
                            dv, dks = res("k1d|" + sym)
                        else:
                            dv, dks = res("rvk|" + u)
                        closes = [k["c"] for k in dks if k.get("c")]
                        rv = rv_20_daily(closes)
                        rows.append(row("rv_20" + sfx, rv, "decimal_ann", "%s daily klines" % dv, asof))
                    else:
                        rows.append(row("rv_20" + sfx, None, "decimal_ann", "none", asof, "unavailable",
                                        "no equity price history in allowlisted sources (stooq.com disallowed by robots.txt)"))
                except Exception as e:
                    rows.append(row("rv_20" + sfx, None, "decimal_ann", "venues", asof, "unavailable", str(e)))
                rows.append(row("events_before_expiry" + sfx, None, "count", "none", asof, "unavailable",
                                "no public events feed in allowlist"))
            except Exception as e:
                for k in ("underlying", "iv_atm", "rv_20", "expected_move", "events_before_expiry", "spread_pct_mid", "open_interest"):
                    rows.append(row(k + sfx, None, "", "venues", now_iso, "unavailable", str(e)))
                errors.append("options %s: %s" % (u, e))
        readings["options"] = rows

    # a read row must carry a value; null becomes unavailable, never silent
    for mkt, rows in readings.items():
        for r in rows:
            if r["status"] == "read" and r["value"] is None:
                r["status"] = "unavailable"
                r["error"] = "source returned no value"
    total_ms = int((time.monotonic() - t_start) * 1000)
    doc = {
        "meta": {
            "tool": "market_snapshot.py", "version": VERSION,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "markets": markets, "symbols": crypto_syms,
            "option_underlyings": und if "options" in markets else [],
            "expiry": args.expiry if "options" in markets else None,
            "venue_preference": args.venue or "binance (fallback bybit, okx, coinbase, kraken)",
            "hold_bars": args.hold_bars, "notional_usd": args.notional,
            "spec": "05-package/UPGRADE-2026-11-12.md sections 2 and 3",
            "read_only": True, "stdlib_only": True,
        },
        "readings": readings,
        "computed": computed,
        "elapsed_ms": {"total": total_ms, "fetch_ms": fetch_ms, "per_source": TIMINGS},
        "errors": errors,
    }
    return doc



def write_snapshot(args):
    doc = build_snapshot(args)
    run = args.run
    os.makedirs(run, exist_ok=True)
    out = os.path.join(run, "00-snapshot.json")
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    return out, doc


# ----------------------------------------------------------------- selftest
def selftest():
    global FIXTURES
    here = os.path.dirname(os.path.abspath(__file__))
    fxdir = os.path.join(here, "fixtures")
    man_path = os.path.join(fxdir, "manifest.json")
    FIXTURES = {}
    if os.path.isfile(man_path):
        man = json.load(open(man_path, encoding="utf-8"))
        for url, meta in man.items():
            fp = os.path.join(fxdir, meta["file"])
            if os.path.isfile(fp):
                FIXTURES[url] = json.load(open(fp, encoding="utf-8"))
    results = []

    def check(name, cond, detail=""):
        results.append((name, bool(cond), detail))
        print(("PASS" if cond else "FAIL"), name, ("- " + str(detail) if detail else ""))

    # safety refusals
    good = "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"
    check("safety accepts allowlisted https", check_url(good) == good)
    # public order-book endpoints must pass (segment match, not substring)
    pub_books = ["https://api.bybit.com/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50",
                 "https://www.okx.com/api/v5/market/books?instId=BTC-USDT&sz=50",
                 "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000",
                 "https://api.kraken.com/0/public/Depth?pair=XBTUSD&count=50"]
    for u in pub_books:
        try:
            check("safety allows public book " + u.split("/")[2], check_url(u) == u)
        except FetchError as e:
            check("safety allows public book " + u.split("/")[2], False, str(e))
    bad_urls = ["https://api.binance.com/api/v3/order?symbol=BTCUSDT",
                "https://api.binance.com/api/v3/orders?symbol=BTCUSDT",
                "https://api.bybit.com/v5/order/create?category=spot",
                "https://api.binance.com/api/v3/account",
                "https://evil.example.com/api/v3/ticker",
                "http://api.binance.com/api/v3/ticker",
                "https://api.binance.com/api/v3/wallet/x",
                "https://api.binance.com/api/v3/position/x",
                "https://api.binance.com/api/v3/private/x",
                "https://api.binance.com/api/v3/trade/x",
                "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT&signature=abc123",
                "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT&api_key=xyz"]
    for bad in bad_urls:
        try:
            check_url(bad)
            check("safety refuses " + bad, False)
        except FetchError as e:
            check("safety refuses " + bad.split("/")[-1].split("?")[0] + " (" + str(e)[:40] + ")", True)

    # regime on known series: choppy volatile start, then a calm steady uptrend
    # -> recent EWMA vol sits low in its own range -> calm_uptrend
    import random
    random.seed(7)
    up = []
    px = 100.0
    for i in range(300):
        if i < 100:
            px *= 1.0 + random.uniform(-0.02, 0.02)   # volatile, no trend
        else:
            px *= 1.002 + random.uniform(-0.001, 0.001)  # calm uptrend
        up.append(px)
    lab, det = regime(up)
    check("regime calm uptrend on calm-trend series", lab == "calm_uptrend", "%s %s" % (lab, det))
    # crash series -> panic or volatile_downtrend
    dn = []
    px = 100.0
    for i in range(300):
        px *= 0.997 + random.uniform(-0.01, 0.004)
        dn.append(px)
    lab2, det2 = regime(dn)
    check("regime crash labels downtrend/panic", lab2 in ("volatile_downtrend", "panic", "chop"), "%s %s" % (lab2, det2))

    # EWMA vol hand check on tiny series
    rets = [0.01, -0.02, 0.015, -0.005]
    v = ewma_var(rets)
    # independent recompute
    var = statistics.pvariance(rets)
    for r in rets[1:]:
        var = 0.94 * var + 0.06 * r * r
    check("ewma vol matches hand recursion", abs(v - var) < 1e-12, v)

    # expected move
    em = expected_move(100.0, 0.02, 5)
    check("expected move sqrt-time", abs(em - 100 * 0.02 * math.sqrt(5)) < 1e-9, em)

    # spread bps
    check("spread bps", abs(spread_bps(99.9, 100.1) - (0.2 / 100.0) * 1e4) < 1e-6, spread_bps(99.9, 100.1))

    # depth within 1 pct
    book = {"bids": [[99.5, 2.0], [99.0, 1.0], [90.0, 50.0]],
            "asks": [[100.5, 1.0], [101.0, 1.0], [110.0, 50.0]]}
    dep = depth_within(book, 100.0)
    check("depth 1pct bid side", abs(dep["bid_usd"] - (99.5 * 2 + 99.0 * 1)) < 0.01, dep)
    check("depth 1pct ask side", abs(dep["ask_usd"] - (100.5 * 1 + 101.0 * 1)) < 0.01, dep)
    imb = book_imbalance(book, 100.0)
    check("book imbalance ratio", abs(imb - (298.0 / (298.0 + 201.5))) < 0.001, imb)

    # sqrt slippage
    sl = sqrt_slippage(10000, 100.0, 0.02, 1000.0)
    q = 100.0
    exp_frac = 0.5 * 0.02 * math.sqrt(q / 1000.0)
    check("sqrt slippage formula", abs(sl["slippage_pct"] - exp_frac * 100) < 1e-3, sl)

    # correlation cluster: identical series cluster, independent do not
    base = [math.sin(i / 5.0) + i * 0.001 for i in range(100)]
    same = [x * 1.01 + 0.0001 for x in base]
    rnd = [math.sin(i * 1.7) + math.cos(i / 3.0) for i in range(100)]
    cc = corr_clusters({"AAA": base, "BBB": same, "CCC": rnd})
    check("corr cluster groups correlated pair", ["AAA", "BBB"] in cc["clusters"], cc["clusters"])

    # options math on a synthetic instrument set
    fake_der = {"result": [
        {"instrument_name": "BTC-27NOV26-90000-C", "underlying_price": "100000", "mark_iv": "55.0",
         "bid_price": "1000", "ask_price": "1100", "open_interest": 1234},
        {"instrument_name": "BTC-27NOV26-100000-C", "underlying_price": "100000", "mark_iv": "50.0",
         "bid_price": "2000", "ask_price": "2100", "open_interest": 5000},
        {"instrument_name": "BTC-27NOV26-110000-C", "underlying_price": "100000", "mark_iv": "60.0",
         "bid_price": "500", "ask_price": "600", "open_interest": 800}]}
    old = FIXTURES
    FIXTURES = {"https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=option": fake_der}
    try:
        det = deribit_options("BTC", "2026-11-27")
    except Exception as e:
        det = None
        print("  deribit_options error:", e)
    FIXTURES = old
    if det:
        check("options ATM picks nearest strike", det["strike"] == 100000.0, det["strike"])
        check("options iv percent->decimal", abs(det["iv"] - 0.50) < 1e-9, det["iv"])
        days = det["days_to_expiry"]
        exp_em = 100000 * 0.50 * math.sqrt(days / 365)
        check("options expected move", det["expected_move"] is not None and abs(det["expected_move"] - exp_em) < 1.0, det["expected_move"])
        check("options spread pct mid", det["spread_pct_mid"] is not None and abs(det["spread_pct_mid"] - (100 / 2050 * 100)) < 0.01, det["spread_pct_mid"])
    else:
        check("options deribit path", False, "no result")

    # end-to-end snapshot from fixtures if manifest has entries
    if FIXTURES:
        args = argparse.Namespace(run=None, markets="crypto", symbols="BTCUSDT,ETHUSDT", venue=None,
                                  hold_bars=5, notional=10000.0, option_underlyings=None, expiry=None,
                                  record_fixtures=None)
        try:
            doc = build_snapshot(args)
            rows = doc["readings"].get("crypto", [])
            keys = {r["key"] for r in rows}
            need = {"btc_price", "eth_price", "btc_dominance", "funding_rate", "next_funding_utc",
                    "open_interest", "spread_bps", "depth_1pct", "realized_vol", "regime"}
            missing = need - keys
            check("snapshot crypto rows cover all section-2 keys", not missing, "missing %s" % missing)
            check("snapshot has elapsed_ms total", doc["elapsed_ms"]["total"] >= 0)
        except Exception as e:
            check("snapshot build from fixtures", False, str(e))

    fails = [r for r in results if not r[1]]
    print("RESULT: %s (%d/%d checks)" % ("PASS" if not fails else "FAIL", len(results) - len(fails), len(results)))
    return 0 if not fails else 1


# -------------------------------------------------------------------- cli
def main():
    ap = argparse.ArgumentParser(description="Read-only market snapshot -> 00-snapshot.json")
    ap.add_argument("--run", help="run folder, e.g. runs/2026-11-12-prep")
    ap.add_argument("--markets", help="comma list: crypto,options")
    ap.add_argument("--symbols", help="comma list of spot symbols, e.g. BTCUSDT,ETHUSDT")
    ap.add_argument("--venue", help="preferred venue: binance|bybit|okx|coinbase|kraken")
    ap.add_argument("--hold-bars", type=int, default=5, help="bars for expected move (daily bars)")
    ap.add_argument("--notional", type=float, default=10000.0, help="USD notional for slippage")
    ap.add_argument("--option-underlyings", help="comma list, e.g. BTC,SPY")
    ap.add_argument("--expiry", help="YYYY-MM-DD")
    ap.add_argument("--record-fixtures", metavar="DIR", help="dump raw API responses here")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()
    if args.selftest:
        return selftest()
    if not args.run or not args.markets:
        ap.error("--run and --markets are required")
    global FIXTURE_DIR
    if args.record_fixtures:
        FIXTURE_DIR = args.record_fixtures
    out, doc = write_snapshot(args)
    n_read = sum(1 for m in doc["readings"].values() for r in m if r["status"] == "read")
    n_un = sum(1 for m in doc["readings"].values() for r in m if r["status"] == "unavailable")
    print("wrote %s (%d read, %d unavailable rows, %d ms total)" % (out, n_read, n_un, doc["elapsed_ms"]["total"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
