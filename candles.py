"""Candle sources with automatic failover (replaces the Binance-only fetch).

Every source is normalised to rows of (open_time_sec, open, high, low, close). fetch() tries the sources in order, remembers the
last one that worked (tried first next time) and puts an unreachable source on a short cooldown so a dead site
does not slow down every request. A source that only lacks one coin just skips that coin.
All endpoints are public: no API key needed.

Order can be changed without touching the code: set the CANDLE_SOURCES environment variable, e.g.
    CANDLE_SOURCES=nobitex,wallex,binance
"""
import math
import os
import threading
import time

import requests

COOLDOWN_SECONDS = 90  # an unreachable source is skipped for this long
TIMEOUT = (3.5, 6)  # connect, read
MAX_DEVIATION = 0.10  # candle vs live price: more than 10% apart = wrong market, try the next source
HEADERS = {'User-Agent': 'Mozilla/5.0 (compatible; papertrader)', 'Accept': 'application/json'}


class NoData(Exception):
    """The source answered but has nothing usable for this coin (not listed, too few candles, ...)."""


def _json(url, params):
    r = requests.get(url, params=params, timeout=TIMEOUT, headers=HEADERS)
    if r.status_code in (400, 404):
        raise NoData(f'HTTP {r.status_code}')
    r.raise_for_status()
    return r.json()


# interval labels used by the app -> minutes
MINUTES = {'1m': 1, '5m': 5, '15m': 15, '1h': 60, '4h': 240, '1d': 1440, '1w': 10080, '1M': 43200}


def _label(table, iv):
    if iv not in MINUTES:
        raise NoData('interval')
    label = table.get(iv, iv)
    if label is None:
        raise NoData('interval')
    return label


def _ohlc(o, h, l, c, t):
    return (float(t), float(o), float(h), float(l), float(c))


def _binance_like(hosts, table):
    def fetch(base, iv, limit):
        label, error = _label(table, iv), None
        for host in hosts:
            try:
                rows = _json(host, {'symbol': base + 'USDT', 'interval': label, 'limit': limit})
                return [_ohlc(r[1], r[2], r[3], r[4], float(r[0]) / 1000.0) for r in rows]
            except NoData:
                raise
            except Exception as e:
                error = e
        raise error
    return fetch


_UDF = {'1m': '1', '5m': '5', '15m': '15', '1h': '60', '4h': '240', '1d': 'D', '1w': 'W', '1M': 'M'}


def _udf(url):
    """TradingView UDF history (Nobitex, Wallex): {'s': 'ok', 't': [...], 'o': [...], 'c': [...]}."""
    def fetch(base, iv, limit):
        now = int(time.time())
        d = _json(url, {'symbol': base + 'USDT', 'resolution': _label(_UDF, iv),
                        'from': now - (limit + 3) * MINUTES[iv] * 60, 'to': now})
        if d.get('s') != 'ok':
            raise NoData(str(d.get('s') or d.get('errmsg'))[:60])
        c = d['c']
        o, h, l = d.get('o', c), d.get('h', c), d.get('l', c)
        stamps = [float(t) for t in d['t']]
        scale = 1000.0 if stamps and stamps[0] > 1e11 else 1.0  # tolerate milliseconds
        return [_ohlc(o[i], h[i], l[i], c[i], stamps[i] / scale) for i in range(len(stamps))]
    return fetch


_BYBIT = {'1m': '1', '5m': '5', '15m': '15', '1h': '60', '4h': '240', '1d': 'D', '1w': 'W', '1M': 'M'}


def _bybit(base, iv, limit):
    d = _json('https://api.bybit.com/v5/market/kline',
              {'category': 'spot', 'symbol': base + 'USDT', 'interval': _label(_BYBIT, iv), 'limit': limit})
    if d.get('retCode') != 0:
        raise NoData(str(d.get('retMsg'))[:60])
    rows = [_ohlc(r[1], r[2], r[3], r[4], float(r[0]) / 1000.0) for r in d['result']['list']]  # [ts, o, h, l, c, ...]
    return sorted(rows)  # newest first -> oldest first


_OKX = {'1m': '1m', '5m': '5m', '15m': '15m', '1h': '1H', '4h': '4H', '1d': '1D', '1w': '1W', '1M': '1M'}


def _okx(base, iv, limit):
    d = _json('https://www.okx.com/api/v5/market/candles',
              {'instId': f'{base}-USDT', 'bar': _label(_OKX, iv), 'limit': min(limit, 300)})
    if d.get('code') != '0':
        raise NoData(str(d.get('msg'))[:60])
    return sorted(_ohlc(r[1], r[2], r[3], r[4], float(r[0]) / 1000.0) for r in d['data'])


_KUCOIN = {'1m': '1min', '5m': '5min', '15m': '15min', '1h': '1hour', '4h': '4hour', '1d': '1day',
           '1w': '1week', '1M': '1month'}


def _kucoin(base, iv, limit):
    now = int(time.time())
    d = _json('https://api.kucoin.com/api/v1/market/candles',
              {'symbol': f'{base}-USDT', 'type': _label(_KUCOIN, iv),
               'startAt': now - (limit + 3) * MINUTES[iv] * 60, 'endAt': now})
    if str(d.get('code')) != '200000':
        raise NoData(str(d.get('msg'))[:60])
    # [time, open, close, high, low, volume, turnover]
    return sorted(_ohlc(r[1], r[3], r[4], r[2], r[0]) for r in d['data'])


_GATE = {'1w': '7d', '1M': '30d'}


def _gate(base, iv, limit):
    rows = _json('https://api.gateio.ws/api/v4/spot/candlesticks',
                 {'currency_pair': f'{base}_USDT', 'interval': _label(_GATE, iv), 'limit': limit})
    if not isinstance(rows, list):
        raise NoData('bad reply')
    # [time, quote volume, close, high, low, open, base volume, window closed]
    return [_ohlc(r[5], r[3], r[4], r[2], r[0]) for r in rows]


PROVIDERS = {
    'nobitex': _udf('https://api.nobitex.ir/market/udf/history'),
    'wallex': _udf('https://api.wallex.ir/v1/udf/history'),
    'binance': _binance_like(('https://data-api.binance.vision/api/v3/klines',
                              'https://api.binance.com/api/v3/klines'), {}),
    'bybit': _bybit,
    'okx': _okx,
    'kucoin': _kucoin,
    'gate': _gate,
    'mexc': _binance_like(('https://api.mexc.com/api/v3/klines',), {'1h': '60m', '1w': '1W'}),
}

_lock = threading.Lock()
_down_until = {}  # source -> time until which it is skipped
_info = {}  # source -> (kind, text) of the last outcome: 'ok' / 'down' / 'nodata'
_preferred = [None]  # the source that worked last


def _names():
    wanted = [n.strip().lower() for n in os.environ.get('CANDLE_SOURCES', '').split(',')]
    wanted = [n for n in wanted if n in PROVIDERS]
    return wanted or list(PROVIDERS)


def _order():
    now = time.time()
    with _lock:
        names = _names()
        if _preferred[0] in names:
            names = [_preferred[0]] + [n for n in names if n != _preferred[0]]
        live = [n for n in names if _down_until.get(n, 0.0) <= now]
    return live or names  # all on cooldown: try them all again rather than give up


def _why(e):
    status = getattr(getattr(e, 'response', None), 'status_code', None)
    return f'HTTP {status}' if status else type(e).__name__


def _clean(rows, iv, closed_only, now):
    step = MINUTES[iv] * 60
    out = {}
    for ts, o, h, l, c in rows:
        if not all(math.isfinite(v) and v > 0 for v in (ts, o, h, l, c)):
            continue
        if closed_only and ts + step > now + 1:  # candle still forming
            continue
        out[ts] = (ts, o, h, l, c)
    return [out[k] for k in sorted(out)]


def fetch_rows(base, interval, limit, min_bars=1, closed_only=False, ref_price=None):
    """OHLC rows [(open_time_sec, o, h, l, c), ...] oldest first, from the first source that answers.
    Returns (rows, source, error); rows is [] (error filled) only when every source failed for this coin."""
    errors = []
    for name in _order():
        try:
            raw = PROVIDERS[name](base, interval, int(limit))
            rows = _clean(raw, interval, closed_only, time.time())[-int(limit):]
            if len(rows) < min_bars:
                raise NoData(f'{len(rows)} candles')
            if ref_price and ref_price > 0 and abs(rows[-1][4] / ref_price - 1.0) > MAX_DEVIATION:
                raise NoData('price off')
        except NoData as e:
            with _lock:
                _info[name] = ('nodata', str(e))
            errors.append(f'{name}: {e}')
            continue
        except Exception as e:
            with _lock:
                _down_until[name] = time.time() + COOLDOWN_SECONDS
                _info[name] = ('down', _why(e))
            errors.append(f'{name}: {_why(e)}')
            continue
        with _lock:
            _preferred[0] = name
            _down_until.pop(name, None)
            _info[name] = ('ok', '')
        return rows, name, ''
    return [], '', '; '.join(errors)[:200]


def fetch(base, interval, limit, min_bars=1, closed_only=False, ref_price=None):
    """Closes only. Returns (closes, last_close_time_sec, source, error)."""
    rows, source, error = fetch_rows(base, interval, limit, min_bars, closed_only, ref_price)
    if not rows:
        return [], 0.0, '', error
    return [r[4] for r in rows], rows[-1][0] + MINUTES[interval] * 60, source, ''


def current():
    return _preferred[0] or '-'


def status():
    """One short line for the connection panel, e.g. 'nobitex ✓ wallex · binance ✗ HTTP 451'."""
    with _lock:
        parts = []
        for name in _names():
            kind, text = _info.get(name, ('', ''))
            mark = {'ok': '✓', 'down': '✗', 'nodata': '~'}.get(kind, '·')
            parts.append(f'{name} {mark}' + (f' {text}' if kind == 'down' and text else ''))
    return ' · '.join(parts)
