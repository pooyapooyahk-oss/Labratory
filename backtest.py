"""Backtest of the futures rules on past 5m candles. Read-only: public data, no orders."""
import time
from concurrent.futures import ThreadPoolExecutor
import requests
from trader import PaperTrader
from live import Live

STEP = 300


def fetch(symbol, days):
    """[(time, open, high, low, close)] oldest first, plus 2 warm-up days."""
    end = int(time.time()) // STEP * STEP
    start = end - (days + 2) * 86400
    for url in ('https://api.nobitex.ir/market/udf/history', 'https://api.wallex.ir/v1/udf/history',
                'https://data-api.binance.vision/api/v3/klines'):
        rows = {}
        try:
            for a in range(start, end, 500 * STEP):
                b = min(a + 500 * STEP, end)
                if 'binance' in url:
                    data = requests.get(url, params={'symbol': symbol + 'USDT', 'interval': '5m', 'limit': 500,
                                                     'startTime': a * 1000, 'endTime': b * 1000 - 1}, timeout=6).json()
                    got = [(int(r[0]) // 1000, *map(float, r[1:5])) for r in data]
                else:
                    d = requests.get(url, params={'symbol': symbol + 'USDT', 'resolution': '5', 'from': a, 'to': b}, timeout=6).json()
                    got = [(int(t), float(o), float(h), float(l), float(c))
                           for t, o, h, l, c in zip(d['t'], d['o'], d['h'], d['l'], d['c'])]
                rows.update((r[0], r) for r in got if r[0] < end)
        except Exception:
            continue
        if len(rows) >= (days + 2) * 288 * 0.8:
            return [rows[k] for k in sorted(rows)]
    raise RuntimeError('داده‌ی کافی از هیچ منبعی نیامد')


def fetch_many(symbols, days):
    """{coin: rows} for {coin: symbol}, in parallel. Coins without data are left out."""
    def one(item):
        try:
            return item[0], fetch(item[1], days)
        except RuntimeError:
            return item[0], None
    with ThreadPoolExecutor(5) as pool:
        data = {coin: rows for coin, rows in pool.map(one, symbols.items()) if rows}
    if not data:
        raise RuntimeError('داده‌ی کافی از هیچ منبعی نیامد')
    return data


def run(bot, data, lev, shorts):
    """data = {coin: rows}. One position at a time, like the real bot; with several coins the strongest
    signal wins (auto mode). P/L is percent of the margin of each trade."""
    sim = PaperTrader.__new__(PaperTrader)  # the bot's formulas, without touching its state
    sim.maker_mode, sim.TRADE_FEE_PCT, sim.observed_fee_pct = False, bot.TRADE_FEE_PCT, bot.observed_fee_pct
    cost = 2 * sim.decision_fee('sl') + sim.SLIPPAGE_PCT
    sim.history = {}
    at = {coin: {r[0]: i for i, r in enumerate(rows)} for coin, rows in data.items()}
    closes, quarters = {c: [] for c in data}, {c: {} for c in data}
    trades, pos, last = [], None, 0

    def signal(coin, c):
        """(rank, side) like Live.signals(), or None."""
        hist = closes[coin][-min(120, sim.HISTORY_LIMIT):]  # the bot keeps 120 closed candles
        trend15 = list(quarters[coin].values())[-150:]
        if len(closes[coin]) < 120 or len(trend15) < 50:
            return None
        ema = sum(trend15[:50]) / 50
        for v in trend15[50:]:
            ema += (v - ema) * 2 / 51
        trend = 1 if trend15[-1] > ema else -1
        rsi, (macd, sig) = sim.calculate_rsi(hist), sim.calculate_macd(hist)
        low = sim.rsi_low(hist, sim.RSI_PERIOD, sim.RSI_LOOKBACK)
        if low is not None and low <= Live.LONG_RSI and macd > sig and trend == 1:
            return low, 1
        if shorts and trend == -1 and macd < sig:
            if rsi >= 100 - sim.ENTRY_RSI:
                return 100 - rsi, -1
            if sim.MOMENTUM_SHORT and 20 < rsi < 50 and c < min(hist[-10:]):
                return 50 + rsi, -1
        return None

    def exit_signal(p, price):
        hist, d = closes[p['coin']][-120:], p['d']
        rsi, (macd, sig) = sim.calculate_rsi(hist), sim.calculate_macd(hist)
        if d * (price - p['entry']) < p['entry'] * sim.EXIT_PROFIT_MULT * sim.fee_buffer():
            return False
        if (rsi >= sim.RSI_EXIT) if d > 0 else (rsi <= 100 - sim.RSI_EXIT):
            return True
        return (macd < sig and rsi >= sim.RSI_MACD_EXIT_MIN) if d > 0 else (macd > sig and rsi <= 100 - sim.RSI_MACD_EXIT_MIN)

    for t in sorted(set().union(*at.values())):
        now = {coin: data[coin][at[coin][t]] for coin in data if t in at[coin]}
        for coin, row in now.items():
            closes[coin].append(row[4])
            if t % 900 == 600:  # this 5m candle completes a 15m candle
                quarters[coin][t] = row[4]
        if pos:
            if pos['coin'] not in now:
                continue
            _, o, h, l, c = now[pos['coin']]
            d = pos['d']
            hit_stop = l <= pos['stop'] if d > 0 else h >= pos['stop']
            hit_tp = h >= pos['tp'] if d > 0 else l <= pos['tp']
            if hit_stop or hit_tp:  # both in one candle: assume the stop came first
                price = (min(o, pos['stop']) if d > 0 else max(o, pos['stop'])) if hit_stop else pos['tp']
                trades.append(max((d * (price / pos['entry'] - 1) - cost) * lev, -1.0) * 100)
                pos = None
            elif sim.INDICATOR_EXITS and exit_signal(pos, c):
                trades.append((d * (c / pos['entry'] - 1) - cost) * lev * 100)
                pos = None
            else:
                pos['best'] = max(pos['best'], c) if d > 0 else min(pos['best'], c)
                new = sim.trail_stop(pos['entry'], pos['best'], d, pos['entry'] * pos['dist'])
                pos['stop'] = max(pos['stop'], new) if d > 0 else min(pos['stop'], new)
            continue
        if t + STEP - last <= 900:
            continue
        found = []
        for coin, row in now.items():
            hit = signal(coin, row[4])
            if hit and at[coin][t] + 1 < len(data[coin]):
                found.append((hit[0], coin, hit[1]))
        if found:
            _, coin, d = min(found)
            sim.history[coin] = closes[coin][-sim.HISTORY_LIMIT:]
            entry = data[coin][at[coin][t] + 1][1]  # fill at the next open
            dist = sim.dynamic_stop_distance(coin, lev)
            pos = dict(coin=coin, d=d, entry=entry, dist=dist, best=entry, stop=entry * (1 - d * dist),
                       tp=entry * (1 + d * (sim.TP_R * dist + sim.fee_buffer('sl'))))
            last = t + STEP
    total = peak = drop = 0.0
    for x in trades:
        total += x
        peak = max(peak, total)
        drop = max(drop, peak - total)
    wins = sum(x > 0 for x in trades)
    return dict(count=len(trades), wins=wins, total=round(total, 1), drop=round(drop, 1),
                avg=round(total / len(trades), 2) if trades else 0)
