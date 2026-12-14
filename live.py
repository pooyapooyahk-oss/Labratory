"""Real SPOT trading on Tabdeal: one coin, buy only, no leverage, exits held on the exchange (OCO)."""
import hashlib, hmac, json, math, os, threading, time
from decimal import Decimal, ROUND_DOWN
from urllib.parse import urlencode
import requests

BASE = 'https://api1.tabdeal.org'


class Live:
    def __init__(self, bot, keys, notify, redis=None):
        self.bot, self.keys, self.notify, self.redis = bot, keys, notify, redis
        self.lock = threading.RLock()
        self.path = os.path.join(os.path.dirname(bot.STATE_FILE), 'live_state.json')
        self.s = dict(on=False, coin='bitcoin', budget=0.0, stop=3.0, tp=6.0, pos=None, error='', log=[], last=0)
        # Upstash (if set) survives Render restarts. A failed or damaged read stops startup on purpose.
        saved = redis('GET', 'papertrader:live') if redis else None
        if not saved and os.path.exists(self.path):
            with open(self.path) as f:
                saved = f.read()
        if saved:
            old = json.loads(saved)
            if 'trades' not in old:
                old['budget'] = 0.0  # 0 = all free USDT
            self.s.update(old)
        self.s.setdefault('trades', [])
        self.wallet = dict(usdt=None, coin=0.0, time='', error='')
        self.checked = 0

    def save(self):
        with open(self.path + '.tmp', 'w') as f:
            json.dump(self.s, f)
        os.replace(self.path + '.tmp', self.path)
        if self.redis:
            self.redis('SET', 'papertrader:live', json.dumps(self.s))

    def say(self, text):
        self.s['log'] = [time.strftime('%m-%d %H:%M ') + text] + self.s['log'][:19]
        self.save()
        self.notify('REAL: ' + text)

    def call(self, method, path, signed=True, **params):
        headers = {}
        if signed:
            key, secret = self.keys()
            params['timestamp'] = int(time.time() * 1000)
            params['signature'] = hmac.new(secret.encode(), urlencode(params).encode(), hashlib.sha256).hexdigest()
            headers['X-MBX-APIKEY'] = key
        where = 'data' if method == 'POST' else 'params'
        r = requests.request(method, BASE + path, headers=headers, timeout=10, **{where: params})
        if not r.ok:
            raise RuntimeError(f'HTTP {r.status_code} {r.text[:100]}')
        return r.json()

    def market(self):
        symbol = self.bot.COINS[self.s['coin']]['symbol'] + 'USDT'
        info = self.call('GET', '/r/api/v1/exchangeInfo', False, symbol=symbol)
        rows = info.get('symbols', []) if isinstance(info, dict) else info
        m = next(x for x in rows if x['symbol'] == symbol)
        f = {x['filterType']: x for x in m['filters']}
        return symbol, f['LOT_SIZE']['stepSize'], f['PRICE_FILTER']['tickSize'], float(f['MIN_NOTIONAL']['minNotional'])

    @staticmethod
    def floor(value, step):
        step = Decimal(str(step)).normalize()
        return format((Decimal(str(value)) / step).to_integral_value(ROUND_DOWN) * step, 'f')

    def balances(self):
        total = {}
        for x in self.call('GET', '/r/api/v1/account')['balances']:
            free, frozen = total.get(x['asset'], (0.0, 0.0))
            total[x['asset']] = (free + float(x['free']), frozen + float(x['freeze']))
        return total

    def refresh(self):
        """Balances for the dashboard, at most once a minute."""
        if time.time() - self.checked < 60 or not all(self.keys()):
            return
        self.checked = time.time()
        try:
            rows = {a: sum(v) for a, v in self.balances().items()}
            base = self.bot.COINS[self.s['coin']]['symbol']
            self.wallet = dict(usdt=rows.get('USDT', 0.0), coin=rows.get(base, 0.0),
                               time=time.strftime('%H:%M:%S') + ' UTC', error='')
        except Exception as e:
            self.wallet['error'] = str(e)[:120]

    def free_usdt(self):
        return self.balances().get('USDT', (0.0, 0.0))[0]

    def amount(self):
        free = self.free_usdt()
        return min(self.s['budget'] or free * 0.995, free * 0.995)  # small margin for price movement

    def closed(self, sold, why):
        p = self.s['pos']
        done = float(sold.get('executedQty') or 0)
        quote = float(sold.get('cumulativeQuoteQty') or sold.get('cummulativeQuoteQty') or 0)
        price = quote / done if done and quote else None
        pnl = (price - p['entry']) * done if price else None  # before fees
        self.s['trades'] = [dict(time=time.strftime('%m-%d %H:%M'), symbol=p['symbol'], entry=p['entry'],
                                 exit=price, pnl=pnl, why=why)] + self.s['trades'][:99]
        self.s['pos'], self.checked = None, 0
        self.say(f'closed {p["symbol"]}: {why}')

    def configure(self, coin, budget, stop, tp):
        budget, stop, tp = float(budget), float(stop), float(tp)
        with self.lock:
            if self.s['pos'] or coin not in self.bot.COINS or not (budget >= 0 and 0.5 <= stop <= 10 and 0.5 <= tp <= 30):
                raise ValueError('bad settings or position open')
            self.s.update(coin=coin, budget=budget, stop=stop, tp=tp, on=False)
            self.save()

    def enable(self):
        with self.lock:
            try:
                account = self.call('GET', '/r/api/v1/account')
                if not account.get('canTrade') or account.get('canWithdraw'):
                    raise RuntimeError('key must allow trading and NOT withdrawal')
                _, _, _, minimum = self.market()
                if self.amount() < minimum * 1.2:
                    raise RuntimeError(f'balance or budget too small, need at least {minimum * 1.2:g} USDT')
                self.s.update(on=True, error='')
            except Exception as e:
                self.s.update(on=False, error=str(e)[:150])
            self.save()

    def halt(self, why):
        """Uncertain state: never retry an order, stop and ask the owner to look."""
        self.s.update(on=False, error=why[:150])
        self.say('HALTED, check Tabdeal by hand: ' + why[:150])

    def buy(self):
        symbol, step, tick, minimum = self.market()
        cid = f'pt{int(time.time())}'
        amount = self.amount()
        if amount < minimum * 1.2:
            raise RuntimeError('balance too small')
        self.s.update(last=time.time(), pos={'symbol': symbol, 'cid': cid, 'ready': False})
        self.save()  # recorded before sending, so a crash is noticed
        price = self.bot.last_prices[self.s['coin']]
        order = self.call('POST', '/api/v1/order', symbol=symbol, side='BUY', type='MARKET',
                          quantity=self.floor(amount / price, step), newClientOrderId=cid)
        done = float(order['executedQty'])
        entry = float(order.get('cumulativeQuoteQty') or order['cummulativeQuoteQty']) / done
        fee = sum(float(x['commission']) for x in order.get('fills', []) if x['commissionAsset'] == symbol[:-4])
        qty = self.floor(done - fee, step)
        stop = self.floor(entry * (1 - self.s['stop'] / 100), tick)
        limit = self.floor(float(stop) * 0.995, tick)
        tp = self.floor(entry * (1 + self.s['tp'] / 100), tick)
        self.s['pos'].update(qty=qty, entry=entry, stop=stop, limit=limit, tp=tp)
        self.save()
        self.call('POST', '/api/v1/order/oco', symbol=symbol, side='SELL', quantity=qty, price=tp, stopPrice=stop,
                  stopLimitPrice=limit, listClientOrderId=cid + 'o', limitClientOrderId=cid + 't',
                  stopClientOrderId=cid + 's')
        self.s['pos']['ready'], self.checked = True, 0
        self.say(f'BUY {qty} {symbol} @ {entry:g} | stop {stop} | tp {tp}')

    def close(self, why):
        p = self.s['pos']
        self.call('DELETE', '/api/v1/orderList', symbol=p['symbol'], listClientOrderId=p['cid'] + 'o')
        sold = self.call('POST', '/api/v1/order', symbol=p['symbol'], side='SELL', type='MARKET', quantity=p['qty'])
        self.closed(sold, why)

    def emergency(self):
        with self.lock:
            self.s['on'] = False
            self.save()
            p = self.s['pos']
            if p and p['ready']:
                try:
                    self.close('emergency stop')
                except Exception as e:
                    self.halt(str(e))

    def forget(self):
        """Owner checked the exchange by hand."""
        with self.lock:
            self.s.update(on=False, pos=None, error='')
            self.save()

    def step(self, signals_fresh):
        with self.lock:
            p, coin = self.s['pos'], self.s['coin']
            if (p and self.s['error']) or not (p or self.s['on']):
                return
            try:
                if p:
                    if not p['ready']:
                        return self.halt('buy sent but stop not confirmed')
                    legs = [self.call('GET', '/r/api/v1/order', symbol=p['symbol'], origClientOrderId=p['cid'] + x)
                            for x in 'ts']
                    for leg in legs:
                        if leg['status'] == 'FILLED':
                            return self.closed(leg, 'take-profit' if leg is legs[0] else 'stop-loss')
                    if all(x['status'] in ('CANCELED', 'REJECTED') for x in legs):
                        return self.halt('protective orders are gone')
                    bids = self.call('GET', '/r/api/v1/depth', False, symbol=p['symbol'])['bids']
                    if float(bids[0][0]) < float(p['limit']):
                        self.close('price fell through the stop')
                    return
                if self.s['error']:  # a failed attempt before any order: retry after the wait below
                    if time.time() - self.s['last'] < 900:
                        return
                    self.s['error'] = ''
                price, hist = self.bot.last_prices.get(coin), self.bot.history[coin]
                rsi = self.bot.calculate_rsi(hist)
                macd, signal = self.bot.calculate_macd(hist)
                if (signals_fresh and price and rsi is not None and macd is not None and rsi <= 30 and macd > signal
                        and self.bot.trend(coin) == 1 and time.time() - self.s['last'] > 900):
                    self.buy()
            except Exception as e:
                if self.s['pos']:
                    self.halt(str(e))
                else:
                    self.s['error'], self.s['last'] = str(e)[:150], time.time()
                    self.save()
