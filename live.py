"""Real trading on Tabdeal: long and (futures only) short. Leverage 1 = spot with OCO; 2..50 = futures (FAPI) with position SL/TP."""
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
        self.s = dict(on=False, coin='bitcoin', budget=0.0, stop=3.0, tp=6.0, lev=1, short=False, auto=False, pos=None, error='', log=[], last=0)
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
        try:
            bot.observed_fee_pct = float(self.s.get('fee_seen') or 0)
        except (TypeError, ValueError):
            pass
        self.s['trades'] = list(self.s.get('trades') or [])[:10]
        self.wallet = dict(usdt=None, coin=0.0, time='', error='')
        self.checked = 0
        self.note = ''  # why the last settings save was refused (display only)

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
        def send(params):
            headers = {}
            if signed:
                key, secret = self.keys()
                params = dict(params, timestamp=int(time.time() * 1000))
                params['signature'] = hmac.new(secret.encode(), urlencode(params).encode(), hashlib.sha256).hexdigest()
                headers['X-MBX-APIKEY'] = key
            where = 'data' if method == 'POST' else 'params'
            return requests.request(method, BASE + path, headers=headers, timeout=10, **{where: params})

        r = send(params)
        symbol = params.get('symbol', '')
        if not r.ok and 'Invalid symbol' in r.text and '/fapi/' in path and symbol:
            # a rejected request did nothing, so it is safe to resend with Tabdeal's other symbol field
            other = dict(params, tabdealSymbol=symbol.replace('_', '')[:-4] + '_USDT')
            del other['symbol']
            r = send(other)
        if not r.ok:  # the path and symbol say which request failed
            raise RuntimeError(f'{method} {path} {symbol}: HTTP {r.status_code} {r.text[:80]}')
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

    def sync_open_position(self):
        """Adopt an open futures position from Tabdeal when the bot is not tracking it (e.g. after restart).
        Also clears local tracking when the exchange no longer has an open position."""
        if not all(self.keys()):
            return
        found = coin_found = None
        errors = 0
        for coin, info in self.bot.COINS.items():
            for symbol in (info['symbol'] + 'USDT', info['symbol'] + '_USDT'):
                try:
                    row = self.position(symbol)
                except Exception:
                    errors += 1
                    continue
                if row and abs(float(row.get('positionAmt') or 0)) > 0:
                    found, coin_found = row, coin
                    break
            if found:
                break
        # Exchange has nothing open: drop a stale ready position only if APIs answered cleanly
        if not found:
            pos = self.s.get('pos')
            if pos and pos.get('ready') and errors == 0:
                self.say(f'Exchange has no open position; cleared local tracking ({pos.get("symbol")})')
                self.s['pos'] = None
                self.save()
            elif pos and pos.get('ready') and errors:
                # keep local tracking; surface the error on the dashboard
                self.s['error'] = f'could not re-read position ({errors} API errors)'[:150]
                self.save()
            return
        try:
            amt = float(found.get('positionAmt') or 0)
        except (TypeError, ValueError):
            return
        if not amt:
            return
        side = 1 if amt > 0 else -1
        # Tabdeal may report positionAmt as always positive; read the direction field when there is one
        for key in ('positionSide', 'side', 'direction', 'positionDirection', 'positionType'):
            word = str(found.get(key) or '').upper()
            if 'SHORT' in word or 'SELL' in word:
                side = -1
                break
            if 'LONG' in word or 'BUY' in word:
                side = 1
                break
        qty = abs(amt)
        try:
            entry = float(found.get('entryPrice') or found.get('avgPrice') or found.get('entry') or 0)
        except (TypeError, ValueError):
            entry = 0.0
        try:
            lev = int(float(found.get('leverage') or self.s.get('lev') or 1))
        except (TypeError, ValueError):
            lev = int(self.s.get('lev') or 1)
        symbol = found.get('symbol') or (self.bot.COINS[coin_found]['symbol'] + 'USDT')
        pos = self.s.get('pos')
        # Opening in progress: do not overwrite
        if pos and not pos.get('ready'):
            return
        # Already tracking same market: refresh qty/entry from exchange
        if pos and pos.get('ready') and str(pos.get('symbol', '')).replace('_', '') == str(symbol).replace('_', ''):
            pos.update(qty=str(qty), entry=entry or pos.get('entry'), lev=lev or pos.get('lev'), side=side)
            if found.get('id') or found.get('positionId'):
                pos['id'] = found.get('id') or found.get('positionId')
            return
        stop_pct = float(self.s.get('stop') or 3)
        tp_pct = float(self.s.get('tp') or 6)
        stop = entry * (1 - side * stop_pct / 100) if entry else None
        tp = entry * (1 + side * tp_pct / 100) if entry else None
        self.s['pos'] = {
            'symbol': symbol,
            'cid': str(found.get('id') or found.get('positionId') or 'ex'),
            'ready': True,
            'lev': lev,
            'side': side,
            'qty': str(qty),
            'entry': entry,
            'stop': stop,
            'tp': tp,
            'opened': time.time(),
            'manual': True,  # opened outside the bot: the bot does not close it on its own stop
            'id': found.get('id') or found.get('positionId'),
        }
        self.s['coin'] = coin_found
        self.s['error'] = ''
        self.save()
        self.say(f'Synced open position from exchange: {symbol} {qty:g} @ {entry:g} ({lev}x) side={"SHORT" if side < 0 else "LONG"}')
        self.say('raw exchange row: ' + json.dumps(found, ensure_ascii=False)[:600])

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
        try:
            # Pull any open futures position the bot is not tracking (lost state / manual open)
            self.sync_open_position()
        except Exception as e:
            self.wallet['error'] = (self.wallet.get('error') or '') + f' sync:{str(e)[:80]}'
        try:
            total, free, pnl = self.futures_balance()
            # If exchange reports 0/missing open PnL but we track a position, compute from mark price
            pos = self.s.get('pos') or {}
            if pos and pos.get('ready') and pos.get('entry') and pos.get('qty'):
                try:
                    sym = str(pos.get('symbol') or '').replace('_', '')
                    coin = next((c for c, i in self.bot.COINS.items() if i['symbol'] + 'USDT' == sym), self.s.get('coin'))
                    px = self.bot.last_prices.get(coin)
                    entry = float(pos['entry'])
                    qty = float(str(pos['qty']).lstrip('-'))
                    side = float(pos.get('side') or 1)
                    if px and entry and qty:
                        gross = side * (float(px) - entry) * qty
                        fee = self.bot.decision_fee('sl')
                        computed = gross - entry * qty * fee - float(px) * qty * fee
                        if pnl is None or abs(float(pnl or 0)) < 1e-12:
                            pnl = computed
                except Exception:
                    pass
            self.wallet.update(ftotal=total, ffree=free, fpnl=pnl, ferror='')
        except Exception as e:
            self.wallet.update(ftotal=None, ffree=None, fpnl=None, ferror=str(e)[:150])

    def futures_balance(self):
        """USDT in the pro leverage wallet: (total, free, open P/L). Read-only; paths are from Tabdeal's docs, field names are not confirmed."""
        error = None
        for path in ('/r/fapi/v3/balance', '/r/fapi/v3/account'):
            try:
                data = self.call('GET', path)
                rows = data if isinstance(data, list) else data.get('assets') or data.get('balances') or [data]
                row = next((x for x in rows if x.get('asset', 'USDT') == 'USDT'), {})

                def pick(*names):
                    return next((float(row[n]) for n in names if row.get(n) is not None), None)

                total = pick('balance', 'walletBalance', 'totalWalletBalance')
                free = pick('availableBalance', 'free', 'maxWithdrawAmount')
                if total is None and free is None:
                    if rows:
                        raise RuntimeError(f'{path}: unknown fields {list(row)[:6]}')
                    total = free = 0.0  # empty wallet
                # Tabdeal reports 0 available on an idle wallet; with no position, all of it is free
                if not free and not self.s['pos']:
                    free = total
                return (free if total is None else total, total if free is None else free,
                        pick('crossUnPnl', 'unrealizedProfit', 'totalUnrealizedProfit') or 0.0)
            except Exception as e:
                error = e
        raise error

    def free_usdt(self):
        return self.balances().get('USDT', (0.0, 0.0))[0]

    def amount(self):
        free = self.free_usdt()
        return min(self.s['budget'] or free * 0.995, free * 0.995)  # small margin for price movement

    def _record_trade(self, p, exit_price, qty, why, pnl=None, pnl_is_net=False):
        """Append one closed trade (max 10), notify Telegram with full details."""
        if not p:
            return
        side = int(p.get('side') or 1)
        lev = float(p.get('lev') or 1)
        entry = float(p.get('entry') or 0)
        raw_qty = qty if qty is not None else p.get('qty') or 0
        try:
            qty = float(str(raw_qty).lstrip('-'))
        except (TypeError, ValueError):
            qty = 0.0
        opened = float(p.get('opened') or 0)
        held = int(time.time() - opened) if opened else None
        try:
            exit_price = float(exit_price) if exit_price is not None else None
        except (TypeError, ValueError):
            exit_price = None
        gross = side * (exit_price - entry) * qty if (exit_price is not None and entry and qty) else None
        if pnl is None:
            pnl = gross
        fee_est = None
        try:
            if pnl_is_net and pnl is not None:
                # pnl is the REAL wallet change (already after every fee); fees = gross - net
                if gross is not None:
                    fee_est = max(gross - pnl, 0.0)
                    rate = fee_est / ((entry + exit_price) * qty)
                    if 0.0002 <= rate <= 0.002:  # plausible per-side fee: remember it for the profit gate
                        old = float(self.s.get('fee_seen') or 0)
                        self.s['fee_seen'] = rate if not old else old * 0.7 + rate * 0.3
                        self.bot.observed_fee_pct = self.s['fee_seen']
            else:
                fee_pct = self.bot.decision_fee('sl')
                if entry and qty:
                    fee_est = (entry + float(exit_price if exit_price is not None else entry)) * qty * fee_pct
                    if pnl is not None:
                        pnl = pnl - fee_est
        except Exception:
            pass
        trade = dict(
            time=time.strftime('%m-%d %H:%M'),
            symbol=p.get('symbol'),
            side='LONG' if side > 0 else 'SHORT',
            lev=lev,
            qty=qty,
            entry=entry,
            exit=exit_price,
            pnl=pnl,
            fee_est=fee_est,
            held=held,
            why=why,
            stop=p.get('stop'),
            tp=p.get('tp'),
        )
        self.s['trades'] = [trade] + list(self.s.get('trades') or [])[:9]
        self.s['pos'], self.checked = None, 0
        # the bot stays ON after a close and looks for the next signal (stop it with the emergency/stop button)
        self.save()  # persist before notify so a crash does not lose the close
        held_txt = f'{held // 60}m' if held is not None else '—'
        pnl_txt = f'{pnl:+.3f} $' if pnl is not None else '?'
        exit_txt = f'{trade["exit"]:.6g}' if trade['exit'] is not None else '?'
        msg = (
            f"REAL close {trade['symbol']} {trade['side']} {lev:g}x\n"
            f"qty {qty:g} · entry {entry:.6g} → {exit_txt}\n"
            f"net {pnl_txt} {'(real wallet change)' if pnl_is_net else '(estimate)'} · held {held_txt}\n"
            f"{why}"
        )
        self.say(msg)

    def closed(self, sold, why):
        p = self.s['pos']
        done = float(sold.get('executedQty') or 0)
        quote = float(sold.get('cumulativeQuoteQty') or sold.get('cummulativeQuoteQty') or 0)
        price = quote / done if done and quote else None
        self._record_trade(p, price, done or p.get('qty'), why)

    # ---- futures (leverage > 1) ----
    def futures_listed(self):
        """Our coins that have an open pro leverage market."""
        info = self.call('GET', '/r/fapi/v1/exchangeInfo', False)
        rows = info.get('symbols', []) if isinstance(info, dict) else info
        names = {x['symbol'].replace('_', '') for x in rows if x.get('status', 'TRADING') == 'TRADING'}
        return [c['symbol'] for c in self.bot.COINS.values() if c['symbol'] + 'USDT' in names]

    def futures_market(self):
        symbol = self.bot.COINS[self.s['coin']]['symbol'] + 'USDT'
        info = self.call('GET', '/r/fapi/v1/exchangeInfo', False)  # filtering by symbol returns nothing
        rows = info.get('symbols', []) if isinstance(info, dict) else info
        m = next((x for x in rows if x['symbol'].replace('_', '') == symbol and x.get('status', 'TRADING') == 'TRADING'), None)
        if not m:
            raise RuntimeError(f'no futures market for {symbol}')
        f = {x['filterType']: x for x in m.get('filters', [])}
        step = f['LOT_SIZE']['stepSize'] if 'LOT_SIZE' in f else Decimal(1).scaleb(-int(m['quantityPrecision']))
        tick = f['PRICE_FILTER']['tickSize'] if 'PRICE_FILTER' in f else Decimal(1).scaleb(-int(m['pricePrecision']))
        notional = f.get('MIN_NOTIONAL', {})
        return m['symbol'], step, tick, float(notional.get('minNotional') or notional.get('notional') or 0)

    def futures_symbol(self, symbol):
        """The exchange may want BTCUSDT or BTC_USDT: ask with a harmless read and keep the one it accepts."""
        other = symbol.replace('_', '') if '_' in symbol else symbol[:-4] + '_USDT'
        try:
            self.position(symbol)
            return symbol
        except RuntimeError as e:
            if 'Invalid symbol' not in str(e):
                raise
        self.position(other)
        return other

    def position(self, symbol):
        """Fetch one open futures position from Tabdeal.

        Official endpoints:
          - GET /r/fapi/v3/positionRisk  (open positions / risk)
          - GET /r/fapi/v1/position      (history; filter isActive=1)

        Raises on total API failure so callers do NOT treat the position as closed.
        Returns None only when the exchange answered successfully and there is no open size.
        """
        target = (symbol or '').replace('_', '')
        symbols_try = []
        if symbol:
            symbols_try.append(symbol)
            alt = symbol.replace('_', '') if '_' in symbol else (symbol[:-4] + '_USDT' if symbol.endswith('USDT') else symbol)
            if alt not in symbols_try:
                symbols_try.append(alt)
        else:
            symbols_try = [None]

        def amt_of(row):
            for k in ('positionAmt', 'position_amt', 'qty', 'quantity', 'size', 'amount'):
                v = row.get(k) if isinstance(row, dict) else None
                if v is not None:
                    try:
                        return float(v)
                    except (TypeError, ValueError):
                        pass
            return 0.0

        def status_ok(row):
            st = str(row.get('status') or row.get('positionStatus') or 'ACTIVE').upper()
            # positionRisk often has no status field
            return st in ('', 'ACTIVE', 'OPEN', 'BOTH', 'LONG', 'SHORT')

        def match_row(rows):
            for x in rows or []:
                if not x or not isinstance(x, dict):
                    continue
                sym = str(x.get('symbol') or x.get('tabdealSymbol') or '').replace('_', '')
                if target and sym and sym != target:
                    continue
                if not status_ok(x):
                    continue
                if abs(amt_of(x)) > 0:
                    x = dict(x)
                    x['positionAmt'] = amt_of(x)
                    if not x.get('symbol'):
                        x['symbol'] = symbol
                    # side from signed amount or explicit fields
                    if x.get('side') is None and x.get('positionSide') is None:
                        x['side'] = 'BUY' if amt_of(x) > 0 else 'SELL'
                    return x
            return None

        last_err = None
        answered = False

        # 1) positionRisk — best source for currently open positions
        for sym in symbols_try:
            try:
                params = {} if not sym else {'symbol': sym}
                data = self.call('GET', '/r/fapi/v3/positionRisk', **params)
                answered = True
                rows = data if isinstance(data, list) else data.get('positions') or data.get('data') or [data]
                found = match_row(rows)
                if found:
                    return found
            except Exception as e:
                last_err = e

        # 2) position history with isActive=1
        for sym in symbols_try:
            try:
                params = {'isActive': 1}
                if sym:
                    params['symbol'] = sym
                data = self.call('GET', '/r/fapi/v1/position', **params)
                answered = True
                rows = data if isinstance(data, list) else data.get('positions') or data.get('data') or [data]
                found = match_row(rows)
                if found:
                    return found
            except Exception as e:
                last_err = e

        if not answered and last_err:
            raise last_err  # network/404/auth: do not pretend the position is closed
        return None

    def futures_free(self):
        """USDT free in the pro leverage wallet; 0 if unreadable."""
        try:
            total, free, _pnl = self.futures_balance()
            free = float(free if free is not None else 0)
            total = float(total if total is not None else 0)
            return max(free, 0.0) if free or not total else max(total, 0.0)
        except Exception:
            return 0.0

    def margin_budget(self):
        """Margin to use: configured budget, capped by free futures balance with a small buffer."""
        budget = float(self.s.get('budget') or 0)
        free = self.futures_free()
        usable = free * 0.95 if free > 0 else 0.0
        if budget > 0 and usable > 0:
            return min(budget, usable)
        if budget > 0:
            return budget
        return usable

    def check_order_size(self):
        symbol, step, _, minimum = self.futures_market()
        price = self.bot.last_prices.get(self.s['coin'])
        if not price:
            raise RuntimeError('قیمت هنوز نیامده؛ یک دقیقه بعد دوباره روشن کن')
        symbol = self.futures_symbol(symbol)  # fails at switch-on, not at the first signal
        lev = max(float(self.s.get('lev') or 1), 1.0)
        margin = self.margin_budget()
        if margin <= 0:
            raise RuntimeError('موجودی فیوچرز برای باز کردن پوزیشن کافی نیست')
        # Slightly reduce size so entry fee does not push used margin over free balance
        margin = margin * 0.98
        qty = self.floor(margin * lev / price, step)
        notional = float(qty) * float(price) if qty else 0.0
        if not float(qty) or notional < float(minimum or 0):
            need = max(float(minimum or 0), float(step) * float(price)) / lev
            raise RuntimeError(f'حداقل صرافی حدود {need:.4g} USDT مارجین با اهرم {lev:g}x')
        free = self.futures_free()
        if free > 0 and notional / lev > free:
            raise RuntimeError(f'موجودی آزاد {free:.3f}$ کمتر از مارجین لازم {notional/lev:.3f}$ است')
        return symbol, qty

    def futures_buy(self, side=1):
        """Open a futures position: side 1 = long (BUY), -1 = short (SELL)."""
        symbol, qty = self.check_order_size()
        _, _, tick, _ = self.futures_market()
        lev, price = self.s['lev'], self.bot.last_prices[self.s['coin']]
        if self.position(symbol):
            raise RuntimeError('a position is already open on this market')
        self.call('POST', '/fapi/v1/leverage', symbol=symbol, leverage=lev)
        cid = f'pt{int(time.time())}'
        try:
            bal0 = self.futures_balance()[0]  # real wallet before the trade: the true P/L is after - before
        except Exception:
            bal0 = None
        self.s.update(last=time.time(), pos={'symbol': symbol, 'cid': cid, 'ready': False, 'lev': lev, 'side': side, 'opened': time.time(), 'bal0': bal0})
        self.save()  # recorded before sending, so a crash is noticed
        try:
            order = self.call('POST', '/fapi/v1/order', symbol=symbol, side='BUY' if side > 0 else 'SELL', type='MARKET',
                              quantity=qty, newClientOrderId=cid)
        except Exception as e:
            self.s['pos'] = None
            self.save()
            msg = str(e)
            if '1209' in msg or 'کافی نیست' in msg or 'insufficient' in msg.lower():
                raise RuntimeError('موجودی فیوچرز کافی نیست؛ بودجه را کمتر کن یا از کیف اصلی به اهرم حرفه‌ای منتقل کن') from e
            raise
        for _ in range(5):
            found = self.position(symbol)
            if found:
                break
            time.sleep(1)
        else:
            try:
                self.call('DELETE', '/fapi/v1/position', symbol=symbol)
            except Exception:
                pass
            self.s['pos'] = None
            self.save()
            raise RuntimeError('سفارش ارسال شد ولی پوزیشن پیدا نشد')
        try:
            entry = float(found.get('entryPrice') or order.get('avgPrice') or 0) or price
            # the stop must trigger well before liquidation (about 100/lev percent away)
            dist = self.bot.dynamic_stop_distance(self.s['coin'], lev)  # per-coin volatility, never beyond the liquidation-safe maximum
            stop = self.floor(entry * (1 - side * dist), tick)  # short: stop above entry
            tp = self.floor(entry * (1 + side * (self.bot.TP_R * dist + self.bot.fee_buffer('sl'))), tick)  # short: below entry
            self.s['pos'].update(id=found['id'], qty=str(found['positionAmt']).lstrip('-'), entry=entry, stop=stop, tp=tp, dist=dist)
            self.save()
            self.call('POST', '/fapi/v1/positionSlTp', positionId=found['id'], symbol=symbol,
                      slPrice=stop, tpPrice=tp, workingType='MARK_PRICE')
        except Exception as e:
            self.call('DELETE', '/fapi/v1/position', symbol=symbol)  # never leave it unprotected
            self.s['pos'] = None
            self.s.update(on=False, error=f'SL/TP failed, position closed: {e}'[:150])
            return self.say(self.s['error'])
        self.s['pos']['ready'], self.checked = True, 0
        self.say(f'{"BUY" if side > 0 else "SHORT"} {self.s["pos"]["qty"]} {symbol} {lev}x @ {entry:g} | stop {stop} | tp {tp}')

    def rules_step(self, p, coin, price):
        """Paper-bot exits for a bot-opened futures position: trailing stop behind the best price; RSI/MACD exits only if INDICATOR_EXITS is on.
        Returns a close reason or None. Never touches positions opened by hand (p['manual'])."""
        if p.get('manual') or not price:
            return None
        bot, d = self.bot, 1 if p.get('side', 1) > 0 else -1
        entry = float(p['entry'])
        risk = entry * float(p.get('dist') or bot.stop_distance_fraction(float(p['lev'])))
        best = float(p.get('best') or entry)
        best = max(best, price) if d > 0 else min(best, price)
        p['best'] = best
        new_stop = bot.trail_stop(entry, best, d, risk)
        # move the stop only when it improves by a meaningful step (fewer exchange calls)
        if p.get('stop') and d * (new_stop - float(p['stop'])) >= entry * 0.0015:
            p['stop'] = new_stop
            try:
                _, _, tick, _ = self.futures_market()
                self.call('POST', '/fapi/v1/positionSlTp', positionId=p['id'], symbol=p['symbol'],
                          slPrice=self.floor(new_stop, tick), tpPrice=p['tp'], workingType='MARK_PRICE')
                self.say(f'trailing stop moved to {new_stop:.6g} on the exchange')
            except Exception as e:
                self.say(f'trailing stop moved in the bot only (exchange refused: {str(e)[:80]})')
            self.save()
        if not bot.INDICATOR_EXITS:  # RSI/MACD exits are off
            return None
        hist = bot.history.get(coin)
        if not hist:
            return None
        rsi, (macd, sig) = bot.calculate_rsi(hist), bot.calculate_macd(hist)
        if rsi is None or macd is None or sig is None:
            return None
        bid, ask = bot.book(coin, price)
        real_px = bid if d > 0 else ask  # what a market close would really get
        if d * (real_px - entry) < entry * bot.EXIT_PROFIT_MULT * bot.fee_buffer():  # indicator exits only when already in profit AFTER real fees
            return None
        if (rsi >= bot.RSI_EXIT) if d > 0 else (rsi <= 100 - bot.RSI_EXIT):
            return 'RSI exit in profit'
        if (macd < sig and rsi >= bot.RSI_MACD_EXIT_MIN) if d > 0 else (macd > sig and rsi <= 100 - bot.RSI_MACD_EXIT_MIN):
            return 'MACD exit in profit'
        return None

    def futures_closed(self, why):
        p = self.s['pos']
        # Prefer last mark price for exit when exchange does not return fill price
        exit_px = None
        try:
            sym = str(p.get('symbol') or '').replace('_', '')
            coin = next((c for c, i in self.bot.COINS.items() if i['symbol'] + 'USDT' == sym), self.s.get('coin'))
            exit_px = self.bot.last_prices.get(coin)
            if exit_px:  # a market close really fills at the bid (closing a long) or the ask (closing a short)
                bid, ask = self.bot.book(coin, exit_px)
                exit_px = bid if int(p.get('side') or 1) > 0 else ask
        except Exception:
            pass
        real = None
        bal0 = p.get('bal0')
        if bal0 is not None:
            try:
                time.sleep(2)  # let the exchange settle the close and the fees
                bal1 = self.futures_balance()[0]
                real = float(bal1) - float(bal0)
                margin = float(p.get('entry') or 0) * float(str(p.get('qty') or 0).lstrip('-')) / max(float(p.get('lev') or 1), 1.0)
                if margin and abs(real) > margin * 2:  # a deposit/withdrawal/transfer happened meanwhile, not a trade result
                    real = None
            except Exception:
                real = None
        self._record_trade(p, exit_px, p.get('qty'), why, pnl=real, pnl_is_net=real is not None)

    def configure(self, coin, budget, stop, tp, lev=1, short=False):
        try:
            budget, stop, tp, lev = float(budget or 0), float(stop), float(tp), int(float(lev or 1))
        except ValueError:
            raise ValueError('یکی از کادرها خالی است یا عدد نیست')
        auto = coin == 'auto'
        if auto:
            coin = self.s['coin']
        with self.lock:
            for bad, why in ((self.s['pos'], 'تا وقتی پوزیشن باز است تنظیمات عوض نمی‌شود'),
                             (coin not in self.bot.COINS, 'ارز نامعتبر است'),
                             (not 1 <= lev <= 50, 'اهرم باید بین ۱ تا ۵۰ باشد'),
                             (not budget >= 0, 'مبلغ خرید نمی‌تواند منفی باشد'),
                             (short and lev == 1, 'شورت فقط با اهرم بیشتر از ۱ ممکن است (اسپات نمی‌تواند شورت کند)'),
                             (lev > 1 and budget == 0, 'با اهرم، مبلغ هر خرید نباید صفر باشد (مثلاً ۲)'),
                             (not 0.5 <= stop <= 10, 'حد ضرر باید بین ۰٫۵ تا ۱۰ درصد باشد'),
                             (not 0.5 <= tp <= 30, 'حد سود باید بین ۰٫۵ تا ۳۰ درصد باشد')):
                if bad:
                    raise ValueError(why)
            self.s.update(coin=coin, budget=budget, stop=stop, tp=tp, lev=lev, short=bool(short), auto=auto, on=False, error='')
            self.save()

    def enable(self):
        with self.lock:
            try:
                account = self.call('GET', '/r/api/v1/account')
                if not account.get('canTrade') or account.get('canWithdraw'):
                    raise RuntimeError('key must allow trading and NOT withdrawal')
                if self.s['auto']:
                    before, error = self.s['coin'], None
                    for coin in self.bot.COINS:  # at least one coin must be tradable with this amount
                        self.s['coin'] = coin
                        try:
                            self.check_tradable()
                            break
                        except Exception as e:
                            error = e
                    else:
                        raise error
                    self.s['coin'] = before
                else:
                    self.check_tradable()
                self.s.update(on=True, error='', listed=self.futures_listed() if self.s['lev'] > 1 else [])
            except Exception as e:
                self.s.update(on=False, error=str(e)[:150])
            self.save()

    def check_tradable(self):
        if self.s['lev'] > 1:
            free = self.futures_free()
            budget = float(self.s.get('budget') or 0)
            if free > 0 and budget > 0 and free < budget * 0.5:
                # Soft warning path: size will be capped by free; only hard-fail if free is tiny
                pass
            if free > 0 and free < 0.2:
                raise RuntimeError(f'کیف اهرم حرفه‌ای فقط {free:.3f} تتر دارد؛ حداقل حدود ۰.۲ لازم است')
            return self.check_order_size()
        need = self.spot_minimum(self.market()[3])
        if self.amount() < need:
            raise RuntimeError(f'حداقل صرافی حدود {need:g} USDT')

    def signals(self):
        """(coin, side) with a signal right now, most extreme RSI first. side 1 = long, -1 = short (futures only)."""
        found = []
        shorts = self.bot.SHORTS_ENABLED and self.s.get('short') and self.s['lev'] > 1
        for coin in (self.bot.COINS if self.s['auto'] else [self.s['coin']]):
            price, hist = self.bot.last_prices.get(coin), self.bot.history.get(coin)
            if not price or not hist:
                continue
            rsi = self.bot.calculate_rsi(hist)
            macd, signal = self.bot.calculate_macd(hist)
            if rsi is None or macd is None:
                continue
            trend = self.bot.trend(coin)
            rsi_min = self.bot.rsi_low(hist, self.bot.RSI_PERIOD, self.bot.RSI_LOOKBACK)
            if rsi_min is not None and rsi_min <= self.bot.ENTRY_RSI and macd > signal and trend == 1:
                found.append((rsi_min, coin, 1))
            elif shorts and rsi >= 100 - self.bot.ENTRY_RSI and macd < signal and trend == -1:
                found.append((100 - rsi, coin, -1))
            elif (shorts and getattr(self.bot, 'MOMENTUM_SHORT', False) and trend == -1 and macd < signal and 20 < rsi < 50
                  and len(hist) >= 10 and price < min(hist[-10:])):
                found.append((50 + rsi, coin, -1))  # breakdown short; sorts after overbought-bounce shorts
        return [(coin, side) for _, coin, side in sorted(found)]

    def diagnose(self):
        """Why the bot is (not) entering right now. Reads memory only, no exchange calls. Returns (gates, per_coin_lines)."""
        s, now, gates = self.s, time.time(), []
        if not all(self.keys()):
            gates.append('کلید API تبدیل ثبت نشده')
        if not s['on']:
            gates.append('ربات خاموش است (دستی متوقف شده یا خطا داده؛ «روشن کردن» بزن)')
        if s['pos']:
            gates.append('یک پوزیشن باز است؛ تا بسته نشود وارد معامله جدید نمی‌شود')
        if s['error']:
            gates.append('خطای ثبت‌شده: ' + str(s['error']))
        wait = 900 - (now - (s.get('last') or 0))
        if wait > 0:
            gates.append(f'فاصلهٔ اجباری بین ورودها: {int(wait // 60)}:{int(wait % 60):02d} دیگر مانده')
        shorts = self.bot.SHORTS_ENABLED and bool(s.get('short')) and s['lev'] > 1
        if not shorts:
            gates.append('شورت غیرفعال است (باید «شورت» روشن و اهرم بیشتر از ۱ باشد)')
        lines = []
        for coin in (self.bot.COINS if s['auto'] else [s['coin']]):
            name = self.bot.COINS[coin]['symbol']
            price, hist = self.bot.last_prices.get(coin), self.bot.history.get(coin)
            if not price or not hist:
                lines.append(f'{name}: قیمت یا تاریخچه هنوز نیامده')
                continue
            rsi = self.bot.calculate_rsi(hist)
            macd, sig = self.bot.calculate_macd(hist)
            if rsi is None or macd is None or sig is None:
                lines.append(f'{name}: تاریخچه برای RSI/MACD کافی نیست ({len(hist)} کندل)')
                continue
            trend = self.bot.trend(coin)
            low10 = min(hist[-10:])
            tname = {1: 'صعودی', -1: 'نزولی', 0: 'نامشخص (کندل ۱۵د کهنه یا کم)'}.get(trend, '؟')
            facts = f'RSI {rsi:.0f} (کمینهٔ اخیر {self.bot.rsi_low(hist, self.bot.RSI_PERIOD, self.bot.RSI_LOOKBACK):.0f}) · MACD {"بالای" if macd > sig else "زیر"} سیگنال · روند {tname} · قیمت {"زیر" if price < low10 else "بالای"} کف ۱۰ کندل'
            rsi_min = self.bot.rsi_low(hist, self.bot.RSI_PERIOD, self.bot.RSI_LOOKBACK)
            if rsi_min is not None and rsi_min <= self.bot.ENTRY_RSI and macd > sig and trend == 1:
                verdict = '✅ سیگنال لانگ'
            elif rsi >= 100 - self.bot.ENTRY_RSI and macd < sig and trend == -1:
                verdict = '✅ سیگنال شورت (برگشت)' if shorts else '⛔ سیگنال شورت ولی شورت غیرفعال'
            elif (getattr(self.bot, 'MOMENTUM_SHORT', False) and trend == -1 and macd < sig and 20 < rsi < 50 and price < low10):
                verdict = '✅ سیگنال شورت (شکست)' if shorts else '⛔ سیگنال شورت ولی شورت غیرفعال'
            else:
                miss = []
                if trend == -1:
                    if not macd < sig: miss.append('MACD هنوز زیر سیگنال نیست')
                    if not 20 < rsi < 50 and not rsi >= 70: miss.append('RSI بیرون محدودهٔ ۲۰ تا ۵۰')
                    if not price < low10: miss.append('قیمت هنوز زیر کف ۱۰ کندل نرفته')
                elif trend == 1:
                    if not (rsi_min is not None and rsi_min <= self.bot.ENTRY_RSI): miss.append(f'RSI در {self.bot.RSI_LOOKBACK} کندل اخیر به ≤ {self.bot.ENTRY_RSI} نرسیده (کمترین {rsi_min:.0f})')
                    if not macd > sig: miss.append('MACD هنوز بالای سیگنال نیست')
                else:
                    miss.append('روند ۱۵د نامشخص است')
                verdict = '— بدون سیگنال: ' + '، '.join(miss)
            lines.append(f'{name}: {verdict} | {facts}')
        return gates, lines

    def spot_minimum(self, minimum):
        """The stop sell must still be above the exchange minimum, or it is rejected."""
        return minimum * (1 + self.s['stop'] / 100 + 0.01)

    def halt(self, why):
        """Uncertain state: never retry an order, stop and ask the owner to look."""
        self.s.update(on=False, error=why[:150])
        self.say('HALTED, check Tabdeal by hand: ' + why[:150])

    def buy(self, side=1):
        if self.s['lev'] > 1:
            return self.futures_buy(side)
        symbol, step, tick, minimum = self.market()
        cid = f'pt{int(time.time())}'
        amount = self.amount()
        if amount < self.spot_minimum(minimum):
            raise RuntimeError('balance too small')
        self.s.update(last=time.time(), pos={'symbol': symbol, 'cid': cid, 'ready': False, 'opened': time.time()})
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
        if not p:
            return
        if float(p.get('lev') or 1) > 1:
            err = None
            try:
                self.call('DELETE', '/fapi/v1/position', symbol=p['symbol'])
            except Exception as e:
                err = e
            # Always record locally even if the exchange call failed (may already be closed)
            self.futures_closed(why if not err else f'{why} ({err})')
            return
        try:
            self.call('DELETE', '/api/v1/orderList', symbol=p['symbol'], listClientOrderId=p['cid'] + 'o')
        except Exception:
            pass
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
                    if p.get('lev', 1) > 1:
                        try:
                            ex_pos = self.position(p['symbol'])
                        except Exception as e:
                            # API down / wrong path: keep tracking, show error, do not abandon the position
                            self.s['error'] = f'position sync: {e}'[:150]
                            self.save()
                            return
                        if not ex_pos:
                            return self.futures_closed('closed on exchange (stop, target or liquidation)')
                        # refresh qty/entry from exchange while we manage it
                        try:
                            amt = abs(float(ex_pos.get('positionAmt') or 0))
                            if amt:
                                p['qty'] = str(amt)
                            ep = float(ex_pos.get('entryPrice') or ex_pos.get('avgPrice') or 0)
                            if ep:
                                p['entry'] = ep
                            if ex_pos.get('id') or ex_pos.get('positionId'):
                                p['id'] = ex_pos.get('id') or ex_pos.get('positionId')
                        except (TypeError, ValueError):
                            pass
                        price = self.bot.last_prices.get(coin)
                        short = p.get('side', 1) < 0
                        if signals_fresh:
                            why = self.rules_step(p, coin, price)
                            if why:
                                return self.close(why)
                        if signals_fresh and price and not p.get('manual') and (price > float(p['stop']) * 1.002 if short else price < float(p['stop']) * 0.998):
                            self.close('price rose through the stop' if short else 'price fell through the stop')
                        return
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
                if not signals_fresh or time.time() - self.s['last'] <= 900:
                    return
                failed = None
                for name, side in self.signals():
                    self.s['coin'] = name
                    try:
                        self.check_tradable()  # skip a coin this amount cannot buy
                    except Exception as e:
                        failed = e
                        continue
                    self.checked = 0
                    try:
                        return self.buy(side)
                    except Exception as e:
                        if self.s['pos']:  # an order may have been sent: stop here
                            raise
                        failed = e  # e.g. this market does not allow the chosen leverage
                if failed:
                    raise failed
            except Exception as e:
                if self.s['pos']:
                    self.halt(str(e))
                else:
                    self.s['error'], self.s['last'] = str(e)[:150], time.time()
                    self.save()
