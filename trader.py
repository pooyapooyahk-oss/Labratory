"""PaperTrader engine (paper trading only)."""
import math
import time
import json
import os
import threading
import tempfile
import re
from datetime import datetime
from io import StringIO
import requests
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

class PaperTrader:
    COINS = {
        'bitcoin': {'symbol': 'BTC'}, 'ethereum': {'symbol': 'ETH'},
        'solana': {'symbol': 'SOL'}, 'ripple': {'symbol': 'XRP'},
        'binancecoin': {'symbol': 'BNB'}, 'tron': {'symbol': 'TRX'},
        'dogecoin': {'symbol': 'DOGE'}, 'avalanche-2': {'symbol': 'AVAX'},
        'near': {'symbol': 'NEAR'}, 'cardano': {'symbol': 'ADA'}
    }
    USD_IRT_RATE = 270000.0  # Fallback IRT per USD; Tabdeal USDT/IRT rate is preferred.
    LEVERAGE = 3.0
    TRADE_FEE_PCT = 0.001  # taker fee (market orders, stop-loss); Tabdeal really charges ~0.1% per side
    MAKER_FEE_PCT = 0.0002  # maker fee (resting limit orders); used only while maker mode is on
    FX_MAX_STEP = 0.02  # USDT/IRT cannot move more than 2% between two polls unless the move repeats
    PRICE_MAX_STEP = 0.04  # a coin cannot move more than 4% between two polls unless the move repeats
    CONFIRM_POLLS = 3  # a jump bigger than the limits above is believed only when it shows up this many polls in a row
    FX_MAX_AGE_SECONDS = 900  # no fresh USDT/IRT rate for this long: stop pricing (and trading) rather than guess
    ENTRY_TTL_SECONDS = 120  # maker mode: an entry order the price never reaches is cancelled after this
    EXIT_TTL_SECONDS = 60  # maker mode: same for a non-urgent (RSI/MACD) exit order
    BUY_COOLDOWN_SECONDS = 180
    # Max share of a coin's budget lost if the stop is hit. None = original sizing.
    RISK_PROFILES = {'current': None, 'low': 0.05, 'medium': 0.10, 'high': 0.20}
    ALLOWED_LEVERAGES = (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100)
    MAINTENANCE_MARGIN_PCT = 0.005
    EXIT_FEE_PCT = 0.001
    DCA_MULTIPLIER = 1.3
    TOTAL_STARTING_CAPITAL = 10000.0
    INITIAL_CAPITAL = TOTAL_STARTING_CAPITAL
    ALLOCATION_PCT = 0.85
    BASE_ALLOCATION_PCT = ALLOCATION_PCT  # Fraction of available cash budgeted per entry (tune 0.50-0.95).
    MIN_CASH_BUFFER_PCT = 0.05  # Keep at least 5% of available cash uncommitted for costs/slippage.
    MIN_SPEND_USD = 2.0  # Ignore dust entries
    SHORTS_ENABLED = True  # master switch: True = shorts allowed when allow_short is on
    MOMENTUM_SHORT = True  # also SHORT a breakdown in a 15m downtrend (not only an overbought bounce)
    ENTRY_RSI = 35  # LONG entry when RSI <= ENTRY_RSI (was 30: too strict); SHORT mirrored (>= 100 - ENTRY_RSI)
    RSI_EXIT = 70  # RSI exit (long >= 70, short <= 30), only when already in profit
    RSI_MACD_EXIT_MIN = 60  # MACD exit only if RSI is also stretched (long >= 60, short <= 40) and the trade is green (was 50)
    EXIT_PROFIT_MULT = 2.0  # RSI/MACD exits need a price move of EXIT_PROFIT_MULT x (fees + slippage), so the exit leaves real net profit
    BREAKEVEN_R = 1.0  # after +1R favorable move, stop at least at entry
    TP_R = 2.0  # take-profit at +2R from entry (R = entry - stop distance)
    INDICATOR_EXITS = False  # RSI / MACD exits are OFF: positions close by stop (fixed then trailing) or take-profit only
    ATR_CANDLES = 48  # volatility window (closed candles of CANDLE_INTERVAL; 48 x 5m = 4h)
    STOP_ATR_MULT = 6.0  # stop distance = STOP_ATR_MULT x the coin's mean candle-to-candle move
    MIN_STOP_PCT = 0.006  # never tighter than 0.6% (round-trip fees are ~0.2%)
    TRAIL_MIN_PCT = 0.004  # trailing stop sits at least 0.4% behind the best price
    TRAIL_STOP_FRAC = 0.5  # ...or half the stop distance, whichever is larger
    # Round-trip fee buffer: do not call a trade "in profit" until price clears fees
    FEE_BUFFER_PCT = 0.0015  # minimum buffer only; the real buffer is fee_buffer() = entry fee + exit fee + slippage
    SLIPPAGE_PCT = 0.0005  # extra price margin so 'in profit' is still in profit after a real market fill
    STATE_FILE = os.path.join(os.environ.get('DATA_DIR') or os.path.dirname(os.path.abspath(__file__)), 'portfolio_state.json')
    MIN_REQUIRED_FOR_MACD = 34  # MACD (12, 26, 9) warm-up samples
    HISTORY_LIMIT = 200  # Retain enough samples for stable RSI and MACD
    RSI_PERIOD = 14  # Standard 14-period RSI
    RSI_LOOKBACK = 10  # LONG entry: RSI must have dipped to ENTRY_RSI or lower within the last RSI_LOOKBACK candles
    CANDLE_INTERVAL = '5m'  # candle size used for RSI/MACD (the trend filter stays on 15m)
    KEEP_TRADES = 10  # always stay in the app (UI history)
    ARCHIVE_BATCH = 10  # oldest batch archived after limit
    HISTORY_TRADES_LIMIT = 10  # keep only the last 10 closed trades in the app
    @classmethod
    def stop_distance_fraction(cls, leverage):
        leverage = float(leverage)
        # Position leverage can be fractional after weighted averaging during DCA,
        # even though user-selectable leverage settings are whole-number steps.
        if (not math.isfinite(leverage) or leverage < min(cls.ALLOWED_LEVERAGES)
                or leverage > max(cls.ALLOWED_LEVERAGES)):
            raise ValueError("Unsupported leverage")
        distance = (1.0 / leverage - cls.MAINTENANCE_MARGIN_PCT - cls.EXIT_FEE_PCT) / 2.0
        if distance <= 0:
            raise ValueError("Stop distance must be positive")
        # Floor: avoid absurdly tight stops on 50–100x that stop-hunt every tick
        return max(distance, 0.004)

    def dynamic_stop_distance(self, coin, leverage):
        """Per-coin stop distance from its own recent volatility, between MIN_STOP_PCT and the liquidation-safe maximum."""
        cap = self.stop_distance_fraction(leverage)
        prices = (self.history.get(coin) or [])[-(self.ATR_CANDLES + 1):]
        if len(prices) < 15:
            return cap
        moves = [abs(prices[i] / prices[i - 1] - 1.0) for i in range(1, len(prices)) if prices[i - 1] > 0]
        if not moves:
            return cap
        return min(cap, max(self.MIN_STOP_PCT, self.STOP_ATR_MULT * sum(moves) / len(moves)))

    def trail_stop(self, entry, best, d, risk):
        """Initial stop until the price has run far enough to cover fees plus the trailing distance; after that the stop
        follows the best price at the trailing distance, so it always locks in a net profit (long: higher, short: lower)."""
        initial = entry - d * risk
        trail_px = max(self.TRAIL_MIN_PCT * entry, self.TRAIL_STOP_FRAC * risk)
        if d * (best - entry) < entry * self.fee_buffer() + trail_px:
            return initial
        trailed = best - d * trail_px
        return max(initial, trailed) if d > 0 else min(initial, trailed)

    def stop_price(self, entry, leverage):
        entry = float(entry)
        if not math.isfinite(entry) or entry <= 0:
            raise ValueError("Entry must be a finite positive price")
        return entry * (1.0 - self.stop_distance_fraction(leverage))

    def __init__(self, initial_capital=None):
        self.lock = threading.RLock()
        self.console = Console()
        self.session = requests.Session()
        self.session.headers.update({'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'})
        self.last_prices = {}
        self.stop_alert = ''
        self.loop_count = 0
        self.last_successful_source = 'tabdeal'
        self.LEVERAGE = 3.0
        if initial_capital is not None:
            if not math.isfinite(float(initial_capital)) or float(initial_capital) <= 0:
                raise ValueError('initial_capital must be a finite positive amount')
            self.INITIAL_CAPITAL = float(initial_capital)
        self.trend_candles = {}  # coin -> (15m closes, last close time)
        self.stop_dist = {}  # coin -> stop distance (fraction of entry) fixed when the position opened
        self.books = {}  # coin -> (best bid, best ask) in USD from the last price fetch
        self.pending_entry = {}  # maker mode: resting entry orders (short-lived, not saved)
        self.pending_exit = {}  # maker mode: resting exit orders (short-lived, not saved)
        self.fx_rate = None  # last trusted USDT/IRT rate
        self.fx_at = 0.0
        self.fx_pending = [0.0, 0]  # a suspicious new rate and how many polls in a row it was seen
        self.price_pending = {}  # coin -> polls in a row with a suspicious jump
        self.rejected = 0  # bad ticks ignored since start
        self.paused = False  # paper trading stopped; prices keep updating for the real bot
        self.load_state()

    def save_state(self):
        with self.lock:
            state_data = {'cash': self.cash, 'holdings': self.holdings, 'buy_price': self.buy_price, 'highest_price': self.highest_price, 'history': self.history, 'trades': self.trades, 'loop_count': self.loop_count, 'leverage': self.LEVERAGE, 'position_leverage': self.position_leverage, 'last_buy_time': self.last_buy_time, 'position_entry_time': self.position_entry_time, 'position_entry_fees': self.position_entry_fees, 'position_margin': self.position_margin, 'side': self.side, 'entry_info': self.entry_info, 'risk_profile': self.risk_profile, 'fee_pct': self.TRADE_FEE_PCT, 'max_open': self.max_open, 'orders': self.orders, 'archived': self.archived, 'withdraw_mode': self.withdraw_mode, 'disabled': sorted(self.disabled), 'maker_mode': self.maker_mode, 'maker_fee_pct': self.MAKER_FEE_PCT, 'maker_stats': self.maker_stats, 'fx_rate': self.fx_rate, 'allow_short': self.allow_short, 'stop_dist': self.stop_dist}
            directory = os.path.dirname(os.path.abspath(self.STATE_FILE))
            temp_path = None
            try:
                fd, temp_path = tempfile.mkstemp(prefix='.papertrader-', suffix='.tmp', dir=directory)
                with os.fdopen(fd, 'w', encoding='utf-8') as f:
                    json.dump(state_data, f, ensure_ascii=False, indent=4)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(temp_path, self.STATE_FILE)
            except Exception:
                if temp_path:
                    try: os.unlink(temp_path)
                    except OSError: pass

    def set_leverage(self, leverage):
        with self.lock:
            leverage = int(leverage)
            if leverage not in self.ALLOWED_LEVERAGES:
                raise ValueError(f'Leverage must be one of {self.ALLOWED_LEVERAGES}')
            self.LEVERAGE = float(leverage)
            self.save_state()

    def set_options(self, risk_profile, fee_percent, max_open):
        fee = float(fee_percent) / 100.0
        max_open = int(max_open)
        if (risk_profile not in self.RISK_PROFILES or not 0 <= fee <= 0.01
                or not 0 <= max_open <= len(self.COINS)):
            raise ValueError('Invalid settings')
        with self.lock:
            self.risk_profile, self.TRADE_FEE_PCT, self.max_open = risk_profile, fee, max_open
            self.save_state()

    def set_maker(self, enabled, fee_percent):
        """Switch maker mode on/off (off = the original taker behaviour) and set the maker fee."""
        fee = float(fee_percent) / 100.0
        if not 0 <= fee <= 0.01:
            raise ValueError('Invalid maker fee')
        with self.lock:
            self.MAKER_FEE_PCT = fee
            self.maker_mode = bool(enabled)
            self.pending_entry.clear()  # resting orders never survive a mode change
            self.pending_exit.clear()
            self.save_state()

    def fee_rate(self, kind):
        """Maker fee for 'entry' and 'tp' while maker mode is on; the taker fee for everything else."""
        if self.maker_mode and kind in ('entry', 'tp'):
            return float(self.MAKER_FEE_PCT)
        return float(self.TRADE_FEE_PCT)

    observed_fee_pct = 0.0  # real per-side fee measured from the exchange wallet after real closes (set by live.py)

    def decision_fee(self, kind):
        """Fee used for DECISIONS (profit gate, take-profit): never lower than the fee really paid on the exchange."""
        rate = self.fee_rate(kind)
        if self.observed_fee_pct and not (self.maker_mode and kind in ('entry', 'tp')):
            rate = max(rate, float(self.observed_fee_pct))
        return rate

    def fee_buffer(self, exit_kind='sl'):
        """Price move (fraction of entry) that pays entry fee + exit fee + slippage, from the CURRENT fee settings."""
        return max(self.FEE_BUFFER_PCT,
                   self.decision_fee('entry') + self.decision_fee(exit_kind) + self.SLIPPAGE_PCT)

    def exit_price_now(self, coin, price):
        """Price a market close would really get: bid when closing a long, ask when closing a short."""
        bid, ask = self.book(coin, price)
        return bid if self.side.get(coin, 1) > 0 else ask

    def book(self, coin, price):
        """(best bid, best ask) of the last fetch; the mid price on both sides if unknown."""
        return self.books.get(coin, (price, price))

    def risk_margin_cap(self, coin, leverage):
        """Margin that may still be added so a stop-out loses at most R of the coin's budget.

        cap = equity * R / (leverage * (stop_distance + 2 * fee)) - margin_in_use
        """
        risk = self.RISK_PROFILES[self.risk_profile]
        if risk is None:
            return float('inf')
        used = self.position_margin[coin] if self.holdings[coin] > 0 else 0.0
        loss_per_margin = leverage * (self.stop_distance_fraction(leverage) + self.fee_rate('entry') + self.fee_rate('sl'))
        return max(0.0, (self.cash[coin] + used) * risk / loss_per_margin - used)

    def log_order(self, coin, action, side, quantity, price, borrow, stop=None, tp=None, otype='MARKET'):
        """Record the margin order a live mode would need. Nothing is sent to the exchange."""
        params = {'symbol': self.COINS[coin]['symbol'] + 'USDT', 'side': side, 'type': otype,
                  'quantity': round(quantity, 8), 'borrow_quantity': round(max(borrow, 0.0), 8)}
        if otype != 'MARKET':
            params.update(price=price, timeInForce='GTC')
        self.orders = (self.orders + [{'time': time.time(), 'action': action, 'price': price,
                                       'stop': stop, 'tp': tp, 'params': params}])[-100:]

    def _drop_trades(self, old):
        """Remove closed trades but keep their totals."""
        for t in old:
            net = t.get('net_pnl') or 0.0
            self.archived['count'] += 1
            self.archived['net'] += net
            self.archived['fee'] += t.get('total_fees') or 0.0
            self.archived['wins'] += net > 0
        ids = {t.get('id') for t in old}
        self.trades = [t for t in self.trades if t.get('id') not in ids]

    def archive_batch(self):
        """Oldest batch that may leave the app, or [] while there are too few."""
        with self.lock:
            if len(self.trades) < self.KEEP_TRADES + self.ARCHIVE_BATCH:
                return []
            return self.trades[:self.ARCHIVE_BATCH]

    def drop_archived(self, batch):
        with self.lock:
            self._drop_trades(batch)
            self.save_state()

    def set_withdraw_mode(self, enabled):
        with self.lock:
            self.withdraw_mode = bool(enabled)
            self.save_state()

    def toggle_coin(self, coin):
        if coin not in self.COINS:
            raise ValueError('Unknown coin')
        with self.lock:
            self.disabled ^= {coin}
            self.save_state()

    def sell_coin(self, coin):
        """Close one open position at the last price."""
        if coin not in self.COINS:
            raise ValueError('Unknown coin')
        with self.lock:
            price = self.last_prices.get(coin) or self.buy_price.get(coin)
            return bool(price) and self.close_position(coin, float(price), 'Manual close')

    def load_state(self):
        defaults = {c: self.INITIAL_CAPITAL / len(self.COINS) for c in self.COINS}
        self.cash = defaults.copy()
        self.holdings = {c: 0.0 for c in self.COINS}
        self.buy_price = {c: 0.0 for c in self.COINS}
        self.highest_price = {c: 0.0 for c in self.COINS}
        self.history = {c: [] for c in self.COINS}
        self.side = {c: 1 for c in self.COINS}
        self.entry_info = {}  # why each open position was entered
        self.trades = []
        self.orders = []  # dry-run orders: built and logged, never sent
        self.archived = {'count': 0, 'net': 0.0, 'fee': 0.0, 'wins': 0}  # totals of removed trades
        self.loop_count = 0
        self.risk_profile = 'current'
        self.max_open = 0  # 0 = no limit
        self.allow_short = False  # paper short selling, off until switched on
        self.maker_mode = False  # False = the original behaviour: market orders, taker fee
        self.maker_stats = {'entry_filled': 0, 'entry_expired': 0, 'exit_filled': 0, 'exit_expired': 0}
        self.withdraw_mode = False  # True: no new entries or adds, exits still run
        self.disabled = set()  # coins switched off: no new entries or adds, exits still run
        self.position_leverage = {c: 3.0 for c in self.COINS}
        self.last_buy_time = {c: 0.0 for c in self.COINS}
        self.position_entry_time = {c: 0.0 for c in self.COINS}
        self.position_entry_fees = {c: 0.0 for c in self.COINS}
        self.position_margin = {c: 0.0 for c in self.COINS}
        try:
            with open(self.STATE_FILE, 'r', encoding='utf-8') as f:
                data = json.load(f)
            if not isinstance(data, dict): return
            self.cash.update(data.get('cash', {}))
            self.holdings.update(data.get('holdings', {}))
            self.side.update(data.get('side', {}))
            self.entry_info.update(data.get('entry_info', {}))
            self.buy_price.update(data.get('buy_price', {}))
            self.highest_price.update(data.get('highest_price', {}))
            self.history.update({c: list(data.get('history', {}).get(c, []))[-self.HISTORY_LIMIT:] for c in self.COINS})
            self.trades = data.get('trades', [])[-self.HISTORY_TRADES_LIMIT:]
            self.loop_count = data.get('loop_count', 0)
            if data.get('risk_profile') in self.RISK_PROFILES:
                self.risk_profile = data['risk_profile']
            self.TRADE_FEE_PCT = float(data.get('fee_pct', self.TRADE_FEE_PCT))
            self.max_open = int(data.get('max_open', 0))
            self.maker_mode = bool(data.get('maker_mode', False))
            self.allow_short = bool(data.get('allow_short', False))
            self.stop_dist = {c: float(v) for c, v in (data.get('stop_dist') or {}).items() if c in self.COINS and v}
            self.fx_rate = float(data.get('fx_rate') or 0.0) or None
            self.MAKER_FEE_PCT = float(data.get('maker_fee_pct', self.MAKER_FEE_PCT))
            self.maker_stats.update({k: int(v) for k, v in data.get('maker_stats', {}).items() if k in self.maker_stats})
            self.orders = data.get('orders', [])[-100:]
            self.withdraw_mode = bool(data.get('withdraw_mode', False))
            self.disabled = set(data.get('disabled', [])) & set(self.COINS)
            self.archived.update(data.get('archived', {}))
            lev = data.get('leverage', 3)
            self.LEVERAGE = float(lev) if float(lev) in self.ALLOWED_LEVERAGES else 3.0
            saved_position_leverage = data.get('position_leverage', {})
            for c, value in saved_position_leverage.items():
                try:
                    candidate = float(value)
                    if c in self.COINS and candidate in self.ALLOWED_LEVERAGES:
                        self.position_leverage[c] = candidate
                except (TypeError, ValueError, OverflowError):
                    pass
            self.position_entry_time.update(data.get('position_entry_time', {}))
            self.position_entry_fees.update(data.get('position_entry_fees', {}))
            self.position_margin.update(data.get('position_margin', {}))
            for c in self.COINS:
                if self.holdings[c] > 0 and not self.position_margin[c]:
                    self.position_margin[c] = self.holdings[c] * self.buy_price[c] / max(self.position_leverage[c], 1e-12)
            self.last_buy_time.update({c: float(t) for c, t in data.get('last_buy_time', {}).items() if c in self.COINS})
            for c in self.COINS:
                if self.holdings.get(c, 0) and c not in data.get('position_leverage', {}): self.position_leverage[c] = 3.0
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            pass

    @staticmethod
    def _depth_payload(payload):
        """Unwrap common API envelopes; timestamps/moment fields are optional."""
        data = payload
        for _ in range(3):
            if not isinstance(data, dict):
                break
            if 'bids' in data or 'asks' in data:
                return data
            nested = data.get('data')
            if isinstance(nested, (dict, list)):
                data = nested
                continue
            # Some APIs wrap the book under result/response.
            nested = data.get('result') or data.get('response')
            if isinstance(nested, (dict, list)):
                data = nested
                continue
            break
        return data if isinstance(data, dict) else {}

    @staticmethod
    def _best_depth_price(levels, side):
        """Return a finite positive best price from array or object level formats."""
        if not isinstance(levels, (list, tuple)):
            return None
        valid = []
        for level in levels:
            raw = None
            if isinstance(level, dict):
                raw = level.get('price', level.get('rate', level.get('p')))
            elif isinstance(level, (list, tuple)) and level:
                raw = level[0]
            elif isinstance(level, (int, float, str)):
                raw = level
            try:
                value = float(raw)
                if math.isfinite(value) and value > 0:
                    valid.append(value)
            except (TypeError, ValueError, OverflowError):
                continue
        if not valid:
            return None
        return max(valid) if side == 'bid' else min(valid)

    def accept_fx(self, fetched):
        """Trusted USDT/IRT rate. The old fixed fallback (270000 IRT per USD) turned one failed or odd request into
        a ~9% jump of every coin at once, which stopped several shorts out at a fake price. Now the last good rate
        is kept, and a sudden jump must repeat on CONFIRM_POLLS polls in a row before it is believed."""
        now = time.time()
        if fetched is not None:
            last = self.fx_rate
            if last is None or abs(fetched / last - 1.0) <= self.FX_MAX_STEP:
                self.fx_rate, self.fx_at, self.fx_pending = fetched, now, [0.0, 0]
            else:
                cand, count = self.fx_pending
                count = count + 1 if cand and abs(fetched / cand - 1.0) <= 0.01 else 1
                self.fx_pending = [fetched, count]
                self.rejected += 1
                if count >= self.CONFIRM_POLLS:  # a real, repeated move: coin prices follow it at once
                    self.fx_rate, self.fx_at, self.fx_pending = fetched, now, [0.0, 0]
                    self.price_pending = {c: self.CONFIRM_POLLS for c in self.COINS}
        if self.fx_rate and now - self.fx_at <= self.FX_MAX_AGE_SECONDS:
            return self.fx_rate
        return None

    def get_prices_tabdeal(self):
        """Fetch best bid/ask midpoint from Tabdeal IRT books (without requiring timestamps)."""
        prices = {}
        fx_rate = None
        try:
            fx_response = self.session.get('https://api1.tabdeal.org/r/api/v1/depth',
                                           params={'symbol': 'USDTIRT'}, timeout=6)
            fx_response.raise_for_status()
            fx_data = self._depth_payload(fx_response.json())
            fx_bid = self._best_depth_price(fx_data.get('bids'), 'bid')
            fx_ask = self._best_depth_price(fx_data.get('asks'), 'ask')
            fx_rate = (fx_bid + fx_ask) / 2 if fx_bid is not None and fx_ask is not None else fx_bid or fx_ask
            if fx_rate is not None and not (math.isfinite(fx_rate) and fx_rate > 0):
                fx_rate = None
        except Exception:
            fx_rate = None
        rate = self.accept_fx(fx_rate)
        if rate is None:
            self.books = {}
            return prices  # no trustworthy USDT/IRT rate: no prices, so the bot never trades on a wrong conversion

        url = 'https://api1.tabdeal.org/r/api/v1/depth'
        books = {}
        for coin, info in self.COINS.items():
            try:
                response = self.session.get(url, params={'symbol': info['symbol'] + 'IRT'}, timeout=6)
                response.raise_for_status()
                data = self._depth_payload(response.json())
                bid = self._best_depth_price(data.get('bids'), 'bid')
                ask = self._best_depth_price(data.get('asks'), 'ask')
                # Midpoint is preferred; a single valid side is a safe fallback.
                price = (bid + ask) / 2 if bid is not None and ask is not None else bid or ask
                usd_price = price / rate if price is not None and rate > 0 else None
                if usd_price is not None and math.isfinite(usd_price) and usd_price > 0:
                    ref = self.last_prices.get(coin)
                    if ref and abs(usd_price / ref - 1.0) > self.PRICE_MAX_STEP:
                        self.price_pending[coin] = self.price_pending.get(coin, 0) + 1
                        self.rejected += 1
                        if self.price_pending[coin] < self.CONFIRM_POLLS:
                            continue  # looks like a bad tick: skip this coin for now
                    self.price_pending.pop(coin, None)
                    prices[coin] = usd_price
                    if bid is not None and ask is not None:
                        books[coin] = (bid / rate, ask / rate)
            except Exception:
                # A malformed or unavailable book for one coin must not discard others.
                continue
        self.books = books
        return prices

    def get_prices(self):
        try:
            prices = self.get_prices_tabdeal()
            if len(prices) >= len(self.COINS) * 0.7:
                self.last_successful_source = 'tabdeal'
                return prices, 'Source: Tabdeal (USD)'
            return {}, f'Tabdeal returned too few prices ({len(prices)}/{len(self.COINS)})'
        except Exception as e:
            return {}, f'Tabdeal price source failed: {str(e)[:80]}'

    def seed_history_from_binance(self, limit=120):
        """Fill RSI/MACD history from public Binance 1m closes so the bot does not wait for live ticks."""
        # coin id -> Binance USDT symbol
        sym_map = {
            'bitcoin': 'BTCUSDT', 'ethereum': 'ETHUSDT', 'solana': 'SOLUSDT', 'ripple': 'XRPUSDT',
            'binancecoin': 'BNBUSDT', 'tron': 'TRXUSDT', 'dogecoin': 'DOGEUSDT',
            'avalanche-2': 'AVAXUSDT', 'near': 'NEARUSDT', 'cardano': 'ADAUSDT',
        }
        need = self.MIN_REQUIRED_FOR_MACD + 5
        filled = 0
        with self.lock:
            already_ok = all(len(self.history.get(c, [])) >= need for c in self.COINS)
        if already_ok:
            with self.lock:
                self.loop_count = max(self.loop_count, need)
            return f'History already warm ({need}+ samples)'
        for coin, symbol in sym_map.items():
            try:
                r = self.session.get(
                    'https://api.binance.com/api/v3/klines',
                    params={'symbol': symbol, 'interval': self.CANDLE_INTERVAL, 'limit': int(limit)},
                    timeout=10,
                )
                r.raise_for_status()
                rows = r.json()
                closes = []
                for row in rows:
                    try:
                        px = float(row[4])
                        if math.isfinite(px) and px > 0:
                            closes.append(px)
                    except (TypeError, ValueError, IndexError):
                        continue
                if len(closes) < need:
                    continue
                with self.lock:
                    # Keep any newer live ticks; prefer seeded history when cold
                    if len(self.history.get(coin, [])) < need:
                        self.history[coin] = closes[-self.HISTORY_LIMIT:]
                        if closes:
                            self.last_prices[coin] = closes[-1]
                        filled += 1
            except Exception:
                continue
        with self.lock:
            lengths = [len(self.history.get(c, [])) for c in self.COINS]
            warm = min(lengths) if lengths else 0
            self.loop_count = max(self.loop_count, warm)
            self.save_state()
        return f'Seeded history for {filled}/{len(sym_map)} coins from Binance {self.CANDLE_INTERVAL} (warm={warm})'

    @staticmethod
    def calculate_rsi(prices, period=14):
        """Standard Wilder RSI over the whole price history (smoothed averages, not just the last 14 changes)."""
        series = PaperTrader._rsi_series(prices, period)
        return series[-1] if series else None

    @staticmethod
    def _rsi_series(prices, period=14):
        if period < 1 or len(prices) < period + 1:
            return []
        changes = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
        gain = sum(max(c, 0.0) for c in changes[:period]) / period
        loss = sum(max(-c, 0.0) for c in changes[:period]) / period

        def value(g, l):
            if g == 0.0 and l == 0.0:
                return 50.0
            if l == 0.0:
                return 100.0
            return 100.0 - 100.0 / (1.0 + g / l)
        out = [value(gain, loss)]
        for c in changes[period:]:
            gain = (gain * (period - 1) + max(c, 0.0)) / period
            loss = (loss * (period - 1) + max(-c, 0.0)) / period
            out.append(value(gain, loss))
        return out

    @staticmethod
    def rsi_low(prices, period=14, lookback=10):
        """Lowest RSI of the last `lookback` candles (the dip may be a few candles old by the time MACD turns up)."""
        series = PaperTrader._rsi_series(prices, period)
        return min(series[-lookback:]) if series else None

    @staticmethod
    def calculate_sma(prices, period=20):
        if len(prices) < period:
            return None
        return sum(prices[-period:]) / period

    @staticmethod
    def calculate_macd(prices, fast=12, slow=26, signal_period=9):
        min_required = slow + signal_period - 1
        if len(prices) < min_required:
            return (None, None)

        def get_ema_series(data, period):
            k = 2.0 / (period + 1)
            ema = sum(data[:period]) / period
            ema_series = [ema]
            for val in data[period:]:
                ema = val * k + ema * (1.0 - k)
                ema_series.append(ema)
            return ema_series
        ema_fast = get_ema_series(prices, fast)
        ema_slow = get_ema_series(prices, slow)
        offset = slow - fast
        aligned_fast = ema_fast[offset:]
        macd_line = [f - s for f, s in zip(aligned_fast, ema_slow)]
        if len(macd_line) < signal_period:
            return (None, None)
        signal_line_series = get_ema_series(macd_line, signal_period)
        return (macd_line[-1], signal_line_series[-1])

    @staticmethod
    def format_trade_side(side, leverage=None):
        """Normalize side labels while retaining an existing or explicit leverage."""
        raw = str(side or '').strip()
        upper = raw.upper()
        match = re.search(r'(?:(?:\(|\b)(\d+(?:\.\d+)?)\s*[X×](?:\)|\b))', raw, re.I)
        if leverage is None and match:
            try:
                leverage = float(match.group(1))
            except (TypeError, ValueError):
                leverage = None
        try:
            leverage = float(leverage) if leverage is not None else 3.0
            if not math.isfinite(leverage) or leverage <= 0:
                leverage = 3.0
        except (TypeError, ValueError, OverflowError):
            leverage = 3.0
        if 'BUY' in upper or 'LONG' in upper:
            direction = 'BUY'
        elif 'SELL' in upper or 'SHORT' in upper:
            direction = 'SELL'
        else:
            direction = 'SELL'
        return f'{direction} ({leverage:g}x)'

    def record_trade(self, coin, side, quantity, price, reason, leverage=None, fee=None, net_pnl=None, net_proceeds=None):
        with self.lock:
            normalized = self.format_trade_side(side, leverage)
            trade = {'id': time.time_ns(), 'time': datetime.now().strftime('%H:%M:%S'),
                     'coin': self.COINS[coin]['symbol'], 'side': normalized,
                     'quantity': quantity, 'price': price, 'value': quantity * price,
                     'reason': reason, 'leverage': leverage or self.position_leverage.get(coin, self.LEVERAGE),
                      'fee': float(fee or 0.0), 'net_pnl': net_pnl, 'net_proceeds': net_proceeds}
            self.trades.append(trade)
            overflow = self.trades[:-self.HISTORY_TRADES_LIMIT]
            if overflow:
                self._drop_trades(overflow)
            self.save_state()

    def risk_per_unit(self, coin):
        """Price distance from entry to initial stop (1R)."""
        entry = float(self.buy_price.get(coin, 0.0) or 0.0)
        if entry <= 0:
            return 0.0
        lev = float(self.position_leverage.get(coin, self.LEVERAGE) or self.LEVERAGE)
        dist = self.stop_dist.get(coin) or self.stop_distance_fraction(lev)
        return max(0.0, entry * dist)

    def take_profit_price(self, coin):
        """Take-profit at TP_R * risk from entry, plus fee buffer (below entry for shorts)."""
        entry = float(self.buy_price.get(coin, 0.0) or 0.0)
        risk = self.risk_per_unit(coin)
        if entry <= 0 or risk <= 0:
            return None
        return entry + self.side[coin] * (self.TP_R * risk + entry * self.fee_buffer('tp'))

    def effective_stop_price(self, coin):
        """Initial stop from the coin's volatility, then trailing behind the best price (never moves back)."""
        entry = float(self.buy_price.get(coin, 0.0) or 0.0)
        if entry <= 0:
            return None
        d = self.side[coin]
        risk = self.risk_per_unit(coin)
        best = float(self.highest_price.get(coin) or entry)  # lowest price for shorts
        return self.trail_stop(entry, best, d, risk)

    def track_best(self, coin, price):
        best = float(self.highest_price.get(coin) or price)
        self.highest_price[coin] = max(best, price) if self.side[coin] > 0 else min(best, price)

    def price_exit(self, coin, price):
        """Stop-loss / take-profit reason for an open position, or None."""
        d, entry = self.side[coin], float(self.buy_price[coin])
        stop, tp = self.effective_stop_price(coin), self.take_profit_price(coin)
        if stop is not None and d * (price - stop) <= 0:
            if d * (stop - entry) >= entry * self.fee_buffer() * 0.25:
                return 'Trailing stop (profit locked)'
            return f'Stop loss ({(self.stop_dist.get(coin) or self.stop_distance_fraction(self.position_leverage[coin])):.2%} from entry)'
        seen = price
        if self.maker_mode:  # a resting take-profit order fills only when the book trades up to it
            bid, ask = self.book(coin, price)
            seen = bid if d > 0 else ask
        if tp is not None and d * (seen - tp) >= 0:
            return f'Take-profit hit (+{self.TP_R:g}R target)'
        return None

    def position_snapshot(self, coin, price=None):
        """Open-position stats for UI: entry, stop, TP, unrealized net after estimated fees."""
        with self.lock:
            qty = float(self.holdings.get(coin, 0.0) or 0.0)
            if qty <= 0:
                return None
            entry = float(self.buy_price.get(coin, 0.0) or 0.0)
            lev = float(self.position_leverage.get(coin, self.LEVERAGE) or self.LEVERAGE)
            margin = float(self.position_margin.get(coin, 0.0) or (qty * entry / max(lev, 1e-12)))
            px = float(price if price is not None else self.last_prices.get(coin, entry) or entry)
            stop = self.effective_stop_price(coin)
            tp = self.take_profit_price(coin)
            gross = self.side[coin] * (px - entry) * qty
            # Remaining exit fee (conservative: taker). Entry fees already paid from cash.
            exit_fee_est = qty * px * self.fee_rate('sl')
            entry_fees = float(self.position_entry_fees.get(coin, 0.0) or 0.0)
            net = gross - entry_fees - exit_fee_est
            net_pct = (net / margin * 100.0) if margin else 0.0
            return {
                'coin': self.COINS[coin]['symbol'], 'id': coin, 'side': 'LONG' if self.side[coin] > 0 else 'SHORT', 'qty': qty, 'entry': entry, 'price': px,
                'stop': stop, 'tp': tp, 'lev': lev, 'margin': margin, 'gross': gross, 'net': net,
                'net_pct': net_pct, 'entry_fees': entry_fees, 'exit_fee_est': exit_fee_est,
                'high': float(self.highest_price.get(coin, entry) or entry),
            }

    def trend_info(self, coin):
        """(trend, gap): trend is +1 up, -1 down, 0 unknown; gap is the last closed 15m close vs its EMA50, in percent."""
        closes, closed_at = self.trend_candles.get(coin, ([], 0.0))
        if len(closes) < 50 or time.time() - closed_at > 1800:
            return 0, None
        ema = sum(closes[:50]) / 50
        for value in closes[50:]:
            ema += (value - ema) * 2 / 51
        gap = (closes[-1] / ema - 1.0) * 100.0 if ema else None
        return (1 if closes[-1] > ema else -1 if closes[-1] < ema else 0), gap

    def trend(self, coin):
        """+1 up, -1 down, 0 unknown: last closed 15m close against its EMA50."""
        return self.trend_info(coin)[0]

    def evaluate(self, coin, price):
        with self.lock:
            if not math.isfinite(price) or price <= 0:
                return
            rsi = self.calculate_rsi(self.history[coin], period=self.RSI_PERIOD)
            macd, macd_signal = self.calculate_macd(self.history[coin])
            if rsi is None or macd is None or macd_signal is None:
                return
            quantity = self.holdings[coin]
            if quantity > 0:
                d, entry = self.side[coin], float(self.buy_price[coin])
                self.track_best(coin, price)
                reason = self.price_exit(coin, price)
                in_profit = d * (self.exit_price_now(coin, price) - entry) >= entry * self.EXIT_PROFIT_MULT * self.fee_buffer(
                    'tp' if self.maker_mode else 'sl')
                # Indicator exits only when already in profit (mirrored for shorts)
                if not reason and in_profit and self.INDICATOR_EXITS:
                    if (rsi >= self.RSI_EXIT) if d > 0 else (rsi <= 100 - self.RSI_EXIT):
                        reason = 'RSI exit in profit'
                    elif (macd < macd_signal and rsi >= self.RSI_MACD_EXIT_MIN) if d > 0 else (
                            macd > macd_signal and rsi <= 100 - self.RSI_MACD_EXIT_MIN):
                        reason = 'MACD exit in profit'
                if reason:
                    self.exit_position(coin, price, reason)
                    return

            current_time = time.time()
            # LONG: oversold + bullish MACD. SHORT: overbought + bearish MACD.
            rsi_min = self.rsi_low(self.history[coin], self.RSI_PERIOD, self.RSI_LOOKBACK)
            signal = 1 if rsi_min is not None and rsi_min <= self.ENTRY_RSI and macd > macd_signal else -1 if rsi >= 100 - self.ENTRY_RSI and macd < macd_signal else 0
            if (not signal and self.MOMENTUM_SHORT and macd < macd_signal and 20 < rsi < 50
                    and len(self.history[coin]) >= 10 and price < min(self.history[coin][-10:])):
                signal = -1  # breakdown: price under the lowest close of the last 10 candles while the trend is down
            if quantity > 0 and signal != self.side[coin]:
                signal = 0  # never add against an open position
            if signal < 0 and (not self.SHORTS_ENABLED or not self.allow_short):
                signal = 0
            if signal != self.trend(coin):
                signal = 0  # only LONG in a 15m uptrend, only SHORT in a 15m downtrend
            if (signal and not self.withdraw_mode and coin not in self.disabled and coin not in self.pending_entry
                    and self.cash[coin] > self.MIN_SPEND_USD
                    and current_time - self.last_buy_time.get(coin, 0.0) >= self.BUY_COOLDOWN_SECONDS):
                prior = self.history[coin][-11:-1]
                extreme = prior and (price < min(prior) if signal > 0 else price > max(prior))
                dca_multiplier = self.DCA_MULTIPLIER if extreme else 1.0
                # Do not DCA if already underwater past half-stop — wait for stop or recovery
                if quantity > 0:
                    stop_px = self.effective_stop_price(coin)
                    entry = float(self.buy_price[coin])
                    if stop_px and signal * (entry - stop_px) > 0 and signal * (entry - price) > 0.5 * signal * (entry - stop_px):
                        return
                if (self.max_open and quantity <= 0
                        and sum(q > 0 for q in self.holdings.values())
                        + sum(1 for c in self.pending_entry if self.holdings[c] <= 0) >= self.max_open):
                    return
                allocation_pct = min(max(float(self.ALLOCATION_PCT), 0.0), 1.0)
                buffer_pct = min(max(float(self.MIN_CASH_BUFFER_PCT), 0.0), 1.0)
                available_spend = self.cash[coin] * (1.0 - buffer_pct)
                spend_amount = min(available_spend, self.cash[coin] * allocation_pct * dca_multiplier)
                leverage = float(self.LEVERAGE)
                # Fee on NOTIONAL (qty * price), same basis as exit fee — was wrongly charged on margin only
                # principal + principal*lev*fee <= cash  =>  principal <= cash / (1 + lev*fee)
                fee_rate = self.fee_rate('entry')
                max_principal = self.cash[coin] / max(1.0 + leverage * fee_rate, 1e-9)
                principal = min(spend_amount, max_principal, self.risk_margin_cap(coin, leverage))
                if principal < self.MIN_SPEND_USD:
                    return
                if self.maker_mode:
                    # Rest a passive limit: buy at bid, sell at ask. Fills when price trades through.
                    bid, ask = self.book(coin, price)
                    if bid is None or ask is None or bid <= 0 or ask <= 0:
                        # thin book: fall back to last price (still treated as maker for fee accounting)
                        self.open_fill(coin, signal, price, principal, rsi, fee_rate, 'LIMIT_MAKER')
                        return
                    limit = bid if signal > 0 else ask
                    self.pending_entry[coin] = {'signal': signal, 'limit': float(limit),
                                                'principal': principal, 'rsi': rsi, 'created': current_time}
                    self.last_buy_time[coin] = current_time
                    return
                self.open_fill(coin, signal, price, principal, rsi, fee_rate)

    def open_fill(self, coin, signal, price, principal, rsi, fee_rate, otype='MARKET'):
        """Book a filled entry: a market order now, or a resting limit order that was hit."""
        leverage = float(self.LEVERAGE)
        current_time = time.time()
        entry_fee = principal * leverage * fee_rate
        new_quantity = principal * leverage / price
        old_quantity = self.holdings[coin]
        old_margin = self.position_margin.get(coin, 0.0) or (
            old_quantity * self.buy_price[coin] / max(self.position_leverage.get(coin, leverage), 1e-12)
            if old_quantity > 0 else 0.0)
        total_quantity = old_quantity + new_quantity
        total_margin = old_margin + principal
        if total_quantity <= 0 or total_margin <= 0:
            return False
        self.buy_price[coin] = (old_quantity * self.buy_price[coin] + new_quantity * price) / total_quantity
        self.holdings[coin] = total_quantity
        self.position_leverage[coin] = total_quantity * self.buy_price[coin] / total_margin
        if old_quantity <= 0:
            self.side[coin] = signal
            self.stop_dist[coin] = self.dynamic_stop_distance(coin, self.position_leverage[coin])
            self.highest_price[coin] = price
            self.position_entry_time[coin] = current_time
            self.position_entry_fees[coin] = 0.0
        self.position_entry_fees[coin] += entry_fee
        self.position_margin[coin] = total_margin
        self.cash[coin] -= principal + entry_fee
        if self.cash[coin] < 0:
            # numerical guard
            self.cash[coin] = 0.0
        self.last_buy_time[coin] = current_time
        if old_quantity <= 0:
            self.entry_info[coin] = {'rsi': round(rsi, 1), 'adds': 0}
        elif coin in self.entry_info:
            self.entry_info[coin]['adds'] += 1
        self.track_best(coin, price)
        # Long borrows USDT, short borrows the coin itself
        self.log_order(coin, 'OPEN', 'BUY' if signal > 0 else 'SELL', new_quantity, price,
                       principal * (leverage - 1) if signal > 0 else new_quantity,
                       self.effective_stop_price(coin), self.take_profit_price(coin), otype)
        return True

    def exit_position(self, coin, price, reason):
        """Decide how a position is closed. Maker mode off: always a market close (original behaviour)."""
        if not self.maker_mode:
            return self.close_position(coin, price, reason)
        if reason.startswith(('Take-profit', 'RSI exit', 'MACD exit')):
            # Rest a limit on the passive side; process_pending fills it at maker fee when price reaches it.
            # Take-profit uses the exact TP price; indicator exits use the current passive book side.
            if coin not in self.pending_exit:
                bid, ask = self.book(coin, price)
                if reason.startswith('Take-profit'):
                    limit = self.take_profit_price(coin) or (ask if self.side[coin] > 0 else bid)
                else:
                    limit = ask if self.side[coin] > 0 else bid  # sell at ask / buy at bid
                if limit and limit > 0:
                    self.pending_exit[coin] = {'limit': float(limit), 'reason': reason, 'created': time.time()}
            return False
        # stop-loss, breakeven stop, manual: must get out now, taker
        self.pending_exit.pop(coin, None)
        return self.close_position(coin, price, reason)

    def process_pending(self, coin, price):
        """Maker mode: fill, expire or cancel this coin's resting limit orders from the current book/last price."""
        now = time.time()
        bid, ask = self.book(coin, price)
        # Prefer book sides; fall back to last trade price so fills still work with thin books
        mid = price if price and price > 0 else ((bid + ask) / 2 if bid and ask else bid or ask or 0)
        order = self.pending_entry.get(coin)
        if order:
            signal, limit = order['signal'], order['limit']
            if self.withdraw_mode or coin in self.disabled or now - order['created'] > self.ENTRY_TTL_SECONDS:
                del self.pending_entry[coin]
                self.maker_stats['entry_expired'] += 1
            else:
                # Long limit buy fills when market trades down to/through our bid (ask or last <= limit)
                # Short limit sell fills when market trades up to/through our ask (bid or last >= limit)
                filled = (min(ask or mid, mid) <= limit) if signal > 0 else (max(bid or mid, mid) >= limit)
                if filled:
                    del self.pending_entry[coin]
                    fee_rate = self.fee_rate('entry')
                    principal = order['principal']
                    lev = float(self.LEVERAGE)
                    if ((self.holdings[coin] > 0 and self.side[coin] != signal)
                            or principal * (1.0 + lev * fee_rate) > self.cash[coin] + 1e-9):
                        self.maker_stats['entry_expired'] += 1
                    elif self.open_fill(coin, signal, limit, principal, order['rsi'], fee_rate, 'LIMIT_MAKER'):
                        self.maker_stats['entry_filled'] += 1
        order = self.pending_exit.get(coin)
        if order:
            d, limit = self.side[coin], order['limit']
            if self.holdings.get(coin, 0.0) <= 0:
                del self.pending_exit[coin]
            elif now - order['created'] > self.EXIT_TTL_SECONDS:
                del self.pending_exit[coin]
                self.maker_stats['exit_expired'] += 1
            else:
                # Closing long (sell limit): fill when bid/last reaches our ask-side limit
                # Closing short (buy limit): fill when ask/last reaches our bid-side limit
                filled = (max(bid or mid, mid) >= limit) if d > 0 else (min(ask or mid, mid) <= limit)
                if filled:
                    del self.pending_exit[coin]
                    if self.close_position(coin, limit, order['reason'], self.MAKER_FEE_PCT, True):
                        self.maker_stats['exit_filled'] += 1

    def update_market(self, prices):
        """Apply live prices and enforce stop losses on every successful quote cycle."""
        with self.lock:
            if not prices: return
            self.loop_count += 1
            for coin, price in prices.items():
                self.last_prices[coin] = price
                # A stop loss must work immediately, without waiting for RSI/MACD warm-up.
                if not math.isfinite(price) or price <= 0:
                    continue
                if self.paused:  # history now holds closed 1m candles only (refreshed by the worker), so nothing to record
                    continue
                if self.maker_mode:
                    self.process_pending(coin, price)
                quantity = self.holdings.get(coin, 0.0)
                entry = self.buy_price.get(coin, 0.0)
                leverage = self.position_leverage.get(coin, self.LEVERAGE)
                # Stop + take-profit must work every tick (even before RSI/MACD warm-up)
                if quantity > 0 and entry > 0:
                    self.track_best(coin, price)
                    reason = self.price_exit(coin, price)
                    if reason:
                        self.exit_position(coin, price, reason)
                # RSI/MACD run on CLOSED 1m candles only; live ticks are used for stops, take-profit and fills
                if self.history[coin] and self.calculate_rsi(self.history[coin], period=self.RSI_PERIOD) is not None:
                    self.evaluate(coin, price)
            self.save_state()

    def close_position(self, coin, price, reason, fee_rate=None, maker=False):
        """Close a long position, returning remaining margin plus leveraged P/L."""
        with self.lock:
            quantity = self.holdings.get(coin, 0.0)
            if quantity <= 0:
                return False
            leverage = max(float(self.position_leverage.get(coin, self.LEVERAGE)), 1e-12)
            entry = float(self.buy_price.get(coin, 0.0))
            margin = quantity * entry / leverage
            pnl = self.side[coin] * (price - entry) * quantity
            exit_fee = quantity * price * (self.TRADE_FEE_PCT if fee_rate is None else fee_rate)
            entry_fees = float(self.position_entry_fees.get(coin, 0.0))
            margin = float(self.position_margin.get(coin, margin) or margin)
            net_pnl = pnl - entry_fees - exit_fee
            net_proceeds = max(0.0, margin + pnl - exit_fee)
            close_dt = datetime.now()
            opened = float(self.position_entry_time.get(coin, 0.0))
            opened_dt = datetime.fromtimestamp(opened) if opened else close_dt
            trade = {'id': time.time_ns(), 'time': close_dt.strftime('%Y-%m-%d %H:%M:%S'), 'close_time': close_dt.strftime('%Y-%m-%d %H:%M:%S'), 'open_time': opened_dt.strftime('%Y-%m-%d %H:%M:%S'), 'coin': self.COINS[coin]['symbol'], 'direction': 'LONG' if self.side[coin] > 0 else 'SHORT', 'entry_info': self.entry_info.pop(coin, None), 'quantity': quantity, 'buy_price': entry, 'sell_price': price, 'used_margin': margin, 'gross_pnl': pnl, 'entry_fees': entry_fees, 'exit_fee': exit_fee, 'total_fees': entry_fees + exit_fee, 'exit_fee_type': 'maker' if maker else 'taker', 'net_pnl': net_pnl, 'net_pnl_pct': (net_pnl / margin * 100.0) if margin else 0.0, 'holding_seconds': max(0, close_dt.timestamp() - opened), 'reason': reason}
            self.log_order(coin, 'CLOSE', 'SELL' if self.side[coin] > 0 else 'BUY', quantity, price, 0.0,
                           otype='LIMIT_MAKER' if maker else 'MARKET')
            self.cash[coin] += net_proceeds
            self.holdings[coin] = 0.0
            self.buy_price[coin] = 0.0
            self.highest_price[coin] = 0.0
            self.stop_dist.pop(coin, None)
            self.position_leverage[coin] = self.LEVERAGE
            self.position_entry_time[coin] = 0.0
            self.position_entry_fees[coin] = 0.0
            self.position_margin[coin] = 0.0
            self.trades.append(trade)
            self._drop_trades(self.trades[:-self.HISTORY_TRADES_LIMIT])
            self.save_state()
            return True

    def close_all_positions(self, reason='Manual close all'):
        """Close every open long at last price (or entry if no quote). Returns list of symbols closed."""
        closed = []
        with self.lock:
            coins = [c for c in self.COINS if float(self.holdings.get(c, 0.0) or 0.0) > 0]
        for coin in coins:
            price = self.last_prices.get(coin) or self.buy_price.get(coin)
            try:
                price = float(price)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(price) or price <= 0:
                continue
            if self.close_position(coin, price, reason):
                closed.append(self.COINS[coin]['symbol'])
        return closed

    def make_market_table(self):
        table = Table(title=f'Crypto Market (Leverage {self.LEVERAGE}x + MACD + RSI)', expand=True, show_lines=True, border_style='bright_black')
        table.add_column('COIN', style='cyan bold', no_wrap=True)
        table.add_column('PRICE', justify='right', style='white')
        table.add_column('RSI', justify='right')
        table.add_column('MACD', justify='center')
        for coin, info in self.COINS.items():
            symbol = info['symbol']
            price = self.last_prices.get(coin)
            rsi = self.calculate_rsi(self.history[coin], period=self.RSI_PERIOD)
            macd, macd_signal = self.calculate_macd(self.history[coin])
            price_text = f'{price:,.2f}' if price and price >= 1 else f'{price:,.6f}' if price else '[dim]--[/dim]'
            if rsi is None:
                rsi_text = '[dim]...[/dim]'
            elif rsi <= 30:
                rsi_text = f'[bold green]{rsi:.1f} (BUY)[/bold green]'
            elif rsi >= 55:
                rsi_text = f'[bold red]{rsi:.1f} (SELL)[/bold red]'
            else:
                rsi_text = f'[yellow]{rsi:.1f}[/yellow]'
            if macd is None or macd_signal is None:
                macd_text = '[dim]Warming up[/dim]'
            elif macd > macd_signal:
                macd_text = '[bold green]UP (Bullish)[/bold green]'
            else:
                macd_text = '[bold red]DOWN (Bearish)[/bold red]'
            table.add_row(symbol, price_text, rsi_text, macd_text)
        return table

    def make_summary_panel(self):
        cash_total = sum(self.cash.values())
        crypto_value = sum((self.holdings[coin] * self.buy_price[coin] / max(float(self.position_leverage.get(coin, self.LEVERAGE)), 1e-12) + (self.last_prices.get(coin, self.buy_price[coin]) - self.buy_price[coin]) * self.holdings[coin] for coin in self.COINS))
        total = cash_total + crypto_value
        profit_loss = total - self.INITIAL_CAPITAL
        pl_color = 'green' if profit_loss >= 0 else 'red'
        pl_sign = '+' if profit_loss >= 0 else ''
        summary = Text()
        summary.append(f'Cash:                     ${cash_total:,.2f}\n', style='cyan')
        summary.append(f'Leveraged Holdings:       ${crypto_value:,.2f}\n', style='yellow')
        summary.append(f'Total:                    ${total:,.2f} ({pl_sign}${profit_loss:,.2f})\n', style=f'bold {pl_color}')
        return Panel(summary, title=f'Portfolio Summary (state file: {self.STATE_FILE})', border_style='bright_green', padding=(1, 2))

    def make_trades_table(self):
        table = Table(title='Closed Positions (latest first)', expand=True, show_lines=True, border_style='dim')
        for col in ('Closed', 'Coin', 'Buy | Sell', 'Qty', 'Margin', 'Net P/L', 'Fees'):
            table.add_column(col, justify='right' if col not in ('Coin','Closed') else 'left')
        if not self.trades:
            table.add_row('--','--','--','--','--','--','No closed positions')
        else:
            for t in reversed(self.trades[-20:]):
                table.add_row(str(t.get('close_time',t.get('time','--'))),str(t.get('coin','--')),
                    f"{t.get('buy_price',0):,.4f} | {t.get('sell_price',0):,.4f}",f"{t.get('quantity',0):,.6f}",
                    f"${t.get('used_margin',0):,.2f}",f"${t.get('net_pnl',0):,.2f} ({t.get('net_pnl_pct',0):.2f}%)",f"${t.get('total_fees',0):,.2f}")
        return table

    def render(self, status):
        header = Panel(Text(f'Paper Trader | Loops: {self.loop_count}/{self.MIN_REQUIRED_FOR_MACD} | Leverage: {self.LEVERAGE}x | Source: {self.last_successful_source.upper()} | {datetime.now():%H:%M:%S}', justify='center', style='bold bright_cyan'), border_style='magenta')
        footer = Panel(Text(f'Status: {status}', style='bold yellow'), border_style='blue')
        return Group(header, self.make_market_table(), self.make_summary_panel(), self.make_trades_table(), footer)

    def run(self):
        status = 'Starting market data updates...'
        try:
            with Live(self.render(status), console=self.console, auto_refresh=False, screen=False) as live:
                while True:
                    cycle_start = time.monotonic()
                    prices, source_status = self.get_prices()
                    if prices:
                        self.update_market(prices)
                        if self.loop_count < self.MIN_REQUIRED_FOR_MACD:
                            status = f'Using saved price history for RSI; building MACD ({self.loop_count}/{self.MIN_REQUIRED_FOR_MACD}) | {source_status}'
                        else:
                            status = f'Running | {source_status} | Trades: {len(self.trades)}'
                    else:
                        status = source_status + ' | Waiting for data...'
                    live.update(self.render(status), refresh=True)
                    elapsed = time.monotonic() - cycle_start
                    time.sleep(max(0, 5 - elapsed))
        except KeyboardInterrupt:
            self.save_state()
            self.console.print('\nStopped by user. Portfolio state saved.', style='bold yellow')
        finally:
            self.session.close()
