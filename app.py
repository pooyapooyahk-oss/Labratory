import base64, hashlib, json, os, secrets, threading, time
from datetime import datetime, timedelta, timezone
import requests
from concurrent.futures import ThreadPoolExecutor
from cryptography.fernet import Fernet, InvalidToken
from flask import Flask, Response, abort, redirect, render_template_string, request
from markupsafe import Markup
import candles as sources
from trader import PaperTrader
from exchange import read_account
from live import Live
import backtest

PASSWORD = os.environ.get('APP_PASSWORD', '')
BOT_TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN', '')
CHAT_ID = os.environ.get('TELEGRAM_CHAT_ID', '')
CSRF = secrets.token_hex(16)

app = Flask(__name__)
REDIS_URL = os.environ.get('UPSTASH_REDIS_REST_URL', '').strip().strip('"')
REDIS_TOKEN = os.environ.get('UPSTASH_REDIS_REST_TOKEN', '').strip().strip('"')
KEY = 'papertrader:state'
SECRETS_KEY = 'papertrader:secrets'
SECRET_FIELDS = ('tg_token', 'tg_chat', 'ex_key', 'ex_secret')


def redis(*command):
    r = requests.post(REDIS_URL, json=list(command), timeout=10,
                      headers={'Authorization': f'Bearer {REDIS_TOKEN}'})
    r.raise_for_status()
    return r.json().get('result')


# Restore before the bot loads. A failed read stops startup, so saved data is never overwritten.
if REDIS_URL:
    saved = redis('GET', KEY)
    if saved:
        with open(PaperTrader.STATE_FILE, 'w', encoding='utf-8') as f:
            f.write(saved)

bot = PaperTrader()

# Tokens and API keys are stored encrypted (key derived from APP_PASSWORD), apart from the bot state.
SECRETS_FILE = os.path.join(os.path.dirname(bot.STATE_FILE), 'secrets.enc')
cipher = Fernet(base64.urlsafe_b64encode(
    hashlib.pbkdf2_hmac('sha256', PASSWORD.encode(), b'papertrader', 200_000)))


def load_secrets():
    blob = redis('GET', SECRETS_KEY) if REDIS_URL else None
    if not blob:
        try:
            with open(SECRETS_FILE, encoding='ascii') as f:
                blob = f.read()
        except OSError:
            return {}
    try:
        return json.loads(cipher.decrypt(blob.encode()))
    except (InvalidToken, ValueError):
        return {}  # APP_PASSWORD changed: the values must be entered again


def save_secrets():
    blob = cipher.encrypt(json.dumps(creds).encode()).decode()
    with open(SECRETS_FILE, 'w', encoding='ascii') as f:
        f.write(blob)
    if REDIS_URL:
        redis('SET', SECRETS_KEY, blob)


creds = load_secrets()


def telegram_creds():
    return creds.get('tg_token') or BOT_TOKEN, creds.get('tg_chat') or CHAT_ID


account = {'data': None, 'error': '', 'time': ''}


def mask(value):
    return '••••' + value[-4:] if value else ''

last_sync = [None, 0]  # signature of important data, time


last_archive_try = [0]


def archive_history():
    """Send old trades to Telegram; delete them only after Telegram accepted the message."""
    batch = bot.archive_batch()
    if not batch or time.time() - last_archive_try[0] < 60:
        return
    def clock(ts):
        return datetime.fromtimestamp(ts, TEHRAN).strftime('%m-%d %H:%M')

    lines = []
    for t in batch:
        closed = t.get('id', 0) / 1e9
        opened = closed - (t.get('holding_seconds') or 0)
        lines.append(f"{t.get('coin')} {t.get('direction', '')} | net {t.get('net_pnl') or 0:+.2f}$ | fee {t.get('total_fees') or 0:.2f}$\n"
                     f"ورود {clock(opened)} @ {t.get('buy_price') or 0:.6g}\n"
                     f"خروج {clock(closed)} @ {t.get('sell_price') or 0:.6g}")
    total = sum(t.get('net_pnl') or 0 for t in batch)
    if telegram(f'📚 History ({len(batch)}) | net {total:+.2f}$ (Tehran)\n\n' + '\n\n'.join(lines)):
        bot.drop_archived(batch)
    else:
        last_archive_try[0] = time.time()


def sync():
    if not REDIS_URL:
        return
    with bot.lock:
        sig = json.dumps([bot.holdings, bot.LEVERAGE, bot.risk_profile, bot.TRADE_FEE_PCT, bot.maker_mode, bot.MAKER_FEE_PCT, bot.max_open, bot.withdraw_mode, sorted(bot.disabled), [t.get('id') for t in bot.trades]])
    # Upload at once on a trade or setting change, otherwise once a minute (free quota)
    if sig == last_sync[0] and time.time() - last_sync[1] < 60:
        return
    try:
        bot.save_state()
        with open(bot.STATE_FILE, encoding='utf-8') as f:
            redis('SET', KEY, f.read())
        last_sync[:] = [sig, time.time()]
        conn['storage'] = (True, time.strftime('%H:%M:%S') + ' UTC')
    except Exception as e:
        conn['storage'] = (False, str(e)[:100])
running = threading.Event()
running.set()
status = 'Starting…'


def telegram(text):
    token, chat = telegram_creds()
    if not (token and chat):
        return False
    try:
        r = requests.post(f'https://api.telegram.org/bot{token}/sendMessage',
                          json={'chat_id': chat, 'text': text[:4000]}, timeout=10)
        return r.ok
    except requests.RequestException:
        print('Telegram send failed')  # never log the URL: it contains the token
        return False


live = Live(bot, lambda: (creds.get('ex_key', ''), creds.get('ex_secret', '')), telegram, redis if REDIS_URL else None)


conn = {'tabdeal': (None, '…'), 'candles': (None, '…'),
        'exit': (None, '…'),
        'storage': (None, '…' if REDIS_URL else 'Upstash not set')}  # (ok, detail)
def fetch_closes(coin):
    """1m closes for seeding RSI/MACD, from the first candle source that answers (see candles.py)."""
    closes, _, _, error = sources.fetch(bot.COINS[coin]['symbol'], bot.CANDLE_INTERVAL, 120, min_bars=bot.MIN_REQUIRED_FOR_MACD + 5,
                                        ref_price=bot.last_prices.get(coin))
    return closes, error


def seed():
    # Same rules as the engine's seeding, fetched in parallel
    need = bot.MIN_REQUIRED_FOR_MACD + 5
    coins = list(bot.COINS)
    with ThreadPoolExecutor(10) as pool:
        results = list(pool.map(fetch_closes, coins))
    good, error = 0, ''
    with bot.lock:
        for coin, (closes, err) in zip(coins, results):
            error = err or error
            if len(closes) < need:
                continue
            good += 1
            if len(bot.history[coin]) < need:
                bot.history[coin] = closes[-bot.HISTORY_LIMIT:]
                bot.last_prices[coin] = closes[-1]
        bot.loop_count = max(bot.loop_count, min(len(h) for h in bot.history.values()))
        bot.save_state()
    conn['candles'] = (good == len(coins), f'{good}/{len(coins)} · {sources.status()}' + ('' if good == len(coins) else f' · {error}'))
    return good == len(coins)


def fetch_closed(coin):
    """Closed 1m candles only (the forming candle is dropped), for RSI/MACD."""
    closes, _, _, _ = sources.fetch(bot.COINS[coin]['symbol'], bot.CANDLE_INTERVAL, 120, min_bars=bot.MIN_REQUIRED_FOR_MACD + 5,
                                    closed_only=True, ref_price=bot.last_prices.get(coin))
    return coin, closes


def refresh_history():
    """Replace each coin's history with the latest closed 1m candles. A failed coin keeps its old history."""
    with ThreadPoolExecutor(10) as pool:
        got = dict(pool.map(fetch_closed, bot.COINS))
    need = bot.MIN_REQUIRED_FOR_MACD + 5
    with bot.lock:
        for coin, closes in got.items():
            if len(closes) >= need:
                bot.history[coin] = closes[-bot.HISTORY_LIMIT:]


def fetch_exit(coin):
    """Closed 15m candles for the trend filter, from the first candle source that answers."""
    closes, closed_at, _, _ = sources.fetch(bot.COINS[coin]['symbol'], '15m', 150, min_bars=50, closed_only=True,
                                            ref_price=bot.last_prices.get(coin))
    return coin, ((closes, closed_at) if closes else None)


def refresh_trend_candles():
    with ThreadPoolExecutor(10) as pool:
        got = {c: v for c, v in pool.map(fetch_exit, bot.COINS) if v}
    with bot.lock:
        bot.trend_candles.update(got)
    conn['exit'] = (len(got) == len(bot.COINS), f'{len(got)}/{len(bot.COINS)} · {sources.current()} · '
                    + time.strftime('%H:%M:%S') + ' UTC')


def tabdeal_error():
    try:
        requests.get('https://api1.tabdeal.org/r/api/v1/depth',
                     params={'symbol': 'BTCIRT'}, timeout=6).raise_for_status()
        return ''
    except Exception as e:
        return str(e)[:120]


EN = dict(p.split('=', 1) for p in """آزمایشگاه کریپتو پویا=Pouya Crypto Lab|تنظیمات=Settings|ثبت نام و ورود=Sign up / Log in|بکتست (فیوچرز)=Backtest (futures)|بکتست=Backtest|قیمت زنده=Live price|کندل=Candles|حافظه=Storage|دارایی‌ها=Assets|کیف اهرم حرفه‌ای=Futures wallet|آزاد برای معامله=Free to trade|سود/زیان باز (بعد از کارمزد)=Open P/L (after fees)|سود/زیان بسته‌شده (بعد از کارمزد)=Closed P/L (after fees)|ربات: =Bot: |روشن=On|خاموش=Off|روند=Trend|سیگنال=Signal|خرید=Buy|فروش=Sell|تلگرام=Telegram|صرافی و منبع قیمت=Exchange and price source|شرط ورود و خروج=Entry and exit rules|تقسیم پول و ریسک=Money and risk|پیشنهاد من: محافظت و کنترل=Protection and control|خطاها و عیب‌یابی=Errors and self-check|ذخیره=Save|تست=Test|حذف=Delete|توقف اضطراری=Emergency stop|عیب‌یابی=Run self-check|پاک کردن اجباری=Force clear|مبلغ پایه=Base amount|حداقل هر معامله=Minimum per trade|حداکثر هر معامله=Maximum per trade|ضریب (اهرم)=Leverage|حد ضرر و سود=Stop and target|حد ضرر ٪=Stop %|حد سود ٪=Target %|سقف ضرر روزانه=Daily loss limit|حداکثر معامله در روز=Max trades per day|خاموشی بعد از چند ضرر پشت سر هم=Stop after losses in a row|فاصله‌ی بین دو ورود (دقیقه)=Minutes between entries""".split('|'))


def translate(lang, html):
    """English labels for the Persian page (bot messages stay as written)."""
    if lang == 'en':
        for fa in sorted(EN, key=len, reverse=True):
            html = html.replace(fa, EN[fa])
    return html


def custom_price(url, path, symbol):
    """Price of one coin from the owner's JSON API, or None."""
    try:
        data = requests.get(url.replace('{symbol}', symbol), timeout=4).json()
        for part in (path or 'price').split('.'):
            data = data[int(part)] if isinstance(data, list) else data[part]
        price = float(data)
        return price if price > 0 else None
    except Exception:
        return None


tabdeal_prices = bot.get_prices


def get_prices():
    prices, source = tabdeal_prices()
    url, path = live.cfg('price_url'), live.cfg('price_path')
    if not url:
        return prices, source
    with ThreadPoolExecutor(10) as pool:
        got = dict(zip(bot.COINS, pool.map(lambda c: custom_price(url, path, bot.COINS[c]['symbol']), bot.COINS)))
    merged = dict(prices or {})
    for coin, price in got.items():
        ref = merged.get(coin) or bot.last_prices.get(coin)
        if price and (not ref or abs(price / ref - 1) <= 0.02):
            merged[coin] = price
    return merged, source + ' + custom'


bot.get_prices = get_prices


def worker():
    global status
    seeded, last_try, last_exit, last_minute = False, 0, 0, 0
    with bot.lock:
        seen = {t.get('id') for t in bot.trades}
    while True:
        try:
            if not seeded and time.time() - last_try > 60:
                last_try = time.time()
                status = 'Fetching candles…'
                seeded = seed()
            if time.time() - last_exit > 60:
                last_exit = time.time()
                refresh_trend_candles()
            minute = int(time.time() // 60)
            if seeded and minute != last_minute and time.time() % 60 >= 3:  # 3 s after the minute: the candle has closed
                last_minute = minute
                refresh_history()
            bot.paused = True  # paper trading removed; prices still update for the real bot
            if True:
                if status == 'Fetching candles…':
                    status = 'Fetching live prices (can take 1 min)…'
                prices, source = bot.get_prices()
                if prices:
                    bot.update_market(prices)
                    conn['tabdeal'] = (True, f'{len(prices)}/{len(bot.COINS)} · {time.strftime("%H:%M:%S")} UTC'
                                        + (f' · ⚠️{bot.rejected}' if bot.rejected else ''))
                else:
                    conn['tabdeal'] = (False, f'{source} {tabdeal_error()}')
                status = f'{source} | {time.strftime("%H:%M:%S")} UTC'
            live.step(bool(conn['tabdeal'][0]))
            live.refresh()
            sync()
            with bot.lock:
                new = [t for t in bot.trades if t.get('id') not in seen]
                seen.update(t.get('id') for t in new)
            for t in new:
                telegram(f"Paper close {t['coin']} | net ${t.get('net_pnl') or 0:.2f}\n{t.get('reason')}")
            archive_history()
        except Exception as e:
            status = f'Error: {e}'
            print(status)
        time.sleep(5)


thread = None
start_lock = threading.Lock()


def ensure_worker():
    # Start inside the process that serves requests, and restart if it died
    global thread
    with start_lock:
        if thread is None or not thread.is_alive():
            thread = threading.Thread(target=worker, daemon=True)
            thread.start()


@app.before_request
def auth():
    ensure_worker()
    if request.path == '/health':
        return
    if not PASSWORD:
        return Response('APP_PASSWORD is not set', 503)
    a = request.authorization
    if not a or not secrets.compare_digest((a.password or '').encode(), PASSWORD.encode()):
        return Response('Login required', 401, {'WWW-Authenticate': 'Basic realm="PaperTrader"'})
    if request.method == 'POST' and request.form.get('csrf') != CSRF:
        abort(403)


PAGE = '''<!doctype html><html lang="{{lang}}" dir="{{'rtl' if lang=='fa' else 'ltr'}}" translate="no" class="notranslate">
<meta charset="utf-8"><meta name="google" content="notranslate">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>آزمایشگاه کریپتو پویا</title>
<style>body{font-family:Tahoma,sans-serif;background:#0d141d;color:#e4edf7;margin:12px}
header{display:flex;align-items:center;gap:12px;position:sticky;top:8px;z-index:1}
table{width:100%;border-collapse:collapse;font-size:13px}td,th{padding:6px;border-bottom:1px solid #263445;text-align:center}
.w{overflow-x:auto}button,select,.b{padding:9px 14px;margin:3px;border-radius:8px;border:0;font:inherit;background:#e4edf7;color:#0d141d;text-decoration:none;display:inline-block}
.g{color:#4ade80}.r{color:#f87171}section{display:none}section.on{display:block}
nav{position:fixed;top:0;bottom:0;inset-inline-start:0;width:220px;background:#162231;padding:14px;visibility:hidden;z-index:2}
nav.on{visibility:visible;box-shadow:0 0 0 100vmax #0009}
nav a{display:block;padding:13px;color:#e4edf7;text-decoration:none;border-radius:8px}nav a.on{background:#2b4a6b}body{background:linear-gradient(160deg,#1b1240,#0b1d33 55%,#082a2a) fixed;min-height:100vh}
header{background:linear-gradient(90deg,#7c3aed,#2563eb,#06b6d4);border-radius:16px;padding:0 12px;box-shadow:0 6px 18px #0006}
.cards{display:grid;grid-template-columns:1fr 1fr;gap:10px}.card{border-radius:14px;padding:12px;color:#fff;box-shadow:0 4px 14px #0005}
.card b{display:block;font-size:20px;margin-top:6px}
.c1{background:linear-gradient(135deg,#7c3aed,#4f46e5)}.c2{background:linear-gradient(135deg,#0369a1,#0e7490)}
.c3{background:linear-gradient(135deg,#b45309,#c2410c)}.c4{background:linear-gradient(135deg,#047857,#0f766e)}
.c5{background:linear-gradient(135deg,#be123c,#9f1239)}
h3{color:#67e8f9}header h3{color:#fff}table{background:#ffffff0d;border-radius:12px;overflow:hidden}
th{background:#4f46e566;color:#e0e7ff}tr:nth-child(even) td{background:#ffffff0a}td:first-child{color:#fbbf24;font-weight:bold}
nav{background:linear-gradient(180deg,#312e81,#0f2942)}nav a.on{background:linear-gradient(90deg,#7c3aed,#2563eb)}
button,.b{background:linear-gradient(90deg,#7c3aed,#2563eb);color:#fff}
button[value=start]{background:#047857}button[value=stop],button[value=close]{background:#be123c}
.pos{background:#ffffff0d;border-radius:14px;padding:12px;margin-bottom:10px}
.row{display:flex;justify-content:space-between;padding:4px 0;border-top:1px solid #ffffff14}
body{padding-bottom:100px}
#bar{position:fixed;bottom:0;left:0;right:0;display:flex;background:#0f172a;padding:6px 0 calc(8px + env(safe-area-inset-bottom));z-index:1;box-shadow:0 -3px 16px #000a;border-top:1px solid #1e293b}
#bar a{flex:1;display:flex;flex-direction:column;align-items:center;gap:3px;color:#94a3b8;text-decoration:none;font-size:11px;border-bottom:3px solid transparent}
#bar svg{width:26px;height:26px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
#bar i{display:flex;height:28px}#bar a.on{color:#c084fc;border-bottom-color:#a855f7}
#bar .mid i{width:60px;height:60px;margin-top:-34px;border-radius:50%;background:linear-gradient(135deg,#c084fc,#7c3aed);color:#fff;align-items:center;justify-content:center;box-shadow:0 0 0 5px #0f172a,0 0 16px #a855f788,0 4px 12px #0008}
#tf button{padding:7px 9px;margin:2px}#tf button.on{background:#f0b90b;color:#111}
.f{display:block;box-sizing:border-box;width:100%;direction:ltr;margin:8px 0;padding:10px;border-radius:8px;border:0;font:inherit}
input[type=number]{width:90px;padding:8px;border-radius:8px;border:0}
.risk{display:grid;grid-template-columns:1fr 1fr;gap:6px;margin:8px 0}.risk input{position:absolute;opacity:0}
.risk span{display:block;text-align:center;padding:10px;border-radius:8px;background:#ffffff14}
.risk input:checked+span{background:#f0b90b;color:#111;font-weight:bold}

@keyframes fadeUp{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
@keyframes shine{0%{background-position:0 50%}100%{background-position:200% 50%}}
@keyframes pulse{0%,100%{box-shadow:0 0 0 0 #a855f755}50%{box-shadow:0 0 0 7px #a855f700}}
section.on{animation:fadeUp .35s ease both}
.card,.pos{animation:fadeUp .45s ease both;transition:transform .2s,box-shadow .2s}
.card:hover,.pos:hover{transform:translateY(-2px);box-shadow:0 8px 22px #0007}
h3:not(header h3){display:inline-block;margin:14px 0 8px;padding:5px 14px;border-radius:10px;color:#fff;border-inline-start:4px solid #22d3ee;background:linear-gradient(90deg,#22d3ee33,#7c3aed44,#0000)}
b.g,b.r{padding:1px 8px;border-radius:7px}b.g{background:#22c55e26}b.r{background:#ef444426}
td:first-child{background:#fbbf2418}
button,.b,select{cursor:pointer;position:relative;overflow:hidden;background-size:200% 100%;transition:transform .15s,box-shadow .25s,filter .2s}
button:hover,.b:hover{transform:translateY(-2px);filter:brightness(1.12);box-shadow:0 6px 16px #0006;animation:shine 1.6s linear infinite}
button:active,.b:active{transform:scale(.94);box-shadow:0 1px 4px #0008}
button[value=start],button[value=live_on]{animation:pulse 2.2s infinite}
button::after{content:'';position:absolute;inset:0;background:radial-gradient(circle,#fff6 10%,#0000 11%) center/1px 1px no-repeat;opacity:0;transition:background-size .45s,opacity .6s}
button:active::after{background-size:300% 300%;opacity:1;transition:0s}
#tf button{transition:all .2s}#tf button.on{box-shadow:0 0 12px #f0b90b88;transform:translateY(-1px)}
#bar a{transition:color .2s,border-color .2s,transform .2s}#bar a:active{transform:scale(.9)}
#bar a.on i{animation:fadeUp .3s ease both}
nav a{transition:background .2s,transform .2s}nav a:hover{transform:translateX(-4px);background:#ffffff14}
.live .card,.live .pos,.live section.on{animation:none}
</style>
<header><button id="menu" aria-label="menu">☰</button><h3 dir="rtl">آزمایشگاه کریپتو پویا</h3></header>
<nav id="nav"><a href="#settings">تنظیمات</a><a href="#account">ثبت نام و ورود</a><a href="#backtest">بکتست</a></nav>
{% if withdraw %}<div class="pos">💸 <b>{{t.wd_on_title}}</b><div class="row"><span>{{t.positions}}</span><b dir="ltr">{{opens|length}}</b></div>
<div class="row"><span>{{t.cash}}</span><b dir="ltr">${{'{:,.2f}'.format(cash)}}</b></div>
{% if not opens %}<p class="g">✅ {{t.wd_done}}</p>{% endif %}</div>{% endif %}

<section id="home"><div class="pos" style="display:flex;justify-content:space-around;padding:8px;font-size:13px">{% for label,keys in [('قیمت زنده',['tabdeal']),('کندل',['candles','exit']),('حافظه',['storage'])] %}{% set st = [] %}{% for k in keys if k in conn %}{% set _ = st.append(conn[k][0]) %}{% endfor %}
<span style="white-space:nowrap">{{label}} {{'🔴' if false in st else '🟡' if none in st or not st else '🟢'}}</span>{% endfor %}</div>
<h3>دارایی‌ها</h3>
{% set w = wallet %}{% set p = real.pos if real.pos and real.pos.ready else none %}
{% set real_open_pnl = real_card.pnl if real_card is defined and real_card and real_card.pnl is not none else (w.fpnl if w.fpnl is defined and w.fpnl is not none else none) %}
{% if paper %}<div class="cards"><div class="card c1">🧪 کیف کاغذی<b dir="ltr">${{'%.3f'|format(pw.total)}}</b></div>
<div class="card c2">آزاد برای معامله<b dir="ltr">${{'%.3f'|format(pw.free)}}</b></div>
<div class="card c3">سود/زیان باز<b dir="ltr">{{'%+.3f'|format(pw.open)}}</b></div>
<div class="card c4">سود/زیان بسته‌شده<b dir="ltr">{{'%+.3f'|format(pw.closed)}}</b></div></div>{% else %}<div class="cards"><div class="card c1">🚀 کیف اهرم حرفه‌ای<b dir="ltr">{{'$%.3f'|format(w.ftotal) if w.ftotal is defined and w.ftotal is not none else '—'}}</b></div>
<div class="card c2">💵 آزاد برای معامله<b dir="ltr">{{'$%.3f'|format(w.ffree) if w.ffree is defined and w.ffree is not none else '—'}}</b></div>
<div class="card {{'c4' if real_open_pnl is not none and real_open_pnl>=0 else 'c5' if real_open_pnl is not none else 'c3'}}">📈 سود/زیان باز (بعد از کارمزد)<b dir="ltr">{{'%+.3f $'|format(real_open_pnl) if real_open_pnl is not none else '—'}}</b></div>
<div class="card {{'c4' if real_closed_pnl>=0 else 'c5'}}">📊 سود/زیان بسته‌شده (بعد از کارمزد)<b dir="ltr">{{'%+.3f'|format(real_closed_pnl)}}</b></div></div>{% endif %}
<p dir="auto">ربات: <b>{{'روشن' if real.on else 'خاموش'}}</b> <span class="r">{{w.error}} {{w.ferror}} {{real.error}}</span></p>
<form method="post" action="/action" style="display:flex"><input type="hidden" name="csrf" value="{{csrf}}">
<button style="flex:1;background:#047857" name="do" value="live_on" onclick="return confirm('{{'حالت پیپر روشن شود؟' if paper else 'با پول واقعی روشن شود؟'}}')">روشن</button>
<button style="flex:1;background:#be123c" name="do" value="live_off" onclick="return confirm('خاموش شود؟ معامله‌ی باز با حد ضرر می‌ماند و در سود بسته می‌شود.')">خاموش</button></form>
<form method="post" action="/action"><input type="hidden" name="csrf" value="{{csrf}}">
<button style="width:100%;background:{{'#b45309' if paper else '#334155'}}" name="do" value="{{'live_real:' if paper else 'live_paper:'}}" onclick="return confirm('{{'برگشت به حالت واقعی با پول واقعی؟' if paper else 'رفتن به حالت پیپر؟ سفارشی ارسال نمی‌شود.'}} ربات خاموش می‌شود.')">{{'حالت: پیپر (آزمایشی)' if paper else 'حالت: واقعی'}}</button></form>

{% if real.drain and real.pos %}<p>در حال خاموش شدن: منتظر بسته شدن معامله‌ی باز</p>{% endif %}
{% if note %}<p class="{{'g' if note_ok else 'r'}}">{{note}}</p>{% endif %}
<h3>{{t.market}}</h3><form method="post" action="/action"><input type="hidden" name="csrf" value="{{csrf}}"><div class="cards">{% for m in market %}<div class="pos" style="margin:0">
<div class="row" style="border:0"><b style="color:#fbbf24">{{m[0]}}</b><b dir="ltr">{{m[1]}}</b></div>
{% for label in ['RSI','MACD','روند','سیگنال'] %}<div class="row"><span>{{label}}</span><span dir="ltr" style="text-align:end">{{m[loop.index+1]}}</span></div>{% endfor %}
<div style="display:flex"><button style="flex:1;background:#047857" name="do" value="live_buy:{{m[0]}}" onclick="return confirm('خرید {{'پیپر' if paper else 'واقعی'}} (لانگ) {{m[0]}} با اهرم {{real.lev}} و مبلغ {{real.budget or 'کل موجودی'}}؟')">خرید</button>
<button style="flex:1;background:#be123c" name="do" value="live_sell:{{m[0]}}" onclick="return confirm('بستن پوزیشن {{m[0]}}؟')">فروش</button></div></div>{% endfor %}</div></form></section>
<section id="positions">{% if paper %}<h3>پوزیشن‌های کاغذی</h3><p>باز: {{pw.rows|length}} از ۱۰</p>
{% for p in pw.rows %}<div class="pos"><div class="row" style="border:0"><span dir="ltr"><b>{{p.symbol}}</b> <b class="{{'g' if p.side>0 else 'r'}}">{{'LONG' if p.side>0 else 'SHORT'}}</b> · {{'%.3g'|format(p.lev)}}x</span><b dir="ltr" class="{{'g' if p.pnl>=0 else 'r'}}">{{'%+.3f $'|format(p.pnl)}}</b></div>
<div class="row"><span>ورود</span><b dir="ltr">{{'%.6g'|format(p.entry)}}</b></div><div class="row"><span>حد ضرر</span><b dir="ltr">{{'%.6g'|format(p.stop)}}</b></div><div class="row"><span>حد سود</span><b dir="ltr">{{'%.6g'|format(p.tp)}}</b></div>
<form method="post" action="/action"><input type="hidden" name="csrf" value="{{csrf}}"><button name="do" value="live_sell:{{p.symbol[:-4]}}" style="background:#be123c" onclick="return confirm('بستن {{p.symbol}} کاغذی؟')">بستن</button></form></div>
{% else %}<p>معامله‌ی کاغذی بازی نیست.</p>{% endfor %}{% else %}<h3>پوزیشن باز (واقعی)</h3>{% if real_card %}{% set c = real_card %}<div class="pos" style="border-inline-start:5px solid {{'#f59e0b' if not c.ready else ('#22c55e' if c.pnl is none or c.pnl>=0 else '#ef4444')}}">
<div class="row" style="border:0"><span dir="ltr"><b>{{c.symbol}}</b> <b class="{{'g' if c.side=='LONG' else 'r'}}">{{c.side}}</b> · {{c.lev}}x</span>{% if c.pnl is not none %}<b dir="ltr" class="{{'g' if c.pnl>=0 else 'r'}}">{{'%+.3f $'|format(c.pnl)}} ({{'%+.1f'|format(c.pnl_pct)}}%)</b>{% endif %}</div>
{% if not c.ready %}<div class="row"><span>⚠️ سفارش فرستاده شده ولی حد ضرر/سود هنوز تأیید نشده</span></div>{% endif %}
{% for label,val in c.rows %}<div class="row"><span>{{label}}</span><b dir="ltr">{{val}}</b></div>{% endfor %}
<form method="post" action="/action" style="margin-top:8px"><input type="hidden" name="csrf" value="{{csrf}}">
<button name="do" value="live_close" style="background:#be123c;width:100%" onclick="return confirm('بستن پوزیشن واقعی {{c.symbol}}؟')">بستن پوزیشن</button></form>
</div>{% else %}<div class="pos">پوزیشن باز واقعی ندارید.</div>{% endif %}
{% endif %}</section>
<section id="history"><h3>تاریخچه</h3>
{% for x in real.trades %}<div class="pos" style="border-inline-start:5px solid {{'#22c55e' if x.pnl is not none and x.pnl>=0 else '#ef4444' if x.pnl is not none else '#f59e0b'}}">
<div class="row" style="border:0"><span dir="ltr"><b style="background:{{'#b45309' if x.paper else '#047857'}};border-radius:6px;padding:2px 6px">{{'پیپر' if x.paper else 'واقعی'}}</b> <b>{{x.symbol}}</b> <b class="{{'g' if (x.side or 'LONG')=='LONG' else 'r'}}">{{x.side or 'LONG'}}</b>{% if x.lev %} · {{'%.3g'|format(x.lev)}}x{% endif %}</span>
{% if x.pnl is not none %}<b dir="ltr" class="{{'g' if x.pnl>=0 else 'r'}}">{{'%+.3f $'|format(x.pnl)}}</b>{% else %}<b dir="ltr">—</b>{% endif %}</div>
<div class="row"><span>زمان خروج</span><b dir="ltr">{{x.time}}</b></div>
{% if x.qty %}<div class="row"><span>مقدار</span><b dir="ltr">{{'%.6g'|format(x.qty)}}</b></div>{% endif %}
<div class="row"><span>قیمت ورود</span><b dir="ltr">{{'%.6g'|format(x.entry) if x.entry else '—'}}</b></div>
<div class="row"><span>قیمت خروج</span><b dir="ltr">{{'%.6g'|format(x.exit) if x.exit else '—'}}</b></div>
{% if x.entry and x.exit %}<div class="row"><span>تغییر قیمت</span><b dir="ltr" class="{{'g' if ((x.side or 'LONG')=='LONG' and x.exit>=x.entry) or ((x.side or 'LONG')=='SHORT' and x.exit<=x.entry) else 'r'}}">{{'%+.2f%%'|format(((x.exit/x.entry)-1)*100 if (x.side or 'LONG')=='LONG' else (1-(x.exit/x.entry))*100)}}</b></div>{% endif %}
{% if x.stop %}<div class="row"><span>حد ضرر</span><b dir="ltr">{{x.stop}}</b></div>{% endif %}
{% if x.tp %}<div class="row"><span>حد سود</span><b dir="ltr">{{x.tp}}</b></div>{% endif %}
{% if x.fee_est is defined and x.fee_est is not none %}<div class="row"><span>کارمزد تخمینی</span><b dir="ltr">${{'%.4f'|format(x.fee_est)}}</b></div>{% endif %}
{% if x.held is defined and x.held is not none %}<div class="row"><span>مدت نگه‌داری</span><b dir="ltr">{{'%d:%02d'|format(x.held//60, x.held%60)}}</b></div>{% endif %}
<div class="row"><span>دلیل خروج</span><b dir="auto">{{x.why}}</b></div>
</div>{% else %}<div class="pos">هنوز معامله‌ای نیست</div>{% endfor %}
<p class="pos"><small>حداکثر ۱۰ معامله آخر نگه داشته می‌شود.</small></p>
</section>
<section id="chart"><h3>{{t.chart}}</h3>
<select id="coin">{% for m in market %}<option>{{m[0]}}</option>{% endfor %}</select>
<div id="tf">{% for i in ['1m','5m','15m','1h','4h','1d','1w','1M'] %}<button data-i="{{i}}">{{i}}</button>{% endfor %}</div>
<canvas id="cv" style="width:100%;height:340px;direction:ltr"></canvas><p id="info" dir="ltr"></p></section>
<section id="wallet"><h3>{{t.wallet}}</h3>
<div class="pos"><b>👛 کیف پول اصلی</b> <small>{{wallet.time}}</small><div class="row"><span>USDT</span><b dir="ltr">{{'%g'|format(wallet.usdt) if wallet.usdt is not none else '—'}}</b></div>
<div class="row"><span>{{all_coins[real.coin].symbol}}</span><b dir="ltr">{{'%g'|format(wallet.coin)}}</b></div><small>برای دیدن همه ارزها «بررسی اتصال» را بزنید.</small></div>
<form class="pos" method="post" action="/action"><input type="hidden" name="csrf" value="{{csrf}}"><b>{{t.connection}}</b><br>
<button name="do" value="ex_check">{{t.check}}</button>
{% if account.error %}<p class="r" dir="auto">🔴 {{account.error}} · {{account.time}}</p>{% endif %}
{% if account.data %}<p class="g">🟢 {{t.connected}} · {{account.time}}</p>
{% if account.data.canWithdraw %}<p class="r">⚠️ {{t.withdraw_warn}}</p>{% endif %}
<div class="row"><span>{{t.maker_ex}}</span><b dir="ltr">{{account.data.makerCommission}}</b></div>
<div class="row"><span>{{t.taker}}</span><b dir="ltr">{{account.data.takerCommission}}</b></div>
{% for x in account.data.balances if x.free|float > 0 or x.freeze|float > 0 %}<div class="row"><span>{{x.asset}}</span><b dir="ltr">{{'%g'|format(x.free|float)}} (+{{'%g'|format(x.freeze|float)}})</b></div>{% endfor %}{% endif %}</form>
</section>
<section id="backtest"><h3>بکتست (فیوچرز)</h3>
<select id="bc"><option value="auto">همه ارزها (خودکار)</option>{% for c in ['BTC','ETH','SOL','XRP','BNB','TRX','DOGE','AVAX','NEAR','ADA'] %}<option>{{c}}</option>{% endfor %}</select>
<select id="bd"><option value="3">۳ روز</option><option value="7" selected>۷ روز</option><option value="14">۱۴ روز</option></select>
<select id="bl">{% for n in [1,2,3,5,10] %}<option value="{{n}}">اهرم {{n}}</option>{% endfor %}</select>
<label><input type="checkbox" id="bs"> با شورت</label> <button id="bgo">اجرا</button>
<p id="bout"></p><p>سود و ضرر، درصدِ مارجین هر معامله و بعد از کارمزد است. هزینه‌ی تأمین مالی و لیکویید شدن دقیق حساب نشده. نتیجه‌ی گذشته تضمین آینده نیست.</p></section>
<section id="account"><h3>ثبت نام و ورود</h3></section>
<section id="settings"><h3>تنظیمات</h3>{% if note %}<p class="{{'g' if note_ok else 'r'}}">{{note}}</p>{% endif %}
{% set f %}<form method="post" action="/action" autocomplete="off"><input type="hidden" name="csrf" value="{{csrf}}">{% endset %}
{% macro num(label,name,value) %}<div class="row"><span>{{label}}</span><input type="number" step="any" name="{{name}}" value="{{value}}"></div>{% endmacro %}
{% macro check(label,name,on) %}<div class="row"><span>{{label}}</span><input type="checkbox" name="{{name}}" {{'checked' if on}}></div>{% endmacro %}
<details class="pos"><summary>✈️ تلگرام</summary>{{f}}
<input class="f" type="password" name="tg_token" autocomplete="new-password" placeholder="Bot token {{masked.tg_token}}">
<input class="f" name="tg_chat" placeholder="Chat ID {{masked.tg_chat}}">
<button name="do" value="telegram">ذخیره</button><button name="do" value="tg_test">تست</button><button name="do" value="tg_clear">حذف</button></form></details>
<details class="pos"><summary>🔑 صرافی و منبع قیمت</summary>{{f}}<b>کلید تبدیل (معامله فقط در تبدیل انجام می‌شود)</b>
<input class="f" type="password" name="ex_key" autocomplete="new-password" placeholder="API Key {{masked.ex_key}}">
<input class="f" type="password" name="ex_secret" autocomplete="new-password" placeholder="Secret Key {{masked.ex_secret}}">
<button name="do" value="exchange">ذخیره</button><button name="do" value="ex_clear">حذف</button></form>
{{f}}<b>منبع دلخواه قیمت (آدرس API، نه صفحه‌ی سایت)</b>
<input class="f" name="price_url" value="{{cfg('price_url')}}" placeholder="https://.../price?symbol={symbol}USDT">
<input class="f" name="price_path" value="{{cfg('price_path')}}" placeholder="جای قیمت در پاسخ، مثلا price یا data.last">
<small>خالی بگذارید تا فقط تبدیل باشد. قیمتی که بیش از ۲٪ با تبدیل فرق کند نادیده گرفته می‌شود.</small><br><button name="do" value="cfg_price">تست و ذخیره</button></form></details>
<details class="pos"><summary>🎯 شرط ورود و خروج</summary>{{f}}
{{num('لانگ: RSI تا این عدد','long_rsi',cfg('long_rsi'))}}{{num('شورت: RSI از این عدد','short_rsi',cfg('short_rsi'))}}
{{check('شورت فعال (اهرم بالای ۱)','short',real.short)}}{{check('شورت در شکست کف','momentum',cfg('momentum'))}}
<div class="row"><span>حد ضرر و سود</span><select name="stop_mode"><option value="auto">خودکار (نوسان)</option><option value="manual" {{'selected' if cfg('stop_mode')=='manual'}}>دستی (درصد بخش پول)</option></select></div>
{{num('نسبت سود به ضرر (خودکار)','tp_r',cfg('tp_r'))}}{{check('خروج با RSI/MACD در سود','ind_exit',cfg('ind_exit'))}}{{num('RSI خروج','rsi_exit',cfg('rsi_exit'))}}
{{num('فاصله‌ی بین دو ورود (دقیقه)','cooldown',cfg('cooldown'))}}<button name="do" value="cfg_rules">ذخیره</button></form></details>
<details class="pos"><summary>💰 تقسیم پول و ریسک</summary>{{f}}
<div class="row"><span>ارز</span><select name="coin"><option value="auto">خودکار (چند ارز)</option>{% for k,i in all_coins.items() %}<option value="{{k}}" {{'selected' if not real.auto and real.coin==k}}>{{i.symbol}}</option>{% endfor %}</select></div>
{{num('مبلغ پایه (USDT)','budget',real.budget)}}{{num('حداقل هر معامله (۰=بدون)','min_amount',cfg('min_amount'))}}{{num('حداکثر هر معامله (۰=بدون)','max_amount',cfg('max_amount'))}}
{{num('ضریب (اهرم)','lev',real.lev)}}{{num('حد ضرر ٪','stop',real.stop)}}{{num('حد سود ٪','tp',real.tp)}}
<p><b>سهم هر ارز از مبلغ پایه (٪)</b><br><small>۰ یعنی ربات آن ارز را نخرد. هر بار فقط یک پوزیشن باز می‌شود.</small></p>
{% for k,i in all_coins.items() %}{{num(i.symbol,'alloc_'+k,cfg('alloc').get(k,100))}}{% endfor %}<button name="do" value="cfg_money">ذخیره</button></form></details>
<details class="pos"><summary>🛡️ پیشنهاد من: محافظت و کنترل</summary>{{f}}
{{num('سقف ضرر روزانه USDT (۰=خاموش)','day_loss',cfg('day_loss'))}}{{num('خاموشی بعد از چند ضرر پشت سر هم','max_losses',cfg('max_losses'))}}{{num('حداکثر معامله در روز','day_trades',cfg('day_trades'))}}
<button name="do" value="cfg_guard">ذخیره</button></form>
{{f}}<p>ربات: <b>{{'روشن' if real.on else 'خاموش'}}</b> <span class="r">{{real.error}}</span></p>
<button name="do" value="live_stop" style="background:#be123c" onclick="return confirm('ربات خاموش و پوزیشن همین حالا بسته شود؟')">توقف اضطراری</button></form></details>
<details class="pos"><summary>🧰 خطاها و عیب‌یابی</summary>{{f}}<p class="r">{{real.error or 'خطایی ثبت نشده'}}</p>
<button name="do" value="live_check">عیب‌یابی</button><button name="do" value="live_forget" onclick="return confirm('حافظه‌ی پوزیشن ربات پاک و ربات خاموش می‌شود. حساب تبدیل را دستی بررسی کرده‌اید؟')">پاک کردن اجباری</button></form>
{% for line in real.log %}<div dir="ltr"><small>{{line}}</small></div>{% endfor %}</details>
<details class="pos"><summary>🌐 زبان / Language</summary><a class="b" href="/lang/fa">فارسی</a><a class="b" href="/lang/en">English</a></details></section>

<div id="bar"><a href="#positions" class=""><i><svg viewBox="0 0 24 24"><path d="M4 19h16M6 16V9m6 7V5m6 11v-5"/></svg></i>{{t.positions_s}}</a><a href="#chart" class=""><i><svg viewBox="0 0 24 24"><path d="M7 3v4m0 8v4M5 7h4v8H5zM17 5v3m0 9v3M15 8h4v9h-4z"/></svg></i>{{t.chart_s}}</a><a href="#home" class="mid"><i><svg viewBox="0 0 24 24"><path d="M3 11l9-8 9 8M5 10v10h14V10"/></svg></i>{{t.home_s}}</a><a href="#history" class=""><i><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg></i>{{t.history_s}}</a><a href="#wallet" class=""><i><svg viewBox="0 0 24 24"><path d="M4 6h15v13H4zM4 9h15M15 14h4"/></svg></i>{{t.wallet_s}}</a></div>
<script>const nav=document.getElementById('nav');
function show(){let k=location.hash.slice(1);if(!document.querySelector('section[id="'+k+'"]'))k='home';
document.querySelectorAll('section').forEach(e=>e.classList.toggle('on',e.id===k));
nav.querySelectorAll('a').forEach(a=>a.classList.toggle('on',a.hash==='#'+k));nav.classList.remove('on');
document.querySelectorAll('#bar a').forEach(a=>a.classList.toggle('on',a.hash==='#'+k));if(k==='chart')load()}
const $=i=>document.getElementById(i);let tf='15m';
$('bgo').onclick=async()=>{const o=$('bout');$('bgo').disabled=true;o.textContent='در حال محاسبه…';
try{const r=await fetch('/backtest?coin='+$('bc').value+'&days='+$('bd').value+'&lev='+$('bl').value+'&short='+($('bs').checked?1:0));
const d=await r.json();o.textContent=d.error||('ارزهای بررسی‌شده: '+d.coins+' | معاملات: '+d.count+' | برنده: '+d.wins+' | جمع: '+d.total+'% | میانگین: '+d.avg+'% | بیشترین افت: '+d.drop+'%')}
catch(e){o.textContent='خطا: '+e}$('bgo').disabled=false};
try{tf=localStorage.tf||tf;$('coin').value=localStorage.coin||'BTC'}catch(e){}
async function load(){const c=$('coin').value,i=tf;
document.querySelectorAll('#tf button').forEach(b=>b.classList.toggle('on',b.dataset.i===i));
try{const r=await fetch('/candles?coin='+c+'&interval='+i);if(!r.ok)throw r.status;const d=await r.json();
if(c===$('coin').value&&i===tf)draw(d)}catch(e){$('info').textContent='Error: '+e}}
function draw(d){const v=$('cv'),p=devicePixelRatio||1,W=v.clientWidth,H=v.clientHeight;v.width=W*p;v.height=H*p;
const g=v.getContext('2d');g.scale(p,p);if(!d.length)return;
const L=62,B=34,T=10,hi=Math.max(...d.map(k=>k[2])),lo=Math.min(...d.map(k=>k[3])),w=(W-L-4)/d.length,
y=x=>T+(hi-x)/(hi-lo||1)*(H-T-B),z=n=>String(n).padStart(2,'0'),day=tf==='1d'||tf==='1w'||tf==='1M';
g.font='10px sans-serif';
for(let n=0;n<5;n++){const x=lo+(hi-lo)*n/4;g.fillStyle='#ffffff22';g.fillRect(L,y(x),W-L,1);g.fillStyle='#9ca3af';g.textAlign='right';g.fillText(x.toPrecision(6),L-5,y(x)+3)}
d.forEach((k,n)=>{g.fillStyle=k[4]>=k[1]?'#22c55e':'#ef4444';const x=L+n*w;
g.fillRect(x+w/2-.5,y(k[2]),1,y(k[3])-y(k[2]));g.fillRect(x+1,y(Math.max(k[1],k[4])),Math.max(w-2,1),Math.max(Math.abs(y(k[1])-y(k[4])),1))});
g.textAlign='center';g.fillStyle='#9ca3af';const m=Math.min(5,d.length);
for(let n=0;n<m;n++){const i=m>1?Math.round(n*(d.length-1)/(m-1)):0,t=new Date(d[i][0]),x=Math.min(Math.max(L+i*w+w/2,L+18),W-18);
g.fillStyle='#ffffff22';g.fillRect(L+i*w+w/2,H-B,1,4);g.fillStyle='#9ca3af';
g.fillText(day?t.getFullYear()+'':z(t.getHours())+':'+z(t.getMinutes()),x,H-B+16);g.fillText(z(t.getMonth()+1)+'/'+z(t.getDate()),x,H-B+28)}
const l=d[d.length-1];$('info').textContent='O '+l[1]+'  H '+l[2]+'  L '+l[3]+'  C '+l[4]}
$('coin').onchange=()=>{try{localStorage.coin=$('coin').value}catch(e){}load()};
document.querySelectorAll('#tf button').forEach(b=>b.onclick=()=>{tf=b.dataset.i;try{localStorage.tf=tf}catch(e){}load()});
document.getElementById('menu').onclick=e=>{e.stopPropagation();nav.classList.toggle('on')};
document.onclick=e=>{if(!nav.contains(e.target))nav.classList.remove('on')};
onhashchange=()=>{show();document.querySelectorAll('#settings details').forEach(d=>d.open=false)};show();
let busy=false;
function patch(a,b){const x=[...a.childNodes],y=[...b.childNodes];
y.forEach((n,i)=>{const o=x[i];if(!o)a.appendChild(n);
else if(o.nodeName!==n.nodeName)o.replaceWith(n);
else if(n.nodeType!==1){if(o.nodeValue!==n.nodeValue)o.nodeValue=n.nodeValue}
else{for(const t of [...o.attributes])if(!n.hasAttribute(t.name))o.removeAttribute(t.name);
for(const t of n.attributes)if(o.getAttribute(t.name)!==t.value)o.setAttribute(t.name,t.value);patch(o,n)}});
x.slice(y.length).forEach(o=>o.remove())}
async function refresh(){if(busy||document.hidden)return;busy=true;
try{const r=await fetch('/',{cache:'no-store'});if(r.ok){const d=new DOMParser().parseFromString(await r.text(),'text/html');
document.body.classList.add('live');
for(const id of ['home','positions','history']){const a=$(id),b=d.getElementById(id);
if(a&&b&&!a.querySelector('details[open]'))patch(a,b)}}}catch(e){}busy=false}
setInterval(refresh,3000);setInterval(()=>{if(location.hash==='#chart')load()},10000)</script></html>'''


TEXT = {
    'fa': dict(coins='ارزها', coins_help='ارز خاموش، خرید جدید ندارد ولی پوزیشن بازش مثل قبل مدیریت می\u200cشود.', is_on='روشن', is_off='خاموش', sell='فروش', wd_title='برداشت پول', wd_help='پوزیشن جدید باز نمی\u200cشود و پوزیشن\u200cهای باز با همان قوانین قبلی بسته می\u200cشوند. ربات را «توقف» نکنید.', wd_on='فعال کردن حالت برداشت', wd_off='بازگشت به معامله عادی', wd_on_title='حالت برداشت فعال است', wd_done='همه پول نقد است.', paper='حالت کاغذی: هیچ سفارشی به صرافی فرستاده نمی\u200cشود.', connection='اتصال تبدیل', check='بررسی اتصال و موجودی', connected='وصل شد', withdraw_warn='این کلید دسترسی برداشت دارد؛ آن را حذف کنید و کلید بدون برداشت بسازید.', taker='کارمزد تیکر (عدد صرافی)', progress='سنجش استراتژی', closed_count='معاملات بسته\u200cشده', open_net='سود/زیان پوزیشن\u200cهای باز', dry='سفارش\u200cهای آزمایشی (ارسال نشده)', no_orders='هنوز سفارشی ساخته نشده.', gross='سود/زیان قبل از کارمزد', net_after='سود خالص (بعد از کارمزد)', total_net='جمع سود خالص', total_fee='جمع کارمزد', wins='معاملات سودده', risk_title='حساسیت و ریسک', risk_current='فعلی (بدون تغییر)', risk_low='محتاط ۵٪', risk_medium='متعادل ۱۰٪', risk_high='جسور ۲۰٪', risk_help='درصد: حداکثر ضرر از بودجه هر ارز اگر حد ضرر بخورد. سیگنال\u200cها تغییر نمی\u200cکنند، فقط حجم معامله.', fee_rate='کارمزد هر طرف (٪)', max_open='حداکثر پوزیشن هم\u200cزمان', unlimited='بدون محدودیت', tg='ربات تلگرام', tg_token='توکن ربات', tg_chat='شناسه چت', test='تست', delete='حذف', exchange='صرافی', ex_help='معامله کاغذی است؛ کلیدها فقط برای خواندن موجودی استفاده می‌شوند. کلید بدون دسترسی برداشت بسازید.', saved='✅ ذخیره شد', failed='❌ انجام نشد', sent='✅ پیام تست ارسال شد', home='داشبورد', opened='ساعت ورود', closed='ساعت خروج', entry_price='قیمت ورود', exit_price='قیمت خروج', fee='کارمزد', why_in='دلیل ورود', why_out='دلیل خروج', empty='هنوز معامله‌ای بسته نشده.', why_long='روند ۱۵د صعودی، RSI={rsi}، MACD صعودی', why_short='روند ۱۵د نزولی، RSI={rsi}، MACD نزولی', chart='نمودار کندل', wallet='کیف پول', soon='بعداً با اتصال به صرافی واقعی فعال می‌شود.', home_s='داشبورد', chart_s='کندل', wallet_s='کیف پول', positions_s='پوزیشن‌ها', history_s='تاریخچه', margin='سرمایه درگیر', value='ارزش فعلی', net='سود/زیان فعلی', sl='در حد ضرر', tp='در حد سود', tabdeal='قیمت زنده (تبدیل)', storage='حافظه (Upstash)', exit='کندل روند ۱۵ دقیقه', candles='کندل (منبع خودکار)', positions='پوزیشن‌های باز', market='بازار', history='تاریخچه', maker_title='حالت میکر (سفارش لیمیت)', maker_help='خاموش = حالت فعلی (سفارش بازار، کارمزد تیکر). روشن = ورود و حد سود با سفارش لیمیت و کارمزد میکر؛ حد ضرر همیشه تیکر است. سفارشی که قیمت به آن نرسد لغو می\u200cشود.', maker_state='وضعیت', maker_on_s='روشن (میکر)', maker_off_s='خاموش (حالت فعلی)', maker_fee='کارمزد میکر (٪)', maker_enable='روشن کردن حالت میکر', maker_disable='بازگشت به حالت فعلی (تیکر)', maker_save='ذخیره کارمزد', maker_ex='کارمزد میکر (عدد صرافی)', m_entry='ورودهای پرشده / کل', m_exit='خروج\u200cهای پرشده / کل', settings='تنظیمات',
               total='کل دارایی', cash='نقد', crypto='دارایی ارزی', pnl='سود/زیان', start='شروع', stop='توقف', close='بستن همه',
               confirm='همه پوزیشن‌ها بسته شوند؟', lev='اهرم', save='ثبت', language='زبان',
               pcols=['ارز', 'ورود', 'قیمت', 'حد ضرر', 'حد سود', 'خالص'],
               mcols=['ارز', 'قیمت $', 'RSI (↓کمینه ۱۰ کندل)', 'MACD', 'EMA50 ۱۵د', 'ورود'], hcols=['ارز', 'زمان', 'خالص', 'دلیل']),
    'en': dict(coins='Coins', coins_help='A switched-off coin gets no new trades; its open position is still managed.', is_on='On', is_off='Off', sell='Sell', wd_title='Withdraw money', wd_help='No new positions; open ones close by the usual rules. Do not press Stop.', wd_on='Turn on withdraw mode', wd_off='Resume normal trading', wd_on_title='Withdraw mode is on', wd_done='All money is cash.', paper='Paper mode: no order is ever sent to the exchange.', connection='Tabdeal read-only connection', check='Check connection and balance', connected='Connected', withdraw_warn='This key can withdraw; delete it and create one without withdrawal.', taker='Taker commission (exchange value)', progress='Strategy check', closed_count='Closed trades', open_net='Open positions P/L', dry='Dry-run orders (not sent)', no_orders='No orders built yet.', gross='P/L before fees', net_after='Net profit (after fees)', total_net='Total net profit', total_fee='Total fees', wins='Winning trades', risk_title='Sensitivity and risk', risk_current='Current (unchanged)', risk_low='Careful 5%', risk_medium='Balanced 10%', risk_high='Bold 20%', risk_help='Percent: the most a coin budget loses if the stop is hit. Signals stay the same, only trade size changes.', fee_rate='Fee per side (%)', max_open='Max open positions', unlimited='No limit', tg='Telegram bot', tg_token='Bot token', tg_chat='Chat ID', test='Test', delete='Delete', exchange='Exchange', ex_help='This is still paper trading; keys are only used to read the balance. Create a key without withdrawal permission.', saved='✅ Saved', failed='❌ Failed', sent='✅ Test message sent', home='Dashboard', opened='Opened', closed='Closed', entry_price='Entry price', exit_price='Exit price', fee='Fees', why_in='Entry reason', why_out='Exit reason', empty='No closed trades yet.', why_long='15m uptrend, RSI={rsi}, MACD bullish', why_short='15m downtrend, RSI={rsi}, MACD bearish', chart='Candle chart', wallet='Wallet', soon='Will be enabled once a real exchange is connected.', home_s='Home', chart_s='Chart', wallet_s='Wallet', positions_s='Positions', history_s='History', margin='Invested', value='Current value', net='Current P/L', sl='At stop-loss', tp='At take-profit', tabdeal='Live price (Tabdeal)', storage='Storage (Upstash)', exit='15m trend candles', candles='Candles (auto source)', positions='Open positions', market='Market', history='History', maker_title='Maker mode (limit orders)', maker_help='Off = current behaviour (market orders, taker fee). On = entries and take-profit use limit orders at the maker fee; stop-loss is always taker. An order the price never reaches is cancelled.', maker_state='Status', maker_on_s='On (maker)', maker_off_s='Off (current behaviour)', maker_fee='Maker fee (%)', maker_enable='Turn on maker mode', maker_disable='Back to current mode (taker)', maker_save='Save fee', maker_ex='Maker commission (exchange value)', m_entry='Entries filled / total', m_exit='Exits filled / total', settings='Settings',
               total='Total', cash='Cash', crypto='Crypto assets', pnl='P/L', start='Start', stop='Stop', close='Close all',
               confirm='Close all positions?', lev='Leverage', save='Save', language='Language',
               pcols=['Coin', 'Entry', 'Price', 'Stop', 'Target', 'Net'],
               mcols=['Coin', 'Price $', 'RSI (↓ low of last 10)', 'MACD', '15m EMA50', 'Entry'], hcols=['Coin', 'Time', 'Net', 'Reason']),
}


@app.get('/lang/<code>')
def set_lang(code):
    r = redirect('/#settings')
    if code in TEXT:
        r.set_cookie('lang', code, max_age=31536000, samesite='Lax')
    return r


TEHRAN = timezone(timedelta(hours=3, minutes=30))
REASONS_FA = [('Trailing stop', 'حد ضرر دنبال‌شونده'), ('Breakeven', 'حد ضرر سربه‌سر'), ('Stop loss', 'حد ضرر'), ('Take-profit', 'حد سود'),
              ('15m RSI', 'خروج با RSI ۱۵ دقیقه'), ('15m MACD', 'خروج با MACD ۱۵ دقیقه'),
              ('RSI exit', 'خروج در سود با RSI'), ('MACD exit', 'خروج در سود با MACD'), ('Manual', 'بستن دستی')]


def history_cards(lang):
    t, cards = TEXT[lang], []
    for x in bot.trades[::-1]:
        closed = x.get('id', 0) / 1e9
        opened = closed - (x.get('holding_seconds') or 0)
        clock = lambda ts: datetime.fromtimestamp(ts, TEHRAN).strftime('%m-%d  %H:%M:%S')
        side, info, reason = x.get('direction') or 'LONG', x.get('entry_info'), str(x.get('reason', ''))
        why = '—'
        if info:
            why = t['why_long' if side == 'LONG' else 'why_short'].format(rsi=info['rsi'])
            if info.get('adds'):
                why += f" (+{info['adds']} DCA)"
        if lang == 'fa':
            reason = next((fa for en, fa in REASONS_FA if reason.startswith(en)), reason)
        rows = [(t['opened'], clock(opened)), (t['closed'], clock(closed)),
                (t['margin'], f"${x.get('used_margin') or 0:,.2f}"),
                (t['entry_price'], f"${x.get('buy_price') or 0:,.6g}"),
                (t['exit_price'], f"${x.get('sell_price') or 0:,.6g}"),
                (t['gross'], f"{x.get('gross_pnl') or 0:+,.2f} $"),
                (t['fee'], f"${x.get('total_fees') or 0:,.2f}"),
                (t['net_after'], f"{x.get('net_pnl') or 0:+,.2f} $"),
                (t['why_in'], why), (t['why_out'], reason)]
        cards.append(dict(coin=x.get('coin'), side=side, net=x.get('net_pnl') or 0,
                          pct=x.get('net_pnl_pct') or 0, rows=rows))
    return cards



XL = {'fa': dict(qty='مقدار', entry='قیمت ورود', now='قیمت فعلی', move='تغییر قیمت (به نفع پوزیشن)', best='بهترین قیمت از ورود', notional='ارزش کل پوزیشن',
                  fees='کارمزد ورود پرداخت‌شده', exit_fee='کارمزد خروج (تخمینی)', opened='زمان ورود (تهران)', held='مدت نگه‌داری',
                  rsi_in='RSI هنگام ورود', adds='تعداد افزودن به پوزیشن', stop='قیمت حد ضرر', tp='قیمت حد سود', pct='سود/زیان خالص (٪ از سرمایه)'),
      'en': dict(qty='Quantity', entry='Entry price', now='Current price', move='Price move (in favour)', best='Best price since entry', notional='Position value',
                  fees='Entry fees paid', exit_fee='Exit fee (estimate)', opened='Opened (Tehran)', held='Held for',
                  rsi_in='RSI at entry', adds='Times added to', stop='Stop price', tp='Take-profit price', pct='Net P/L (% of margin)')}

def held_text(seconds, lang):
    m = int(max(0, seconds) // 60)
    d, h, mm = m // 1440, m % 1440 // 60, m % 60
    parts = ([f'{d}{"روز" if lang == "fa" else "d"}'] if d else []) + ([f'{h}{"ساعت" if lang == "fa" else "h"}'] if h else []) + [f'{mm}{"دقیقه" if lang == "fa" else "m"}']
    return ' '.join(parts)


def real_position_card():
    """Everything about the real open position, ready to show as one card (None if there is none)."""
    p = live.s['pos']
    if not p:
        return None
    sym = p['symbol'].replace('_', '')
    coin = next((c for c, i in bot.COINS.items() if i['symbol'] + 'USDT' == sym), live.s['coin'])
    px = bot.last_prices.get(coin)
    side, lev = p.get('side', 1), p.get('lev', 1)
    try:
        entry, qty = float(p.get('entry') or 0), float(p.get('qty') or 0)
    except ValueError:
        entry = qty = 0.0
    stop, tp = float(p.get('stop') or 0), float(p.get('tp') or 0)
    notional = entry * qty
    margin = notional / lev if lev else notional
    # Unrealized after estimated fees (entry + exit)
    gross = side * (px - entry) * qty if px and entry else None
    fee_pct = bot.fee_rate('sl')
    entry_fee_est = (entry * qty * fee_pct) if entry and qty else 0.0
    exit_fee_est = (px * qty * fee_pct) if px and qty else 0.0
    pnl = (gross - entry_fee_est - exit_fee_est) if gross is not None else None
    pct = lambda a, b: side * (a / b - 1) * 100 if a and b else None
    f = lambda v, fmt='%.6g': (fmt % v) if v is not None else '—'
    sign = lambda v, fmt: (fmt % v) if v is not None else '—'
    rows = [('نوع', ('اسپات' if lev == 1 else f'فیوچرز {lev}x')),
            ('مقدار', f(qty)), ('قیمت ورود', f(entry)), ('قیمت فعلی', f(px)),
            ('تغییر قیمت (به نفع پوزیشن)', sign(pct(px, entry), '%+.2f%%')),
            ('حد ضرر', f'{p.get("stop", "—")}  ({sign(pct(stop, entry), "%+.2f%%")})'),
            ('حد سود', f'{p.get("tp", "—")}  ({sign(pct(tp, entry), "%+.2f%%")})'),
            ('وجه تضمین (سرمایه درگیر)', f(margin, '%.2f $')), ('ارزش کل پوزیشن', f(notional, '%.2f $')),
            ('کارمزد تخمینی (ورود+خروج)', f(entry_fee_est + exit_fee_est, '%.4f $')),
            ('سود/زیان خالص (بعد از کارمزد)', sign(pnl, '%+.3f $'))]
    if lev > 1 and entry:
        rows.append(('قیمت تقریبی لیکویید شدن', f(entry * (1 - side / lev), '%.6g')))
    if p.get('opened'):
        rows += [('زمان ورود', datetime.fromtimestamp(p['opened'], TEHRAN).strftime('%m-%d %H:%M') + ' (تهران)'),
                 ('مدت نگه‌داری', held_text(time.time() - p['opened'], 'fa'))]
    if p.get('id'):
        rows.append(('شناسه پوزیشن', str(p['id'])))
    return dict(symbol=p['symbol'], ready=bool(p.get('ready')), side='LONG' if side > 0 else 'SHORT', lev=lev,
                pnl=pnl, pnl_pct=(pnl / margin * 100 if pnl is not None and margin else None), rows=rows)


@app.get('/')
def home():
    note = live.note or ''
    note_ok = ('✅' in note and '❌' not in note) or note in ('ذخیره شد', 'خرید انجام شد', 'پوزیشن بسته شد')
    if note_ok and time.time() - getattr(live, 'note_at', 0) > 10:
        note = ''  # success messages disappear after 10 s; problems stay
    with bot.lock:
        opens = [p for p in (bot.position_snapshot(c) for c in bot.COINS) if p]
        cash = sum(bot.cash.values())
        lang0 = request.cookies.get('lang')
        for p in opens:
            # Equity of the position after estimated exit fee (entry fees already left cash)
            p['value'] = p['margin'] + p['gross'] - p['exit_fee_est']
            c, d = p['id'], bot.side[p['id']]
            started = float(bot.position_entry_time.get(c) or 0)
            info = bot.entry_info.get(c) or {}
            p['notional'] = p['qty'] * p['price']
            p['move_pct'] = d * (p['price'] / p['entry'] - 1) * 100 if p['entry'] else 0.0
            p['opened'] = datetime.fromtimestamp(started, TEHRAN).strftime('%m-%d %H:%M') if started else '—'
            p['held'] = held_text(time.time() - started, lang0 if lang0 in TEXT else 'fa') if started else '—'
            p['rsi_in'] = info.get('rsi')
            p['adds'] = info.get('adds', 0)
            p['stop_pct'] = d * (p['stop'] / p['entry'] - 1) * 100 if p['entry'] and p['stop'] else None
            p['tp_pct'] = d * (p['tp'] / p['entry'] - 1) * 100 if p['entry'] and p['tp'] else None
            p['best'] = p['high']
            for key, price in (('sl_usd', p['stop']), ('tp_usd', p['tp'])):
                d = bot.side[p['id']]
                p[key] = (d * (price - p['entry']) * p['qty'] - p['entry_fees']
                          - p['qty'] * price * bot.fee_rate('tp' if key == 'tp_usd' else 'sl'))
        # Mark-to-market after estimated exit fees on open positions
        total = cash + sum(p['margin'] + p['gross'] - p['exit_fee_est'] for p in opens)
        open_pnl = sum(p['net'] for p in opens)
        real_closed_pnl = sum((t.get('pnl') or 0) for t in (live.s.get('trades') or []) if not t.get('paper'))
        market = []
        up, down, warn = '#4ade80', '#f87171', '#94a3b8'
        for c, info in bot.COINS.items():
            price, h = bot.last_prices.get(c), bot.history[c]
            rsi = bot.calculate_rsi(h)
            rsi_min = bot.rsi_low(h, bot.RSI_PERIOD, bot.RSI_LOOKBACK)
            macd, sig = bot.calculate_macd(h)
            tr, gap = bot.trend_info(c)
            rsi_ok = rsi_min is not None and rsi_min <= live.LONG_RSI
            macd_ok = macd is not None and sig is not None and macd > sig
            if rsi is None:
                rsi_cell = '…'
            else:
                rc = up if rsi <= bot.ENTRY_RSI else down if rsi >= 100 - bot.ENTRY_RSI else '#e2e8f0'
                mc = up if rsi_ok else warn
                rsi_cell = Markup(f'<b style="color:{rc}">{rsi:.1f}</b><br><small style="color:{mc}">↓{rsi_min:.1f}</small>')
            if macd is None or sig is None:
                macd_cell = '…'
            else:
                hist = (macd - sig) / price * 100 if price else 0.0
                macd_cell = Markup(f'<b style="color:{up if macd_ok else down}">{"▲" if macd_ok else "▼"}</b><br><small>{hist:+.3f}%</small>')
            if tr == 0 or gap is None:
                ema_cell = '…'
            else:
                ema_cell = Markup(f'<b style="color:{up if tr > 0 else down}">{"▲" if tr > 0 else "▼"}</b><br><small>{gap:+.2f}%</small>')
            ready = rsi_ok and macd_ok and tr == 1
            sig_cell = Markup(f'<b style="color:{up}">✅</b>') if ready else Markup(f'<span style="color:{warn}">—</span>')
            market.append((info['symbol'], f'{price:,.4f}' if price else '--', rsi_cell, macd_cell, ema_cell, sig_cell))
        lang = request.cookies.get('lang')
        lang = lang if lang in TEXT else 'fa'
        return translate(lang, render_template_string(
            PAGE, cfg=live.cfg, paper=live.s.get('paper'), pw=live.paper_wallet(), short=bot.allow_short, real=live.s, diag=live.diagnose(), real_card=real_position_card(), xl=XL[lang], note=note, note_ok=note_ok, wallet=live.wallet, prices=bot.last_prices, all_coins=bot.COINS, lang=lang, t=TEXT[lang], status=status, conn=conn, cash=cash, total=total, pnl=total - bot.INITIAL_CAPITAL, open_pnl=open_pnl, real_closed_pnl=real_closed_pnl,
            opens=opens, market=market, trades=history_cards(lang), csrf=CSRF,
            levs=bot.ALLOWED_LEVERAGES, lev=int(bot.LEVERAGE),
            profiles=bot.RISK_PROFILES, risk=bot.risk_profile, fee_pct=bot.TRADE_FEE_PCT * 100, max_open=bot.max_open,
            masked={k: mask(creds.get(k, '')) for k in SECRET_FIELDS},
            msg=request.args.get('msg') if request.args.get('msg') in ('saved', 'failed', 'sent') else None,
            account=account, withdraw=bot.withdraw_mode,
            maker=bot.maker_mode, maker_fee=bot.MAKER_FEE_PCT * 100, mstats=dict(bot.maker_stats),
            pend=[dict(kind='entry', symbol=bot.COINS[c]['symbol'], side='LONG' if o['signal'] > 0 else 'SHORT', limit=o['limit'])
                  for c, o in bot.pending_entry.items()]
                 + [dict(kind='exit', symbol=bot.COINS[c]['symbol'], side='LONG' if bot.side[c] > 0 else 'SHORT', limit=o['limit'])
                    for c, o in bot.pending_exit.items()],
            coins=[dict(id=c, symbol=i['symbol'], off=c in bot.disabled, open=bot.holdings[c] > 0) for c, i in bot.COINS.items()],
            orders=[dict(o, when=datetime.fromtimestamp(o['time'], TEHRAN).strftime('%m-%d %H:%M')) for o in bot.orders[::-1][:30]],
            sums=dict(count=bot.archived['count'] + len(bot.trades),
                      net=bot.archived['net'] + sum(x.get('net_pnl') or 0 for x in bot.trades),
                      fee=bot.archived['fee'] + sum(x.get('total_fees') or 0 for x in bot.trades),
                      wins=bot.archived['wins'] + sum((x.get('net_pnl') or 0) > 0 for x in bot.trades))))


@app.after_request
def stamp_note(response):
    if request.path == '/action':
        live.note_at = time.time()
    return response


@app.post('/action')
def action():
    do = request.form.get('do')
    if do and do.startswith('cfg_'):
        form, live.note = request.form, ''
        try:
            if do == 'cfg_rules':
                short = bool(form.get('short'))
                live.set_cfg(dict({k: form[k] for k in ('long_rsi', 'short_rsi', 'tp_r', 'rsi_exit', 'cooldown')},
                                  momentum=bool(form.get('momentum')), ind_exit=bool(form.get('ind_exit')),
                                  stop_mode='manual' if form['stop_mode'] == 'manual' else 'auto'))
                live.s['short'] = short
                live.save()
            elif do == 'cfg_money':
                alloc = {c: float(form.get('alloc_' + c) or 0) for c in bot.COINS}
                if not all(0 <= v <= 100 for v in alloc.values()):
                    raise ValueError('سهم هر ارز باید بین ۰ تا ۱۰۰ باشد')
                lev = form['lev']
                live.configure(form['coin'], form['budget'], form['stop'], form['tp'], lev,
                               short=bool(live.s.get('short')) and float(lev or 1) > 1)  # also switches the bot off
                live.set_cfg(dict(alloc=alloc, min_amount=form['min_amount'], max_amount=form['max_amount']))
            elif do == 'cfg_guard':
                live.set_cfg({k: form[k] for k in ('day_loss', 'max_losses', 'day_trades')})
            elif do == 'cfg_price':
                url, path = form['price_url'].strip(), form['price_path'].strip()
                if url:
                    if not url.startswith('https://') or '{symbol}' not in url:
                        raise ValueError('آدرس باید https باشد و {symbol} داشته باشد')
                    if not custom_price(url, path, 'BTC'):
                        raise ValueError('از این آدرس قیمتی خوانده نشد')
                live.set_cfg(dict(price_url=url, price_path=path))
            live.note = live.note or 'ذخیره شد'
        except (KeyError, ValueError) as e:
            live.note = str(e)[:150]
        return redirect('/#settings')
    if do and do.startswith('live_'):
        live.note = ''
        try:
            if do == 'live_save':
                live.configure(*(request.form[k] for k in ('coin', 'budget', 'stop', 'tp', 'lev')), short=bool(request.form.get('short')))
            elif do == 'live_on':
                live.enable()
            elif do == 'live_stop':
                live.emergency()
            elif do == 'live_close':
                with live.lock:
                    if live.s.get('pos') and live.s['pos'].get('ready'):
                        live.close('Manual close')
                    else:
                        live.note = 'پوزیشن باز آماده‌ای نیست'
            elif do.startswith(('live_buy:', 'live_sell:')):
                name, symbol = do.split(':', 1)
                coin = next(c for c, i in bot.COINS.items() if i['symbol'] == symbol)
                if name == 'live_sell':
                    live.manual_sell(coin)
                elif conn['tabdeal'][0]:
                    live.manual_buy(coin)
                else:
                    live.note = 'قیمت زنده قطع است؛ خرید انجام نشد'
            elif do in ('live_paper:', 'live_real:'):
                live.set_paper(do == 'live_paper:')
            elif do == 'live_off':
                live.soft_off()
            elif do == 'live_check':
                live.note = ' | '.join(('✅ ' if ok else '❌ ') + label for label, ok in live.self_check())
            elif do == 'live_forget':
                live.forget()
        except KeyError:
            live.note = 'فرم قدیمی است؛ صفحه را تازه کنید'
        except ValueError as e:
            live.note = str(e)
        except Exception as e:
            live.note = str(e)[:150]
        return redirect('/#positions' if do == 'live_close' else '/#home' if ':' in do or do in ('live_on', 'live_off') else '/#settings')
    if do == 'start':
        running.set()
    elif do == 'stop':
        running.clear()
    elif do == 'close':
        bot.close_all_positions()
    elif do in ('options', 'telegram', 'exchange', 'tg_clear', 'ex_clear', 'tg_test'):
        if do in ('exchange', 'ex_clear'):
            account.update(data=None, error='', time='')
        msg = 'saved'
        try:
            if do == 'options':
                leverage = int(request.form['lev'])
                bot.set_options(request.form['risk'], request.form['fee'], request.form['max_open'])
                bot.set_leverage(leverage)
            elif do == 'tg_test':
                msg = 'sent' if telegram('✅ PaperTrader test') else 'failed'
            else:
                fields = SECRET_FIELDS[:2] if do in ('telegram', 'tg_clear') else SECRET_FIELDS[2:]
                for name in fields:
                    if do.endswith('clear'):
                        creds.pop(name, None)
                    elif request.form.get(name, '').strip():  # empty box keeps the old value
                        creds[name] = request.form[name].strip()
                save_secrets()
        except (KeyError, ValueError, OSError, requests.RequestException):
            msg = 'failed'
        return redirect(f'/?msg={msg}#' + 'settings')
    elif do in ('maker_on', 'maker_off', 'maker_save'):
        msg = 'saved'
        try:
            bot.set_maker(bot.maker_mode if do == 'maker_save' else do == 'maker_on', request.form['maker_fee'])
        except (KeyError, ValueError):
            msg = 'failed'
        return redirect(f'/?msg={msg}#settings')
    elif do in ('withdraw_on', 'withdraw_off'):
        bot.set_withdraw_mode(do == 'withdraw_on')
    elif do and do.startswith(('toggle:', 'sell:')):
        name, coin = do.split(':', 1)
        try:
            bot.toggle_coin(coin) if name == 'toggle' else bot.sell_coin(coin)
        except ValueError:
            abort(400)
    elif do in ('short_on', 'short_off'):
        with bot.lock:
            bot.allow_short = do == 'short_on'
            bot.save_state()
    elif do == 'ex_check':
        key, secret = creds.get('ex_key'), creds.get('ex_secret')
        data, error = read_account(key, secret) if key and secret else (None, 'API Key / Secret?')
        account.update(data=data, error=error, time=datetime.now(TEHRAN).strftime('%H:%M:%S'))
        return redirect('/#wallet')
    return redirect('/#home')


@app.get('/backtest')
def run_backtest():
    a = request.args
    coin = next((k for k, v in bot.COINS.items() if v['symbol'] == a.get('coin')), None)
    days, lev = a.get('days', 0, int), a.get('lev', 0, int)
    if not (coin or a.get('coin') == 'auto') or days not in (3, 7, 14) or lev not in (1, 2, 3, 5, 10):
        abort(400)
    try:
        names = [coin] if coin else list(bot.COINS)
        data = backtest.fetch_many({c: bot.COINS[c]['symbol'] for c in names}, days)
        return dict(backtest.run(bot, data, lev, a.get('short') == '1' and lev > 1), coins=len(data))
    except RuntimeError as e:
        return {'error': str(e)}


@app.get('/candles')
def candles_chart():
    coin, interval = request.args.get('coin'), request.args.get('interval')
    if coin not in [i['symbol'] for i in bot.COINS.values()] or interval not in (
            '1m', '5m', '15m', '1h', '4h', '1d', '1w', '1M'):
        abort(400)
    rows, _, _ = sources.fetch_rows(coin, interval, 60)
    if not rows:
        abort(502)
    return [[int(r[0] * 1000), r[1], r[2], r[3], r[4]] for r in rows]


@app.get('/probe')
def probe():
    """Read-only: GET a few candidate Tabdeal futures history endpoints and show the raw replies (find real field names)."""
    sym = request.args.get('symbol', 'BTCUSDT')
    paths = ['/r/fapi/v1/userTrades', '/r/fapi/v1/positionHistory', '/r/fapi/v1/historyPosition', '/r/fapi/v1/position/history',
             '/r/fapi/v1/allOrders', '/r/fapi/v1/income', '/r/fapi/v1/positions', '/r/fapi/v1/position']
    out = []
    for path in paths:
        try:
            data = live.call('GET', path, symbol=sym)
            text = json.dumps(data, ensure_ascii=False, indent=1)[:3500]
            out.append(f'### {path}  -> OK\n{text}')
        except Exception as e:
            out.append(f'### {path}  -> {str(e)[:200]}')
    return Response('\n\n'.join(out), mimetype='text/plain; charset=utf-8')


@app.get('/health')
def health():
    return 'ok'


ensure_worker()  # start on boot, without waiting for a first visitor
