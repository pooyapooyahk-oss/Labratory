import os, secrets, threading, time
import requests
from flask import Flask, Response, abort, redirect, render_template_string, request
from trader import PaperTrader

PASSWORD = os.environ.get('APP_PASSWORD', '')
BOT_TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN', '')
CHAT_ID = os.environ.get('TELEGRAM_CHAT_ID', '')
CSRF = secrets.token_hex(16)

app = Flask(__name__)
bot = PaperTrader()
running = threading.Event()
running.set()
status = 'در حال شروع…'


def telegram(text):
    if not (BOT_TOKEN and CHAT_ID):
        return
    try:
        requests.post(f'https://api.telegram.org/bot{BOT_TOKEN}/sendMessage',
                      json={'chat_id': CHAT_ID, 'text': text[:4000]}, timeout=10)
    except requests.RequestException:
        print('Telegram send failed')  # never log the URL: it contains the token


def worker():
    global status
    try:
        print(bot.seed_history_from_binance())
    except Exception as e:
        print('Seed skipped:', e)
    with bot.lock:
        seen = {t.get('id') for t in bot.trades}
    while True:
        try:
            if running.is_set():
                prices, source = bot.get_prices()
                if prices:
                    bot.update_market(prices)
                status = f'{source} | {time.strftime("%H:%M:%S")} UTC'
            else:
                status = 'متوقف (حد ضرر هم بررسی نمی‌شود)'
            with bot.lock:
                new = [t for t in bot.trades if t.get('id') not in seen]
                seen.update(t.get('id') for t in new)
            for t in new:
                telegram(f"Paper close {t['coin']} | net ${t.get('net_pnl') or 0:.2f}\n{t.get('reason')}")
        except Exception as e:
            status = f'خطا: {e}'
            print(status)
        time.sleep(5)


@app.before_request
def auth():
    if request.path == '/health':
        return
    if not PASSWORD:
        return Response('APP_PASSWORD is not set', 503)
    a = request.authorization
    if not a or not secrets.compare_digest((a.password or '').encode(), PASSWORD.encode()):
        return Response('Login required', 401, {'WWW-Authenticate': 'Basic realm="PaperTrader"'})
    if request.method == 'POST' and request.form.get('csrf') != CSRF:
        abort(403)


PAGE = '''<!doctype html><html lang="fa" dir="rtl"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>PaperTrader</title>
<style>body{font-family:Tahoma,sans-serif;background:#0d141d;color:#e4edf7;margin:12px}
table{width:100%;border-collapse:collapse;font-size:13px}td,th{padding:6px;border-bottom:1px solid #263445;text-align:center}
.w{overflow-x:auto}button,select{padding:9px 14px;margin:3px;border-radius:8px;border:0;font:inherit}
.g{color:#4ade80}.r{color:#f87171}</style>
<h2>PaperTrader (شبیه‌ساز)</h2><p>{{status}}</p>
<p>کل: <b>${{'%.2f'|format(total)}}</b> · نقد: ${{'%.2f'|format(cash)}} ·
سود/زیان: <b class="{{'g' if pnl>=0 else 'r'}}" dir="ltr">{{'%+.2f'|format(pnl)}}</b></p>
<form method="post" action="/action"><input type="hidden" name="csrf" value="{{csrf}}">
<button name="do" value="start">شروع</button><button name="do" value="stop">توقف</button>
<button name="do" value="close" onclick="return confirm('همه پوزیشن‌ها بسته شوند؟')">بستن همه</button><br>
اهرم <select name="lev">{% for l in levs %}<option {{'selected' if l==lev}}>{{l}}</option>{% endfor %}</select>
<button name="do" value="lev">ثبت</button></form>
<h3>پوزیشن‌های باز</h3><div class="w"><table><tr><th>ارز<th>ورود<th>قیمت<th>حد ضرر<th>حد سود<th>خالص</tr>
{% for p in opens %}<tr><td>{{p.coin}}<td>{{'%.4f'|format(p.entry)}}<td>{{'%.4f'|format(p.price)}}<td>{{'%.4f'|format(p.stop)}}<td>{{'%.4f'|format(p.tp or 0)}}<td dir="ltr" class="{{'g' if p.net>=0 else 'r'}}">{{'%+.2f'|format(p.net)}}</tr>{% endfor %}</table></div>
<h3>بازار</h3><div class="w"><table><tr><th>ارز<th>قیمت $<th>RSI<th>MACD</tr>
{% for m in market %}<tr><td>{{m[0]}}<td>{{m[1]}}<td>{{m[2]}}<td>{{m[3]}}</tr>{% endfor %}</table></div>
<h3>تاریخچه</h3><div class="w"><table><tr><th>ارز<th>زمان<th>خالص<th>دلیل</tr>
{% for t in trades %}<tr><td>{{t.coin}}<td>{{t.time}}<td dir="ltr">{{'%+.2f'|format(t.net_pnl or 0)}}<td>{{t.reason}}</tr>{% endfor %}</table></div>
<script>setInterval(()=>{if(document.activeElement.tagName!=='SELECT')location.reload()},10000)</script></html>'''


@app.get('/')
def home():
    with bot.lock:
        opens = [p for p in (bot.position_snapshot(c) for c in bot.COINS) if p]
        cash = sum(bot.cash.values())
        total = cash + sum(p['margin'] + (p['price'] - p['entry']) * p['qty'] for p in opens)
        market = []
        for c, info in bot.COINS.items():
            price, h = bot.last_prices.get(c), bot.history[c]
            rsi = bot.calculate_rsi(h)
            macd, sig = bot.calculate_macd(h)
            market.append((info['symbol'], f'{price:,.4f}' if price else '--',
                           f'{rsi:.1f}' if rsi is not None else '…',
                           '…' if macd is None else ('▲' if macd > sig else '▼')))
        return render_template_string(
            PAGE, status=status, cash=cash, total=total, pnl=total - bot.INITIAL_CAPITAL,
            opens=opens, market=market, trades=bot.trades[::-1], csrf=CSRF,
            levs=bot.ALLOWED_LEVERAGES, lev=int(bot.LEVERAGE))


@app.post('/action')
def action():
    do = request.form.get('do')
    if do == 'start':
        running.set()
    elif do == 'stop':
        running.clear()
    elif do == 'close':
        bot.close_all_positions()
    elif do == 'lev':
        try:
            bot.set_leverage(request.form['lev'])
        except (KeyError, ValueError):
            abort(400)
    return redirect('/')


@app.get('/health')
def health():
    return 'ok'


threading.Thread(target=worker, daemon=True).start()
