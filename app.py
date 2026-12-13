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
status = 'Starting…'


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
                status = 'Stopped (stop-loss is not checked)'
            with bot.lock:
                new = [t for t in bot.trades if t.get('id') not in seen]
                seen.update(t.get('id') for t in new)
            for t in new:
                telegram(f"Paper close {t['coin']} | net ${t.get('net_pnl') or 0:.2f}\n{t.get('reason')}")
        except Exception as e:
            status = f'Error: {e}'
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


PAGE = '''<!doctype html><html lang="{{lang}}" dir="{{'rtl' if lang=='fa' else 'ltr'}}" translate="no" class="notranslate">
<meta charset="utf-8"><meta name="google" content="notranslate">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>PaperTrader</title>
<style>body{font-family:Tahoma,sans-serif;background:#0d141d;color:#e4edf7;margin:12px}
header{display:flex;align-items:center;gap:12px}
table{width:100%;border-collapse:collapse;font-size:13px}td,th{padding:6px;border-bottom:1px solid #263445;text-align:center}
.w{overflow-x:auto}button,select,.b{padding:9px 14px;margin:3px;border-radius:8px;border:0;font:inherit;background:#e4edf7;color:#0d141d;text-decoration:none;display:inline-block}
.g{color:#4ade80}.r{color:#f87171}section{display:none}section.on{display:block}
nav{position:fixed;top:0;bottom:0;inset-inline-start:0;width:220px;background:#162231;padding:14px;visibility:hidden;z-index:2}
nav.on{visibility:visible;box-shadow:0 0 0 100vmax #0009}
nav a{display:block;padding:13px;color:#e4edf7;text-decoration:none;border-radius:8px}nav a.on{background:#2b4a6b}</style>
<header><button id="menu" aria-label="menu">☰</button><h3>PaperTrader</h3></header>
<nav id="nav">{% for k in ['home','positions','market','history','settings'] %}<a href="#{{k}}">{{t[k]}}</a>{% endfor %}</nav>
<p><small dir="auto">{{status}}</small></p>
<section id="home"><p>{{t.total}}: <b>${{'%.2f'|format(total)}}</b></p><p>{{t.cash}}: ${{'%.2f'|format(cash)}}</p>
<p>{{t.pnl}}: <b class="{{'g' if pnl>=0 else 'r'}}" dir="ltr">{{'%+.2f'|format(pnl)}}</b></p></section>
<section id="positions"><h3>{{t.positions}}</h3><div class="w"><table><tr>{% for h in t.pcols %}<th>{{h}}{% endfor %}</tr>
{% for p in opens %}<tr><td>{{p.coin}}<td>{{'%.4f'|format(p.entry)}}<td>{{'%.4f'|format(p.price)}}<td>{{'%.4f'|format(p.stop)}}<td>{{'%.4f'|format(p.tp or 0)}}<td dir="ltr" class="{{'g' if p.net>=0 else 'r'}}">{{'%+.2f'|format(p.net)}}</tr>{% endfor %}</table></div></section>
<section id="market"><h3>{{t.market}}</h3><div class="w"><table><tr>{% for h in t.mcols %}<th>{{h}}{% endfor %}</tr>
{% for m in market %}<tr><td>{{m[0]}}<td>{{m[1]}}<td>{{m[2]}}<td>{{m[3]}}</tr>{% endfor %}</table></div></section>
<section id="history"><h3>{{t.history}}</h3><div class="w"><table><tr>{% for h in t.hcols %}<th>{{h}}{% endfor %}</tr>
{% for x in trades %}<tr><td>{{x.coin}}<td dir="ltr">{{x.time}}<td dir="ltr">{{'%+.2f'|format(x.net_pnl or 0)}}<td dir="ltr">{{x.reason}}</tr>{% endfor %}</table></div></section>
<section id="settings"><h3>{{t.settings}}</h3>
<form method="post" action="/action"><input type="hidden" name="csrf" value="{{csrf}}">
<button name="do" value="start">{{t.start}}</button><button name="do" value="stop">{{t.stop}}</button>
<button name="do" value="close" onclick="return confirm({{t.confirm|tojson|forceescape}})">{{t.close}}</button>
<p>{{t.lev}} <select name="lev">{% for l in levs %}<option {{'selected' if l==lev}}>{{l}}</option>{% endfor %}</select>
<button name="do" value="lev">{{t.save}}</button></p></form>
<p>{{t.language}}: <a class="b" href="/lang/fa">فارسی</a><a class="b" href="/lang/en">English</a></p></section>
<script>const nav=document.getElementById('nav');
function show(){let k=location.hash.slice(1);if(!document.querySelector('section[id="'+k+'"]'))k='home';
document.querySelectorAll('section').forEach(e=>e.classList.toggle('on',e.id===k));
nav.querySelectorAll('a').forEach(a=>a.classList.toggle('on',a.hash==='#'+k));nav.classList.remove('on')}
document.getElementById('menu').onclick=e=>{e.stopPropagation();nav.classList.toggle('on')};
document.onclick=e=>{if(!nav.contains(e.target))nav.classList.remove('on')};
onhashchange=show;show();
setInterval(()=>{if(!nav.classList.contains('on')&&location.hash!=='#settings')location.reload()},10000)</script></html>'''


TEXT = {
    'fa': dict(home='داشبورد', positions='پوزیشن‌های باز', market='بازار', history='تاریخچه', settings='تنظیمات',
               total='کل دارایی', cash='نقد', pnl='سود/زیان', start='شروع', stop='توقف', close='بستن همه',
               confirm='همه پوزیشن‌ها بسته شوند؟', lev='اهرم', save='ثبت', language='زبان',
               pcols=['ارز', 'ورود', 'قیمت', 'حد ضرر', 'حد سود', 'خالص'],
               mcols=['ارز', 'قیمت $', 'RSI', 'MACD'], hcols=['ارز', 'زمان', 'خالص', 'دلیل']),
    'en': dict(home='Dashboard', positions='Open positions', market='Market', history='History', settings='Settings',
               total='Total', cash='Cash', pnl='P/L', start='Start', stop='Stop', close='Close all',
               confirm='Close all positions?', lev='Leverage', save='Save', language='Language',
               pcols=['Coin', 'Entry', 'Price', 'Stop', 'Target', 'Net'],
               mcols=['Coin', 'Price $', 'RSI', 'MACD'], hcols=['Coin', 'Time', 'Net', 'Reason']),
}


@app.get('/lang/<code>')
def set_lang(code):
    r = redirect('/#settings')
    if code in TEXT:
        r.set_cookie('lang', code, max_age=31536000, samesite='Lax')
    return r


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
        lang = request.cookies.get('lang')
        lang = lang if lang in TEXT else 'fa'
        return render_template_string(
            PAGE, lang=lang, t=TEXT[lang], status=status, cash=cash, total=total, pnl=total - bot.INITIAL_CAPITAL,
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
    return redirect('/#settings')


@app.get('/health')
def health():
    return 'ok'


threading.Thread(target=worker, daemon=True).start()
