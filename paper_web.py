"""PAPER runner: the app's paper-trading brain, running on the server 24/7 (no Kivy).
Methods _paper_tfs/_paper_next_scan/_paper_refresh_data/_paper_predict/_paper_scan are copied from the app."""
import time, threading, logging, collections
from concurrent.futures import ThreadPoolExecutor, as_completed
from paper_engine import *
from core import _klines, _to_rows
log = logging.getLogger("paper")
SCAN_DELAY_MS = 3000        # wait this long after a candle closes before analysing it (was 6 s)
WORKERS = 3                 # coins analysed in parallel
REUSE = {"1m": 15, "5m": 12, "15m": 8, "30m": 6, "1h": 4}     # bars a trained model may be re-used (others: 3)


class PaperRunner:
    def __init__(self, dget, dset, peers, fund, on_prediction, notify=None, user_busy=None, refresh=None):
        self.paper = PaperAccount()
        self._dget, self._dset, self._peers, self.fund = dget, dset, peers, fund
        self.on_prediction = on_prediction
        self.notify = notify or (lambda text: None)
        self._user_busy = user_busy or (lambda: False)      # True while the person runs PREDICT / BACKTEST: they go first
        self._refresh = refresh                              # (sym, tf) -> download / update that series (locked, shared with the app)
        self._paper_busy = False
        self.paper_state = "idle"
        self.last_msg = ""
        self._tf_block_logged = set()
        self._mcache = {}                       # trained models re-used for a few bars (big speed-up)
        self.cur = None                         # (tf, coin) being analysed right now
        self.started = time.time()
        self.events = collections.deque(maxlen=400)   # rich live feed shown in the LIVE tab (memory only)
        self._eid, self._elock, self._running = 0, threading.Lock(), set()
        self.cycle, self.last_cycle = None, None      # progress of the scan that runs right now / the last one
        self._due_seen, self._last_kick = set(), 0.0
        self.attach()

    # ---- live feed ----
    def attach(self):
        """Mirror the engine's OPEN / CLOSE / MANAGE thoughts into the live feed (call again if self.paper is replaced)."""
        self.paper.on_think = self._on_think

    def _on_think(self, kind, text):
        if kind in ("OPEN", "CLOSE", "MANAGE"):
            self._ev(kind, text)

    def _ev(self, kind, text, coin=None, tf=None, detail=None):
        now = int(time.time() * 1000)
        with self._elock:
            if self.events and self.events[-1]["k"] == kind and self.events[-1]["x"] == text and now - self.events[-1]["t"] < 60000:
                return
            self._eid += 1
            self.events.append({"id": self._eid, "t": now, "k": kind, "x": text, "coin": coin, "tf": tf, "d": detail})

    def _th(self, kind, text, coin=None, tf=None, detail=None):
        """One decision: goes to the BRAIN list and to the live feed."""
        self.paper.think(kind, text)
        self._ev(kind, text, coin, tf, detail)

    def _step(self, text):
        c = self.cycle
        if c is not None:
            c["steps"].append({"t": int(time.time() * 1000), "x": text})
            del c["steps"][:-10]

    def _timed_predict(self, s, tf, key):
        coin = s.split("/")[0]
        w0 = time.time()
        while self._user_busy() and time.time() - w0 < 90:        # the person pressed PREDICT / BACKTEST: wait a moment
            time.sleep(0.25)
        with self._elock:
            self._running.add(coin)
        t0 = time.time()
        try:
            r = self._paper_predict(s, tf, key)
        finally:
            with self._elock:
                self._running.discard(coin)
        return r, time.time() - t0

    def _paper_set_state(self, text):
        self.paper_state = text

    def _paper_tfs(self):
        cfg = self.paper.cfg
        if cfg["tf"] != "auto":
            return [cfg["tf"] if cfg["tf"] in MODES else "1h"]
        tfs = [t for t in (cfg.get("auto_tfs") or []) if t in MODES] or ["1h"]
        with self.paper.lock:
            closed = list(self.paper.closed)
        ok = [t for t in tfs if not paper_tf_blocked(closed, t)]
        logged = getattr(self, "_tf_block_logged", set())
        for t in tfs:
            if t not in ok and t not in logged:
                logged.add(t)
                self._th("SKIP", f"timeframe {t} paused: {TF_MIN_TRADES}+ closed trades and it is losing money")
            elif t in ok:
                logged.discard(t)
        self._tf_block_logged = logged
        return ok or tfs


    def _paper_next_scan(self):
        now = int(time.time() * 1000)
        best = None
        for tf in self._paper_tfs():
            tfm = TF_MS[tf]
            nxt = (now // tfm + 1) * tfm + SCAN_DELAY_MS
            if best is None or nxt < best[0]:
                best = (nxt, tf)
        if not best:
            return ""
        sec = max(0, (best[0] - now) // 1000)
        return f"{best[1]} in {sec // 3600:d}:{sec % 3600 // 60:02d}:{sec % 60:02d}" if sec >= 3600 else f"{best[1]} in {sec // 60:d}:{sec % 60:02d}"


    def _paper_refresh_data(self, tf):
        def one(t):
            try:
                if self._refresh:
                    self._refresh(t, tf)
                    return
                if self._dget((t, tf)) is None:
                    self._dset((t, tf), fetch_data(t, tf, TF_DAYS[tf]))
                self._dset((t, tf), update_data(t, tf, self._dget((t, tf))))
            except Exception:
                pass
        with ThreadPoolExecutor(max_workers=len(SYMBOLS)) as ex:      # all coins download at the same time
            list(ex.map(one, SYMBOLS))

    def _paper_predict(self, s, tf, key):
        try:
            raw = self._dget((s, tf))
            if raw is None:
                raise RuntimeError("no data")
            if s not in self.fund:
                try:
                    fd = fetch_funding(s)
                    if fd is not None:
                        self.fund[s] = fd
                except Exception:
                    pass
            return predict_now(raw, paper_profile(key, self.paper.cfg.get("sens", "normal")), MODES[tf], s,
                               self._peers(tf), dict(self.fund), cache=self._mcache, reuse=REUSE.get(tf, 3))
        except Exception as e:
            return {"err": f"{type(e).__name__}: {e}"}

    def _paper_scan(self, acc, force, events, errs):
        """Scan every coin on every allowed timeframe. Each timeframe is scanned and traded on its own, fastest first.
        The coins of one timeframe are downloaded and analysed in parallel, and every step is written to the live feed."""
        key = acc.cfg["risk"] if acc.cfg["risk"] in PROFILES else "mid"
        auto_tf = acc.cfg["tf"] == "auto"
        min_ev = float(acc.cfg.get("min_ev", 0.0))
        opened = skipped = 0
        for tf in sorted(self._paper_tfs(), key=lambda t: TF_MS[t]):
            mode, tfm = MODES[tf], TF_MS[tf]
            now = int(time.time() * 1000)
            last_open = (now // tfm) * tfm - tfm            # open time of the latest CLOSED candle
            if not force and now < last_open + tfm + SCAN_DELAY_MS:
                continue
            todo = []
            for s in SYMBOLS:
                k = f"{s}|{tf}"
                if not force and acc.scanned.get(k, 0) >= last_open:
                    continue
                ok, why = acc.can_open(s)
                if not ok:
                    if "already open" in why:
                        acc.scanned[k] = last_open
                        continue
                    self._th("SKIP", f"{tf} scan stopped: {why}", tf=tf)
                    break                                    # paused / max positions: nothing to scan for
                todo.append(s)
            if not todo:
                continue
            t0 = time.time()
            coins = [s.split("/")[0] for s in todo]
            self.cycle = {"tf": tf, "n": len(todo), "done": 0, "started": int(t0 * 1000),
                          "stage": "loading candles", "steps": []}
            self._ev("SCAN", f"{tf} candle closed - scanning {', '.join(coins)}", tf=tf)
            self.cur = (tf, "data")
            self._paper_set_state(f"loading {tf} candles")
            self._paper_refresh_data(tf)
            self._step(f"{tf} candles downloaded ({time.time() - t0:.1f}s)")
            self.cycle["stage"] = "analysing"
            self.cur = (tf, "")
            cands = []
            with ThreadPoolExecutor(max_workers=WORKERS) as ex:
                futs = {ex.submit(self._timed_predict, s, tf, key): s for s in todo}
                for fut in as_completed(futs):
                    s = futs[fut]
                    coin = s.split("/")[0]
                    try:
                        r, dt = fut.result()
                    except Exception as e:
                        r, dt = {"err": f"{type(e).__name__}: {e}"}, 0.0
                    acc.scanned[f"{s}|{tf}"] = last_open
                    self.cycle["done"] += 1
                    self._paper_set_state(f"analysing {tf} ({self.cycle['done']}/{len(todo)})")
                    self._step(f"{coin} analysed in {dt:.1f}s")
                    if "err" in r:
                        errs.append(f"{s}: {r['err']}")
                        self._th("ERROR", f"{coin} {tf}: {r['err']}", coin, tf)
                        continue
                    if (not auto_tf) or r["side"] != 0:
                        self.on_prediction(s, mode, key, r)
                    edge = paper_edge(r, PROFILES[key], mode, acc.cfg)
                    fl = r.get("filters") or {}
                    items = list(fl.get("items") or [])
                    if edge:
                        items.append({"k": "EV (paper)", "v": f"{edge['ev']:+.2f}%", "need": f">{min_ev:g}%",
                                      "st": "ok" if edge["ev"] > min_ev else ("near" if edge["ev"] > min_ev - 0.05 else "fail")})
                    acc.set_filters(s, tf, fl.get("side", r["side"]), items, fl.get("atr", 0.0), fl.get("cost_atr", 0.0))
                    det = {"p_up": r["p_up"], "p_dn": r["p_dn"], "price": r.get("price"), "secs": round(dt, 1),
                           "items": items, "reasons": list(r.get("reasons") or [])}
                    if r["side"] == 0:
                        pu, pd_ = r["p_up"] * 100, r["p_dn"] * 100
                        self._th("REJECT", f"{coin} {tf}: no trade (P up {pu:.0f}% / down {pd_:.0f}%) - "
                                           f"{(r.get('reasons') or ['no signal'])[0]}", coin, tf, det)
                        continue
                    if not edge:
                        continue
                    det["side"], det["edge"] = r["side"], {k: edge[k] for k in ("pw", "be_p", "tp", "sl", "cost", "ev", "hold_h", "score")}
                    cands.append({"sym": s, "tf": tf, "mode": mode, "r": r, "edge": edge})
                    self._th("CANDIDATE", f"{coin} {tf} {'LONG' if r['side'] == 1 else 'SHORT'}: P(win) {edge['pw'] * 100:.0f}% "
                                          f"vs break-even {edge['be_p'] * 100:.0f}% | TP {edge['tp']:.2f}% SL {edge['sl']:.2f}% "
                                          f"cost {edge['cost']:.2f}% | EV {edge['ev']:+.3f}% | hold {edge['hold_h']:.1f}h | "
                                          f"score {edge['score']:+.3f}", coin, tf, det)
            self.cycle["stage"] = "deciding"
            o, k2 = self._open_cands(acc, cands, key, force, events, min_ev)
            opened += o
            skipped += k2
            dt = time.time() - t0
            self._ev("SCAN", f"{tf} scan finished in {dt:.1f}s - {len(cands)} candidate(s), {o} opened", tf=tf)
            self.last_cycle = {"tf": tf, "secs": round(dt, 1), "cands": len(cands), "opened": o,
                               "t": int(time.time() * 1000)}
            self.cycle = None
        self.cur = None
        return opened, skipped

    def _open_cands(self, acc, cands, key, force, events, min_ev):
        opened = skipped = 0
        if not cands:
            return 0, 0
        now = int(time.time() * 1000)
        cands.sort(key=lambda c: c["edge"]["score"], reverse=True)
        acc.set_cands([{"sym": c["sym"], "tf": c["tf"], "side": c["r"]["side"], "pw": c["edge"]["pw"],
                        "be_p": c["edge"]["be_p"], "ev": c["edge"]["ev"], "ev_r": c["edge"]["ev_r"],
                        "score": c["edge"]["score"], "hold_h": c["edge"]["hold_h"], "price": c["r"]["price"],
                        "sl_px": c["r"]["sl"], "tp_px": c["r"]["tp"], "t": now} for c in cands])
        if len(cands) > 1:
            self._th("PICK", "ranking by score: " + " > ".join(
                f"{c['sym'].split('/')[0]} {c['tf']} ({c['edge']['score']:+.3f})" for c in cands), tf=cands[0]["tf"])
        for c in cands:
            coin, e = c["sym"].split("/")[0], c["edge"]
            if e["ev"] <= min_ev:
                self._th("REJECT", f"{coin} {c['tf']}: EV {e['ev']:+.3f}% is not above the minimum {min_ev:g}% after paper costs", coin, c["tf"])
                skipped += 1
                continue
            price = None
            try:
                price = paper_fetch_price(c["sym"])
            except Exception:
                pass
            pos, why = acc.open_from_signal(c["sym"], c["tf"], c["mode"], key, c["r"], price, late_ok=force)
            if pos:
                opened += 1
                events.append(paper_fmt_open(pos))
            else:
                skipped += 1
                self._th("SKIP", f"{coin} {c['tf']}: not opened - {why}", coin, c["tf"])
                acc.note(f"{coin} signal skipped: {why}")
        return opened, skipped


    # ---- server-side worker / actions (replace the Kivy Clock + button handlers) ----
    def _paper_worker(self, force):
        acc, events, errs = self.paper, [], []
        opened = skipped = 0
        try:
            self._paper_set_state("checking open positions")
            for rec in acc.update(paper_fetch_bars, paper_fetch_price, dict(self.fund)):
                events.append(paper_fmt_close(rec))
            if acc.auto or force:
                opened, skipped = self._paper_scan(acc, force, events, errs)
        except Exception as e:
            errs.append(f"{type(e).__name__}: {e}")
            log.exception("paper worker")
        finally:
            acc.save()
            if acc.cfg.get("notify"):
                for ev in events:                   # paper open/close -> Telegram (like the app's _paper_notify)
                    try:
                        self.notify(ev)
                    except Exception:
                        log.exception("paper notify")
            self._paper_busy = False
            self.paper_state = "idle"
            self.cycle, self.cur = None, None
            with self._elock:
                self._running.clear()
            self.last_msg = ("Paper error: " + errs[0]) if errs else (
                f"Paper: opened {opened}, skipped {skipped}" if opened or skipped else self.last_msg)

    def kick(self, force=False):
        acc = self.paper
        if self._paper_busy or (not force and not (acc.positions or acc.auto)):
            return False
        self._paper_busy = True
        threading.Thread(target=self._paper_worker, args=(force,), daemon=True).start()
        return True

    def live_marks(self):
        with self.paper.lock:
            syms = sorted({p["sym"] for p in self.paper.positions})
        if not syms:
            return
        try:
            px = paper_fetch_prices(syms)                  # one request for every open coin
        except Exception:
            return
        with self.paper.lock:
            for p in self.paper.positions:
                v = px.get(p["sym"])
                if v and v > 0:
                    p["mark"] = v

    def _due(self):
        """True once per (timeframe, candle): a candle has just closed and has not been scanned yet."""
        acc = self.paper
        if not acc.auto:
            return False
        now = int(time.time() * 1000)
        for tf in self._paper_tfs():
            tfm = TF_MS[tf]
            last_open = (now // tfm) * tfm - tfm
            if now < last_open + tfm + SCAN_DELAY_MS or (tf, last_open) in self._due_seen:
                continue
            self._due_seen.add((tf, last_open))
            if len(self._due_seen) > 50:
                self._due_seen = {x for x in self._due_seen if x[1] >= last_open - 7 * 86400000}
            if any(acc.scanned.get(f"{s}|{tf}", 0) < last_open for s in SYMBOLS):
                return True
        return False

    def loop(self):
        n = 0
        while True:
            try:
                self.live_marks()                   # prices every 2 s
                if self._due() or n % 3 == 0:       # new candle -> scan at once; otherwise manage positions every 6 s
                    self.kick()
            except Exception:
                log.exception("paper loop")
            n += 1
            time.sleep(2)

    def live_feed(self, since=0):
        """Light payload for the LIVE tab (polled every second): new feed events, scan progress, live positions."""
        acc = self.paper
        with self._elock:
            if since > self._eid:                   # server restarted: ids started again
                since = 0
            evs = [e for e in self.events if e["id"] > since]
            last, running = self._eid, sorted(self._running)
        cyc = None
        c = self.cycle
        if c is not None:
            cyc = dict(c, steps=list(c["steps"]))
        now = int(time.time() * 1000)
        try:
            tfs = self._paper_tfs()
        except Exception:
            tfs = []
        with acc.lock:
            acc._roll_day()
            day_start = float(acc.day.get("start_eq") or 0.0)
            sm = acc.summary()
            pos = [{"sym": p["sym"], "side": p["side"], "tf": p["tf"], "entry": p["entry"], "mark": p.get("mark") or p["entry"],
                    "sl": p["sl"], "tp": p["tp"], "liq": p["liq"], "margin": p["margin"], "notional": p["notional"],
                    "t_open": p["t_open"], "exit_ms": p["exit_ms"], "trail": bool(p.get("trail_on")),
                    "p_win": p.get("p_win"), "unreal": acc._unreal(p)} for p in acc.positions]
        return {"events": evs, "last": last, "state": self.paper_state, "cycle": cyc, "last_cycle": self.last_cycle,
                "running": running, "positions": pos, "equity": sm["equity"], "unreal": sm["unreal"], "day_start": day_start,
                "auto": acc.auto, "now": now, "busy": self._paper_busy,
                "next": {tf: ((now // TF_MS[tf]) + 1) * TF_MS[tf] + SCAN_DELAY_MS for tf in tfs if tf in TF_MS}}

    def act(self, name, body, last_pred=None):
        acc = self.paper
        if name == "auto":
            acc.auto = bool(body.get("on"))
            acc.save()
            self.last_msg = "Paper auto-trade " + ("ON" if acc.auto else "OFF (open positions are still managed)")
            if acc.auto:
                self.kick()
        elif name == "scan":
            self.last_msg = "Paper: scanning all coins now..." if self.kick(True) else "Paper: a scan is already running."
        elif name == "close_all":
            try:
                prices = paper_fetch_prices(sorted({p["sym"] for p in acc.positions})) if acc.positions else {}
            except Exception:
                prices = {}
            recs = acc.close_all(prices)
            acc.save()
            self.last_msg = f"Paper: closed {len(recs)} position(s) at market."
        elif name == "resume":
            acc.resume(); self.last_msg = "Paper: entries resumed."
        elif name == "reset":
            acc.reset(); self.last_msg = f"Paper account reset to {acc.start:,.0f} USDT."
        elif name == "cfg":
            new, bad = {}, []
            for k, v in (body.get("cfg") or {}).items():
                if k in PAPER_LIMITS:
                    lo, hi = PAPER_LIMITS[k]
                    new[k] = min(hi, max(lo, float(v)))
                elif k in ("tf", "risk", "sens", "size_mode") and isinstance(v, str):
                    ok = {"tf": ["auto"] + list(MODES), "risk": list(PROFILES), "sens": list(SENS_LEVELS),
                          "size_mode": ["risk", "margin"]}[k]
                    if v in ok:
                        new[k] = v
                    else:
                        bad.append(k)
                elif k == "notify":
                    new[k] = bool(v)
                elif k == "auto_tfs" and isinstance(v, list):
                    new[k] = [t for t in v if t in MODES]
            acc.set_cfg(new)
            self.last_msg = "Paper settings saved." + (f" (ignored invalid: {', '.join(bad)} - turn off browser translation)" if bad else "")
        elif name == "preset":
            pr = PAPER_PRESETS.get(str(body.get("name")))
            if not pr:
                raise ValueError("unknown preset")
            acc.set_cfg(dict(pr))
            self._tf_block_logged = set()
            self.last_msg = f"Trading style set to {str(body['name']).upper()}: {sens_text(pr['sens'])}"
        elif name == "trade_last":
            if not last_pred or not last_pred[3].get("side"):
                self.last_msg = "Run PREDICT first (it must be LONG or SHORT), then press TRADE LAST."
            else:
                s, mode, key, r = last_pred
                try:
                    price = paper_fetch_price(s)
                except Exception:
                    price = None
                pos, why = acc.open_from_signal(s, mode["tf"], mode, key, r, price, late_ok=True)
                acc.save()
                if pos and acc.cfg.get("notify"):
                    self.notify(paper_fmt_open(pos))
                self.last_msg = f"Paper position opened on {s.split('/')[0]}" if pos else f"Paper: not opened - {why}"
        else:
            raise ValueError("unknown action")
        return self.last_msg

    def snapshot(self):
        acc = self.paper
        with acc.lock:
            sm = acc.summary()
            pos = [dict(p, unreal=acc._unreal(p)) for p in acc.positions]
            out = dict(summary=sm, cfg=dict(acc.cfg), auto=acc.auto, halt=acc.halt, day=dict(acc.day),
                       positions=pos, closed=list(acc.closed[-30:])[::-1], log=list(acc.log[-15:])[::-1],
                       thoughts=list(acc.thoughts[-40:])[::-1], cands=list(acc.cands), eq=list(acc.eq_curve[-300:]),
                       start=acc.start)
        with acc.lock:
            fstate = {k: dict(v) for k, v in acc.fstate.items()}
            scanned = dict(acc.scanned)
        cells, blockers = {}, {}
        for k, v in fstate.items():
            its = v.get("items") or []
            cells[k] = {"t": v.get("t", 0), "side": v.get("side", 0), "items": its,
                        "ok": sum(1 for i in its if i.get("st") == "ok"), "n": len(its)}
            if not v.get("side"):
                for i in its:
                    if i.get("st") == "fail":
                        blockers[i["k"]] = blockers.get(i["k"], 0) + 1
        try:
            tfs_used = self._paper_tfs()
        except Exception:
            tfs_used = []
        now_ms = int(time.time() * 1000)
        nxt = {tf: ((now_ms // TF_MS[tf]) + 1) * TF_MS[tf] + SCAN_DELAY_MS for tf in tfs_used if tf in TF_MS}
        out["live"] = {"cells": cells, "blockers": sorted(blockers.items(), key=lambda x: -x[1]), "tfs": tfs_used,
                       "coins": [s.split("/")[0] for s in SYMBOLS], "syms": list(SYMBOLS),
                       "cur": list(self.cur) if self.cur else None, "running": sorted(self._running), "next": nxt, "now": now_ms,
                       "sens_text": sens_text(acc.cfg.get("sens", "normal")), "models_cached": len(self._mcache)}
        out["presets"] = {k: dict(v) for k, v in PAPER_PRESETS.items()}
        out.update(state=self.paper_state, msg=self.last_msg, uptime=int(time.time() - self.started),
                   next_scan=self._paper_next_scan() if acc.auto else "",
                   fields=[list(f) for f in PAPER_FIELDS], limits={k: list(v) for k, v in PAPER_LIMITS.items()},
                   sens=[[k, SENS_LEVELS[k]["label"]] for k in SENS_ORDER], tfs=list(MODES))
        return out
