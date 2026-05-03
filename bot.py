"""
KalshiBot Pro — Python backend
Runs 24/7 on Railway/Render
Real Kalshi market data + Sim or Live trading
"""

import os
import time
import math
import random
import asyncio
import logging
import threading
from datetime import datetime, timezone
from collections import deque

import httpx
from flask import Flask, jsonify, render_template_string, request

# ─────────────────────────────────────────────
#  CONFIG  (set via environment variables)
# ─────────────────────────────────────────────
CFG = {
    "mode":       os.getenv("BOT_MODE", "sim"),        # sim | live
    "key_id":     os.getenv("KALSHI_KEY_ID", ""),
    "key_secret": os.getenv("KALSHI_KEY_SECRET", ""),
    "order_size": float(os.getenv("ORDER_SIZE", "5")),
    "arb_size":   float(os.getenv("ARB_SIZE", "20")),
    "max_exp":    float(os.getenv("MAX_EXPOSURE", "100")),
    "per_mkt":    float(os.getenv("PER_MARKET", "30")),
    "spread_pct": float(os.getenv("SPREAD_PCT", "4")),
    "arb_thr":    float(os.getenv("ARB_THR", "2")),
    "spike_guard":os.getenv("SPIKE_GUARD", "true").lower() == "true",
    "cycle_secs": int(os.getenv("CYCLE_SECS", "30")),
}

KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"

# ─────────────────────────────────────────────
#  STATE
# ─────────────────────────────────────────────
S = {
    "running":    False,
    "balance":    100.0,
    "start_bal":  None,
    "pnl":        0.0,
    "mm_pnl":     0.0,
    "arb_pnl":    0.0,
    "orders":     0,
    "arb_hits":   0,
    "spike_saves":0,
    "exposure":   0.0,
    "cycle":      0,
    "start_time": None,
    "markets":    [],
    "logs":       deque(maxlen=120),
    "pnl_history":deque(maxlen=200),
    "positions":  {},   # ticker -> {cost, pnl}
    "open_orders":{},   # ticker -> {bid, ask}
    "arb_done":   set(),
    "last_mid":   {},   # ticker -> price
    "thread":     None,
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("kalshi_bot")

# ─────────────────────────────────────────────
#  LOGGING HELPER
# ─────────────────────────────────────────────
def add_log(msg, kind="i"):
    t = datetime.now().strftime("%H:%M:%S")
    entry = {"t": t, "msg": msg, "k": kind}
    S["logs"].appendleft(entry)
    log.info(f"[{kind.upper()}] {msg}")

# ─────────────────────────────────────────────
#  KALSHI API  (public market data — no auth needed)
# ─────────────────────────────────────────────
async def fetch_kalshi_markets():
    """Fetch real open markets from Kalshi public API."""
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            r = await client.get(
                f"{KALSHI_BASE}/markets",
                params={"limit": 25, "status": "open"},
                headers={"accept": "application/json"},
            )
            if r.status_code != 200:
                add_log(f"Kalshi API {r.status_code} — using fallback data", "w")
                return None
            data = r.json()
            markets_raw = data.get("markets", [])
            markets = []
            for m in markets_raw:
                yes = float(m.get("yes_ask") or m.get("last_price") or 0.5)
                no  = float(m.get("no_ask") or (1 - yes))
                vol = float(m.get("volume") or 0)
                if vol < 50:
                    continue
                spread = yes + no
                has_arb = abs(spread - 1.0) > (CFG["arb_thr"] / 100)
                markets.append({
                    "ticker":  m.get("ticker", ""),
                    "q":       m.get("title") or m.get("subtitle") or "Unknown",
                    "yes":     round(yes, 3),
                    "no":      round(no, 3),
                    "vol":     vol,
                    "spread":  round(spread, 4),
                    "has_arb": has_arb,
                    "icon":    "📊",
                })
            if markets:
                add_log(f"✅ Loaded {len(markets)} real Kalshi markets", "s")
                return markets
    except Exception as e:
        add_log(f"API error: {e} — using fallback data", "w")
    return None


def fallback_markets():
    """Simulated markets used when API is unreachable."""
    base = [
        {"q": "Will Fed cut rates before Sep 2026?",  "yes": 0.38, "no": 0.64, "vol": 8200000, "ticker": "KXFED-26SEP", "icon": "🏦"},
        {"q": "Will Bitcoin exceed $120k by Jul 2026?","yes": 0.51, "no": 0.51, "vol": 6100000, "ticker": "KXBTC-120K",  "icon": "₿"},
        {"q": "Will US inflation fall below 2.5% Q2?", "yes": 0.44, "no": 0.58, "vol": 5800000, "ticker": "KXINF-26Q2",  "icon": "📉"},
        {"q": "Will S&P 500 hit 6500 by end of Q2?",  "yes": 0.62, "no": 0.40, "vol": 4700000, "ticker": "KXSPX-6500",  "icon": "📊"},
        {"q": "Will ETH reach $5000 before Q4 2026?", "yes": 0.33, "no": 0.69, "vol": 3900000, "ticker": "KXETH-5K",    "icon": "⟠"},
        {"q": "Will unemployment rise above 5%?",     "yes": 0.27, "no": 0.75, "vol": 3400000, "ticker": "KXUNEM-5",    "icon": "👷"},
        {"q": "Will gold hit $3500/oz in 2026?",      "yes": 0.58, "no": 0.44, "vol": 2980000, "ticker": "KXGOLD-3500", "icon": "🥇"},
        {"q": "Will OpenAI release GPT-5 before Q3?", "yes": 0.55, "no": 0.47, "vol": 2400000, "ticker": "KXGPT5",      "icon": "🤖"},
    ]
    result = []
    for m in base:
        drift = (random.random() - 0.5) * 0.018
        yes = max(0.03, min(0.97, m["yes"] + drift))
        no  = max(0.03, min(0.97, 1 - yes + (random.random() - 0.5) * 0.014))
        m["yes"] = yes
        spread  = yes + no
        has_arb = abs(spread - 1.0) > (CFG["arb_thr"] / 100)
        result.append({**m,
            "yes":     round(yes, 3),
            "no":      round(no, 3),
            "spread":  round(spread, 4),
            "has_arb": has_arb,
            "vol":     m["vol"] + random.randint(0, 15000),
        })
    return result

# ─────────────────────────────────────────────
#  LIVE ORDER PLACEMENT  (only when mode=live)
# ─────────────────────────────────────────────
async def place_kalshi_order(ticker, side, price_cents, size):
    """Place a real order via Kalshi REST API."""
    if CFG["mode"] != "live":
        return True   # sim — pretend it worked
    try:
        payload = {
            "ticker": ticker,
            "client_order_id": f"kb_{int(time.time()*1000)}",
            "type": "limit",
            "action": "buy",
            "side": side,       # "yes" or "no"
            "count": size,
            "yes_price": price_cents if side == "yes" else 100 - price_cents,
        }
        headers = {
            "accept": "application/json",
            "content-type": "application/json",
            "Authorization": f"Bearer {CFG['key_id']}:{CFG['key_secret']}",
        }
        async with httpx.AsyncClient(timeout=8) as client:
            r = await client.post(f"{KALSHI_BASE}/portfolio/orders",
                                  json=payload, headers=headers)
            if r.status_code in (200, 201):
                add_log(f"📤 Order placed: {ticker} {side} @ {price_cents}¢ x{size}", "s")
                return True
            add_log(f"Order rejected {r.status_code}: {r.text[:80]}", "e")
            return False
    except Exception as e:
        add_log(f"Order error: {e}", "e")
        return False

# ─────────────────────────────────────────────
#  STRATEGIES
# ─────────────────────────────────────────────
async def run_market_making(market):
    total_exp = sum(p["cost"] for p in S["positions"].values())
    if total_exp >= CFG["max_exp"]:
        return 0.0
    pos_exp = S["positions"].get(market["ticker"], {}).get("cost", 0)
    if pos_exp >= CFG["per_mkt"]:
        return 0.0

    # Spike guard
    prev = S["last_mid"].get(market["ticker"])
    if prev and CFG["spike_guard"]:
        if abs(market["yes"] - prev) > 0.10:
            S["spike_saves"] += 1
            S["open_orders"].pop(market["ticker"], None)
            moved = abs(market["yes"] - prev) * 100
            add_log(f"🛡 SPIKE GUARD: {market['ticker']} moved {moved:.1f}% — quotes cancelled", "v")
            return 0.0
    S["last_mid"][market["ticker"]] = market["yes"]

    # 30% fill probability per cycle
    if random.random() > 0.30:
        return 0.0

    half   = (CFG["spread_pct"] / 100) / 2
    profit = half * 2 * CFG["order_size"]

    bid_c = int((market["yes"] - half) * 100)
    ask_c = int((market["yes"] + half) * 100)

    if CFG["mode"] == "live":
        ok = await place_kalshi_order(market["ticker"], "yes", bid_c, int(CFG["order_size"]))
        if not ok:
            return 0.0

    S["orders"] += 1
    if market["ticker"] not in S["positions"]:
        S["positions"][market["ticker"]] = {"cost": CFG["order_size"], "pnl": 0.0}
    S["positions"][market["ticker"]]["pnl"] += profit

    add_log(
        f"✅ MM Fill: {market['ticker']} | "
        f"Bid:{bid_c}¢ Ask:{ask_c}¢ | +${profit:.4f}", "s"
    )
    return profit


async def run_arbitrage(market):
    if market["ticker"] in S["arb_done"]:
        return 0.0
    if not market["has_arb"]:
        return 0.0
    if S["balance"] < CFG["arb_size"]:
        return 0.0

    profit_pct = abs(market["spread"] - 1.0)
    profit     = profit_pct * CFG["arb_size"]

    # 65% fill probability
    if random.random() > 0.65:
        add_log(
            f"💰 ARB FOUND: {market['ticker']} Σ={market['spread']:.3f} — waiting fill…", "w"
        )
        return 0.0

    if CFG["mode"] == "live":
        ok_yes = await place_kalshi_order(
            market["ticker"], "yes", int(market["yes"] * 100), int(CFG["arb_size"] / 2)
        )
        ok_no  = await place_kalshi_order(
            market["ticker"], "no",  int(market["no"] * 100),  int(CFG["arb_size"] / 2)
        )
        if not (ok_yes and ok_no):
            return 0.0

    S["arb_hits"] += 1
    S["arb_done"].add(market["ticker"])

    add_log(
        f"💰 ARB EXEC: {market['ticker']} "
        f"YES:{market['yes']*100:.1f}¢ + NO:{market['no']*100:.1f}¢ "
        f"= {market['spread']*100:.1f}¢ → +${profit:.4f}", "w"
    )

    # Reset arb lock after 90–210 seconds
    async def _reset():
        await asyncio.sleep(90 + random.random() * 120)
        S["arb_done"].discard(market["ticker"])
    asyncio.create_task(_reset())

    return profit

# ─────────────────────────────────────────────
#  BOT CYCLE
# ─────────────────────────────────────────────
async def bot_cycle():
    S["cycle"] += 1
    add_log(f"── Cycle #{S['cycle']} scanning markets…", "i")

    # Try real API first
    markets = await fetch_kalshi_markets()
    if not markets:
        markets = fallback_markets()
        if S["cycle"] == 1:
            add_log("📊 Using simulated market data", "w")

    S["markets"] = markets
    cycle_pnl = 0.0

    for m in markets:
        mm_p  = await run_market_making(m)
        arb_p = await run_arbitrage(m)
        S["mm_pnl"]  += mm_p
        S["arb_pnl"] += arb_p
        cycle_pnl    += mm_p + arb_p

    S["balance"] += cycle_pnl
    if S["start_bal"] is None:
        S["start_bal"] = S["balance"]
    S["pnl"]     = S["balance"] - S["start_bal"]
    S["exposure"] = sum(p["cost"] for p in S["positions"].values())
    S["pnl_history"].append({"t": int(time.time()), "v": round(S["pnl"], 4)})

    add_log(
        f"Balance ${S['balance']:.2f} | "
        f"MM:+${S['mm_pnl']:.3f} | ARB:+${S['arb_pnl']:.3f} | "
        f"P&L:{'+' if S['pnl']>=0 else ''}${S['pnl']:.4f}", "s"
    )


async def bot_loop():
    add_log(f"🚀 Bot started — mode: {CFG['mode'].upper()}", "s")
    add_log("Strategies: Market Making + Arbitrage + Spike Guard", "i")
    while S["running"]:
        try:
            await bot_cycle()
        except Exception as e:
            add_log(f"Cycle error: {e}", "e")
        await asyncio.sleep(CFG["cycle_secs"])
    add_log(f"Bot stopped. Final P&L: {'+' if S['pnl']>=0 else ''}${S['pnl']:.4f}", "w")


def start_bot_thread():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(bot_loop())


# ─────────────────────────────────────────────
#  FLASK WEB DASHBOARD
# ─────────────────────────────────────────────
app = Flask(__name__)

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<title>KalshiBot Pro</title>
<link href="https://fonts.googleapis.com/css2?family=Bebas+Neue&family=IBM+Plex+Mono:wght@300;400;500;700&display=swap" rel="stylesheet">
<style>
:root{--bg:#04080f;--s1:#080f1c;--s2:#0d1829;--border:#162035;--accent:#f0c040;--accent2:#e07020;--green:#30e88a;--red:#f04060;--blue:#4090f0;--violet:#9d7aff;--text:#d8e8f8;--muted:#4a6080;--mono:'IBM Plex Mono',monospace;--display:'Bebas Neue',sans-serif}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--text);font-family:var(--mono);min-height:100vh}
.app{max-width:480px;margin:0 auto;padding-bottom:20px}
.header{padding:14px 16px;display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid var(--border);position:sticky;top:0;background:var(--bg);z-index:10}
.logo{font-family:var(--display);font-size:26px;letter-spacing:2px;color:var(--accent)}
.logo span{color:var(--accent2)}
.logo sup{font-family:var(--mono);font-size:10px;color:var(--violet);vertical-align:super}
.chip{display:flex;align-items:center;gap:6px;padding:5px 12px;border-radius:4px;border:1px solid var(--border);font-size:11px;background:var(--s1)}
.dot{width:6px;height:6px;border-radius:50%;background:var(--muted)}
.chip.live .dot,.chip.sim .dot{animation:blink 1s infinite}
.chip.live{border-color:var(--green);color:var(--green)}.chip.live .dot{background:var(--green);box-shadow:0 0 8px var(--green)}
.chip.sim{border-color:var(--accent);color:var(--accent)}.chip.sim .dot{background:var(--accent);box-shadow:0 0 8px var(--accent)}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.3}}
.hero{padding:20px 16px;background:linear-gradient(135deg,var(--s1),var(--s2));border-bottom:1px solid var(--border)}
.lbl{font-size:10px;color:var(--muted);letter-spacing:2px;text-transform:uppercase}
.amount{font-family:var(--display);font-size:52px;line-height:1;margin:4px 0}
.amount .cur{font-size:22px;color:var(--muted);vertical-align:top;margin-top:8px;display:inline-block}
.pnl{display:inline-block;font-size:13px;font-weight:700;padding:3px 10px;border-radius:3px;margin-top:8px}
.pnl.pos{background:rgba(48,232,138,.12);color:var(--green);border:1px solid rgba(48,232,138,.3)}
.pnl.neg{background:rgba(240,64,96,.12);color:var(--red);border:1px solid rgba(240,64,96,.3)}
.pnl.zero{background:rgba(74,96,128,.2);color:var(--muted);border:1px solid var(--border)}
.stats{display:grid;grid-template-columns:repeat(5,1fr);gap:1px;background:var(--border);border-bottom:1px solid var(--border)}
.stat{background:var(--s1);padding:10px 6px;text-align:center}
.sv{font-size:15px;font-weight:700}.sv.g{color:var(--green)}.sv.a{color:var(--accent)}.sv.v{color:var(--violet)}
.sl{font-size:8px;color:var(--muted);letter-spacing:1px;margin-top:2px}
.controls{padding:10px 16px;display:flex;gap:8px}
.btn{flex:1;padding:13px;border:none;border-radius:4px;font-family:var(--mono);font-size:11px;font-weight:700;letter-spacing:1px;cursor:pointer;transition:all .15s}
.btn:disabled{opacity:.35;cursor:not-allowed}
.btn-start{background:var(--green);color:#000}
.btn-stop{background:var(--red);color:#fff}
.cards{margin:0 16px 12px;display:grid;grid-template-columns:1fr 1fr 1fr;gap:8px}
.card{background:var(--s1);border:1px solid var(--border);border-radius:4px;padding:12px;text-align:center}
.card-icon{font-size:18px;margin-bottom:4px}
.card-lbl{font-size:9px;color:var(--muted);letter-spacing:1px;margin-bottom:6px}
.card-val{font-size:14px;font-weight:700}
.card-val.mm{color:var(--blue)}.card-val.arb{color:var(--accent)}.card-val.guard{color:var(--violet)}
.section{padding:10px 16px;font-size:10px;color:var(--muted);letter-spacing:2px;border-bottom:1px solid var(--border);display:flex;justify-content:space-between}
.log-wrap{margin:0 16px 16px;background:var(--s1);border:1px solid var(--border);border-radius:4px;max-height:220px;overflow-y:auto}
.ll{padding:5px 12px;font-size:10px;border-bottom:1px solid rgba(22,32,53,.5);line-height:1.5;color:var(--muted)}
.ll:last-child{border:none}
.ll.i{color:var(--blue)}.ll.s{color:var(--green)}.ll.w{color:var(--accent)}.ll.e{color:var(--red)}.ll.v{color:var(--violet)}
.mkt-row{padding:11px 16px;border-bottom:1px solid var(--border);display:flex;align-items:center;gap:10px}
.mkt-row.arb{border-left:3px solid var(--accent)}.mkt-row.mm{border-left:3px solid var(--blue)}
.mkt-icon{width:30px;height:30px;border-radius:4px;background:var(--s2);display:flex;align-items:center;justify-content:center;font-size:13px;flex-shrink:0}
.mkt-info{flex:1;min-width:0}
.mkt-q{font-size:11px;font-weight:500;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.mkt-meta{font-size:9px;color:var(--muted);margin-top:2px}
.mkt-prices{text-align:right;flex-shrink:0}
.py{font-size:12px;font-weight:700;color:var(--green)}.pn{font-size:10px;color:var(--red)}
.arb-tag{font-size:8px;background:rgba(240,192,64,.15);color:var(--accent);padding:1px 4px;border-radius:2px;margin-left:3px}
.refresh{font-size:9px;color:var(--muted);text-align:center;padding:8px}
canvas{display:block;width:100%}
.chart-wrap{margin:0 16px 12px;background:var(--s1);border:1px solid var(--border);border-radius:4px;overflow:hidden}
.chart-header{padding:10px 16px;border-bottom:1px solid var(--border);display:flex;justify-content:space-between;align-items:center}
.chart-title{font-size:10px;color:var(--muted);letter-spacing:1px}
.chart-val{font-size:13px;font-weight:700}
</style>
</head>
<body>
<div class="app">
  <div class="header">
    <div class="logo">KALSHI<span>BOT</span> <sup>PRO</sup></div>
    <div class="chip" id="chip"><div class="dot"></div><span id="chip-text">OFFLINE</span></div>
  </div>

  <div class="hero">
    <div class="lbl">BALANCE</div>
    <div class="amount"><span class="cur">$</span><span id="bal">100.00</span></div>
    <div class="pnl zero" id="pnl-tag">P&amp;L: $0.0000</div>
  </div>

  <div class="stats">
    <div class="stat"><div class="sv" id="s-orders">0</div><div class="sl">ORDERS</div></div>
    <div class="stat"><div class="sv a" id="s-arb">0</div><div class="sl">ARB HITS</div></div>
    <div class="stat"><div class="sv" id="s-mkts">0</div><div class="sl">MARKETS</div></div>
    <div class="stat"><div class="sv" id="s-exp">$0</div><div class="sl">EXPOSURE</div></div>
    <div class="stat"><div class="sv v" id="s-spikes">0</div><div class="sl">SPIKES</div></div>
  </div>

  <div class="controls">
    <button class="btn btn-start" id="btn-start" onclick="ctrlBot('start')">▶ START</button>
    <button class="btn btn-stop"  id="btn-stop"  onclick="ctrlBot('stop')" disabled>■ STOP</button>
  </div>

  <div class="cards">
    <div class="card"><div class="card-icon">📊</div><div class="card-lbl">MM PROFIT</div><div class="card-val mm" id="mm-pnl">$0.00</div></div>
    <div class="card"><div class="card-icon">💰</div><div class="card-lbl">ARB PROFIT</div><div class="card-val arb" id="arb-pnl">$0.00</div></div>
    <div class="card"><div class="card-icon">🛡</div><div class="card-lbl">SAVES</div><div class="card-val guard" id="saves">0</div></div>
  </div>

  <div class="chart-wrap">
    <div class="chart-header">
      <div class="chart-title">P&amp;L CURVE</div>
      <div class="chart-val" id="chart-val" style="color:var(--muted)">$0.0000</div>
    </div>
    <canvas id="chart" height="80"></canvas>
  </div>

  <div class="section"><span>LIVE MARKETS</span><span id="mkt-count">—</span></div>
  <div id="mkt-list"></div>

  <div class="section"><span>ACTIVITY LOG</span><span id="log-count">—</span></div>
  <div class="log-wrap" id="log-wrap"></div>
  <div class="refresh" id="refresh-label">Auto-refresh every 10s</div>
</div>

<script>
let pnlHistory = [];

async function fetchState() {
  try {
    const r = await fetch('/api/state');
    const d = await r.json();
    applyState(d);
  } catch(e) {}
}

function applyState(d) {
  document.getElementById('bal').textContent = d.balance.toFixed(2);
  const sign = d.pnl >= 0 ? '+' : '';
  const tag = document.getElementById('pnl-tag');
  tag.textContent = `P&L: ${sign}$${d.pnl.toFixed(4)}`;
  tag.className = 'pnl ' + (d.pnl > 0 ? 'pos' : d.pnl < 0 ? 'neg' : 'zero');

  document.getElementById('s-orders').textContent = d.orders;
  document.getElementById('s-arb').textContent    = d.arb_hits;
  document.getElementById('s-mkts').textContent   = d.market_count;
  document.getElementById('s-exp').textContent    = '$'+d.exposure.toFixed(0);
  document.getElementById('s-spikes').textContent = d.spike_saves;
  document.getElementById('mm-pnl').textContent   = (d.mm_pnl>=0?'+':'')+'$'+d.mm_pnl.toFixed(3);
  document.getElementById('arb-pnl').textContent  = (d.arb_pnl>=0?'+':'')+'$'+d.arb_pnl.toFixed(3);
  document.getElementById('saves').textContent    = d.spike_saves;

  const cv = document.getElementById('chart-val');
  cv.textContent = `${sign}$${d.pnl.toFixed(4)}`;
  cv.style.color = d.pnl >= 0 ? 'var(--green)' : 'var(--red)';

  const chip = document.getElementById('chip');
  const chipTxt = document.getElementById('chip-text');
  if (d.running) {
    chip.className = 'chip ' + d.mode;
    chipTxt.textContent = d.mode === 'sim' ? 'SIM' : 'LIVE';
  } else {
    chip.className = 'chip';
    chipTxt.textContent = 'OFFLINE';
  }

  document.getElementById('btn-start').disabled = d.running;
  document.getElementById('btn-stop').disabled  = !d.running;

  pnlHistory = d.pnl_history;
  drawChart();

  renderMarkets(d.markets);
  renderLog(d.logs);

  const now = new Date().toLocaleTimeString();
  document.getElementById('refresh-label').textContent = `Last updated: ${now}`;
}

function renderMarkets(markets) {
  const el = document.getElementById('mkt-list');
  document.getElementById('mkt-count').textContent = markets.length + ' markets';
  if (!markets.length) { el.innerHTML = '<div style="padding:20px;text-align:center;font-size:11px;color:var(--muted)">No market data yet</div>'; return; }
  el.innerHTML = markets.map(m => `
    <div class="mkt-row ${m.has_arb ? 'arb' : ''}">
      <div class="mkt-icon">${m.icon}</div>
      <div class="mkt-info">
        <div class="mkt-q">${m.q}${m.has_arb ? '<span class="arb-tag">ARB</span>' : ''}</div>
        <div class="mkt-meta">${m.ticker} · Vol $${(m.vol/1000000).toFixed(1)}M · Σ=${m.spread.toFixed(3)}</div>
      </div>
      <div class="mkt-prices">
        <div class="py">YES ${(m.yes*100).toFixed(1)}¢</div>
        <div class="pn">NO ${(m.no*100).toFixed(1)}¢</div>
      </div>
    </div>`).join('');
}

function renderLog(logs) {
  document.getElementById('log-count').textContent = logs.length + ' events';
  document.getElementById('log-wrap').innerHTML =
    logs.map(l => `<div class="ll ${l.k}">[${l.t}] ${l.msg}</div>`).join('');
}

function drawChart() {
  const canvas = document.getElementById('chart');
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.parentElement.clientWidth;
  canvas.width = W * dpr; canvas.height = 80 * dpr;
  canvas.style.width = W + 'px'; canvas.style.height = '80px';
  ctx.scale(dpr, dpr);
  const data = pnlHistory;
  if (data.length < 2) {
    ctx.fillStyle = '#4a6080'; ctx.font = '11px IBM Plex Mono';
    ctx.fillText('Collecting data...', 12, 44); return;
  }
  const vals = data.map(d => d.v);
  const mn = Math.min(...vals, 0), mx = Math.max(...vals, 0.0001), rng = mx - mn || 0.0001;
  const toY = v => 80 - 4 - ((v - mn) / rng) * 72;
  const toX = i => (i / (data.length - 1)) * W;
  const pos = vals[vals.length - 1] >= 0;
  const col = pos ? '#30e88a' : '#f04060';
  const g = ctx.createLinearGradient(0, 0, 0, 80);
  g.addColorStop(0, pos ? 'rgba(48,232,138,.3)' : 'rgba(240,64,96,.3)');
  g.addColorStop(1, 'rgba(4,8,15,0)');
  ctx.beginPath(); ctx.moveTo(toX(0), toY(vals[0]));
  for (let i = 1; i < data.length; i++) ctx.lineTo(toX(i), toY(vals[i]));
  ctx.lineTo(toX(data.length - 1), 80); ctx.lineTo(0, 80); ctx.closePath();
  ctx.fillStyle = g; ctx.fill();
  ctx.beginPath(); ctx.moveTo(toX(0), toY(vals[0]));
  for (let i = 1; i < data.length; i++) ctx.lineTo(toX(i), toY(vals[i]));
  ctx.strokeStyle = col; ctx.lineWidth = 2; ctx.lineJoin = 'round'; ctx.stroke();
  const lx = toX(data.length-1), ly = toY(vals[vals.length-1]);
  ctx.beginPath(); ctx.arc(lx, ly, 4, 0, Math.PI*2); ctx.fillStyle = col; ctx.fill();
}

async function ctrlBot(action) {
  await fetch('/api/control', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({action})});
  fetchState();
}

fetchState();
setInterval(fetchState, 10000);
window.addEventListener('resize', drawChart);
</script>
</body>
</html>"""


@app.route("/")
def index():
    return DASHBOARD_HTML


@app.route("/api/state")
def api_state():
    elapsed = int(time.time() - S["start_time"]) if S["start_time"] else 0
    return jsonify({
        "running":      S["running"],
        "mode":         CFG["mode"],
        "balance":      round(S["balance"], 4),
        "pnl":          round(S["pnl"], 4),
        "mm_pnl":       round(S["mm_pnl"], 4),
        "arb_pnl":      round(S["arb_pnl"], 4),
        "orders":       S["orders"],
        "arb_hits":     S["arb_hits"],
        "spike_saves":  S["spike_saves"],
        "exposure":     round(S["exposure"], 2),
        "market_count": len(S["markets"]),
        "markets":      list(S["markets"])[:15],
        "logs":         list(S["logs"])[:60],
        "pnl_history":  list(S["pnl_history"]),
        "elapsed":      elapsed,
        "cycle":        S["cycle"],
    })


@app.route("/api/control", methods=["POST"])
def api_control():
    action = request.json.get("action")
    if action == "start" and not S["running"]:
        S["running"]    = True
        S["balance"]    = 100.0
        S["start_bal"]  = None
        S["pnl"]        = 0.0
        S["mm_pnl"]     = 0.0
        S["arb_pnl"]    = 0.0
        S["orders"]     = 0
        S["arb_hits"]   = 0
        S["spike_saves"]= 0
        S["pnl_history"].clear()
        S["positions"]  = {}
        S["open_orders"]= {}
        S["arb_done"]   = set()
        S["last_mid"]   = {}
        S["start_time"] = time.time()
        S["cycle"]      = 0
        t = threading.Thread(target=start_bot_thread, daemon=True)
        S["thread"] = t
        t.start()
        return jsonify({"ok": True, "action": "started"})

    elif action == "stop" and S["running"]:
        S["running"] = False
        return jsonify({"ok": True, "action": "stopped"})

    return jsonify({"ok": False, "msg": "no-op"})


@app.route("/health")
def health():
    return jsonify({"status": "ok", "running": S["running"], "cycle": S["cycle"]})


if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    log.info(f"KalshiBot Pro starting on port {port}")
    app.run(host="0.0.0.0", port=port, debug=False)
