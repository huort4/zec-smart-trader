/**
 * ZEC Smart Trader — Lighter public market-data monitor
 * Signal-only: never places orders and never asks for wallet/API trading keys.
 * Runtime: Cloudflare Worker + SQLite-backed Durable Object.
 */
const API = "https://mainnet.zklighter.elliot.ai/api/v1";
const WS_URL = "wss://mainnet.zklighter.elliot.ai/stream";
const LEVERAGE = 20;
const COOLDOWN_MS = 5 * 60 * 1000;
const MAX_TICKS = 1800;

const j = (x) => JSON.stringify(x);
const num = (x) => {
  const n = Number(x);
  return Number.isFinite(n) ? n : null;
};
const pick = (...xs) => xs.find(x => x !== undefined && x !== null);

async function tg(env, text) {
  if (!env.TELEGRAM_BOT_TOKEN || !env.TELEGRAM_CHAT_ID) return;
  const url = `https://api.telegram.org/bot${env.TELEGRAM_BOT_TOKEN}/sendMessage`;
  const r = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: j({
      chat_id: env.TELEGRAM_CHAT_ID,
      text,
      disable_web_page_preview: true
    })
  });
  if (!r.ok) console.error("Telegram send failed:", r.status, (await r.text()).slice(0, 300));
}

function fmt(x) {
  if (!Number.isFinite(x)) return "—";
  return x >= 100 ? x.toFixed(2) : x >= 1 ? x.toFixed(3) : x.toPrecision(5);
}
function ema(values, period) {
  if (values.length < period) return null;
  const k = 2 / (period + 1);
  let e = values.slice(0, period).reduce((a,b)=>a+b,0) / period;
  for (const v of values.slice(period)) e = v*k + e*(1-k);
  return e;
}
function pct(a,b) { return b ? (a/b - 1) * 100 : 0; }

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      return Response.json({ ok: true, service: "zec-smart-trader", mode: "signals-only" });
    }
    if (url.pathname === "/start" || url.pathname === "/") {
      const id = env.MONITOR.idFromName("zec-mainnet-monitor");
      const stub = env.MONITOR.get(id);
      const r = await stub.fetch("https://monitor.internal/start", { method: "POST" });
      return new Response(await r.text(), { status: r.status, headers: { "content-type": "application/json" } });
    }
    if (url.pathname === "/status") {
      const id = env.MONITOR.idFromName("zec-mainnet-monitor");
      const stub = env.MONITOR.get(id);
      const r = await stub.fetch("https://monitor.internal/status");
      return new Response(await r.text(), { status: r.status, headers: { "content-type": "application/json" } });
    }
    if (url.pathname === "/test-telegram") {
      await tg(env, "✅ اتصال تلگرام به ZEC Smart Trader برقرار است.");
      return Response.json({ ok: true, note: "If chat ID and token are valid, a Telegram test message was sent." });
    }
    return new Response("Use /start, /status, /health or /test-telegram", { status: 404 });
  }
};

export class ZecMonitor {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.ws = null;
    this.marketId = null;
    this.marketSymbol = null;
    this.ticks = [];
    this.book = { bids: [], asks: [], at: 0 };
    this.lastSignalAt = 0;
    this.lastSignalKey = "";
    this.startedAt = null;
    this.lastMessageAt = null;
    this.lastPrice = null;
    this.lastError = null;
    this.connecting = false;
    this.subscribed = false;
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/start") {
      await this.start();
      return Response.json({ ok: true, status: "starting", message: "Monitor startup requested." });
    }
    if (path === "/status") {
      return Response.json({
        ok: true,
        connected: !!this.ws && this.ws.readyState === 1,
        market: this.marketSymbol,
        market_id: this.marketId,
        last_price: this.lastPrice,
        last_message_at: this.lastMessageAt,
        last_error: this.lastError,
        uptime_started_at: this.startedAt
      });
    }
    return new Response("not found", { status: 404 });
  }

  async start() {
    if (this.connecting || (this.ws && this.ws.readyState === 1)) return;
    this.connecting = true;
    try {
      await this.findMarket();
      await this.connectStream();
    } catch (e) {
      this.lastError = String(e?.message || e);
      console.error("start:", this.lastError);
      await tg(this.env, `⚠️ خطای راه‌اندازی ZEC Monitor:\n${this.lastError}`);
      await this.state.storage.setAlarm(Date.now() + 15000);
    } finally {
      this.connecting = false;
    this.subscribed = false;
    }
  }

  async findMarket() {
    const r = await fetch(`${API}/orderBooks`);
    if (!r.ok) throw new Error(`Lighter market list HTTP ${r.status}`);
    const body = await r.json();
    const arr = Array.isArray(body) ? body :
      pick(body.order_books, body.orderBooks, body.markets, body.data, []);
    if (!Array.isArray(arr)) throw new Error("Unexpected /orderBooks response shape");
    const market = arr.find(m => {
      const symbol = String(pick(m.symbol, m.market_symbol, m.name, "")).toUpperCase();
      const type = String(pick(m.market_type, m.type, "perp")).toLowerCase();
      const status = String(pick(m.status, "active")).toLowerCase();
      return (symbol === "ZEC" || symbol === "ZEC-USD" || symbol === "ZEC/USDC" || symbol.startsWith("ZEC"))
        && (type.includes("perp") || type === "perpetual")
        && (status === "active" || status === "1" || status === "trading");
    });
    if (!market) throw new Error("No active ZEC perpetual found in Lighter /orderBooks. Check the market listing.");
    this.marketId = Number(pick(market.market_id, market.market_index, market.id));
    if (!Number.isInteger(this.marketId)) throw new Error("ZEC market found but market_id was missing.");
    this.marketSymbol = String(pick(market.symbol, "ZEC"));
  }

  async connectStream() {
    if (this.ws) {
      try { this.ws.close(1000, "reconnect"); } catch {}
      this.ws = null;
    }
    const ws = new WebSocket(`${WS_URL}?readonly=true`);
    this.ws = ws;
    this.subscribed = false;
    ws.addEventListener("open", async () => {
      this.lastError = null;
      // Fallback in case this endpoint does not emit a connected frame.
      setTimeout(() => this.subscribe(), 1500);
      this.startedAt = this.startedAt || new Date().toISOString();
      await tg(this.env, `🟢 ZEC Monitor متصل شد\nبازار: ${this.marketSymbol} (ID ${this.marketId})\nحالت: Futures / Isolated reference / ${LEVERAGE}x\nفقط سیگنال؛ بدون ثبت سفارش.`);
    });
    ws.addEventListener("message", ev => {
      this.lastMessageAt = new Date().toISOString();
      let msg;
      try { msg = JSON.parse(typeof ev.data === "string" ? ev.data : ""); } catch { return; }
      this.handleMessage(msg).catch(e => {
        this.lastError = String(e?.message || e);
        console.error("message handler:", this.lastError);
      });
    });
    ws.addEventListener("error", () => {
      this.lastError = "WebSocket error";
    });
    ws.addEventListener("close", async () => {
      this.ws = null;
      this.subscribed = false;
      await this.state.storage.setAlarm(Date.now() + 10000);
    });
    // The Lighter stream emits "connected" before accepting public subscriptions.
    // If connected is not emitted by the server, a small delay fallback subscribes.
    await this.state.storage.setAlarm(Date.now() + 12 * 60 * 1000);
  }

  subscribe() {
    if (!this.ws || this.ws.readyState !== 1 || this.subscribed) return;
    this.subscribed = true;
    for (const channel of [
      `trade/${this.marketId}`,
      `order_book/${this.marketId}`,
      `market_stats/${this.marketId}`
    ]) {
      this.ws.send(j({ type: "subscribe", channel }));
    }
  }

  async handleMessage(m) {
    const type = String(m.type || m.channel || "");
    if (type === "connected" || type === "connected/") {
      this.subscribe();
      return;
    }
    // Some deployments send subscription acknowledgements without a "connected" event.
    if (type.includes("subscribed")) return;

    const channel = String(m.channel || "");
    const payload = pick(m.data, m);
    if (type.includes("trade") || channel.startsWith("trade/")) {
      const trades = pick(payload.trades, payload.data, m.trades, Array.isArray(payload) ? payload : null);
      if (Array.isArray(trades)) {
        for (const t of trades) {
          const price = num(pick(t.price, t.px, t.last_price));
          const size = num(pick(t.size, t.amount, t.qty, t.base_amount));
          if (price && price > 0) this.addTick(price, size || 0, String(pick(t.side, t.taker_side, "")));
        }
      }
      return;
    }
    if (type.includes("order_book") || channel.startsWith("order_book/")) {
      const ob = pick(payload.order_book, payload.book, payload);
      if (ob && Array.isArray(ob.bids) && Array.isArray(ob.asks)) {
        this.book = { bids: ob.bids, asks: ob.asks, at: Date.now() };
      }
      return;
    }
    if (type.includes("market_stats") || channel.startsWith("market_stats/")) {
      const stats = pick(payload.market_stats, payload);
      const p = num(pick(stats.mark_price, stats.last_trade_price, stats.mid_price));
      if (p && p > 0 && !this.lastPrice) this.lastPrice = p;
    }
  }

  addTick(price, size, side) {
    const now = Date.now();
    this.lastPrice = price;
    this.ticks.push({ t: now, p: price, v: size, s: side });
    if (this.ticks.length > MAX_TICKS) this.ticks.splice(0, this.ticks.length - MAX_TICKS);
    this.evaluate().catch(e => console.error("evaluate:", e));
  }

  bookImbalance() {
    if (!this.book.at || Date.now() - this.book.at > 15000) return null;
    const sum = xs => xs.slice(0, 10).reduce((a, x) => a + (num(x.size) || 0), 0);
    const bid = sum(this.book.bids), ask = sum(this.book.asks);
    return bid + ask > 0 ? bid / (bid + ask) : null;
  }

  async evaluate() {
    const now = Date.now();
    const recent = this.ticks.filter(x => now - x.t <= 60_000);
    const older = this.ticks.filter(x => now - x.t <= 5 * 60_000);
    if (recent.length < 12 || older.length < 40) return;

    const prices = older.map(x => x.p);
    const closes1m = [];
    for (let i = 0; i < 5; i++) {
      const w = this.ticks.filter(x => x.t > now - (i+1)*60_000 && x.t <= now - i*60_000);
      if (w.length) closes1m.unshift(w[w.length-1].p);
    }
    if (closes1m.length < 4) return;

    const last = recent[recent.length-1].p;
    const oneMinAgo = recent[0].p;
    const fiveMinAgo = older[0].p;
    const move1 = pct(last, oneMinAgo);
    const move5 = pct(last, fiveMinAgo);
    const fast = ema(closes1m, 3);
    const slow = ema(closes1m, 5);
    const imbalance = this.bookImbalance();
    const volNow = recent.reduce((a,x)=>a+x.v,0);
    const volBase = older.reduce((a,x)=>a+x.v,0) / 5;
    const volumeRatio = volBase > 0 ? volNow / volBase : 0;
    const hi = Math.max(...prices.slice(0, -5));
    const lo = Math.min(...prices.slice(0, -5));
    const breakoutUp = last > hi;
    const breakoutDown = last < lo;

    const longScore =
      (move1 > 0.18 ? 1 : 0) +
      (move5 > 0.35 ? 1 : 0) +
      (fast !== null && slow !== null && fast > slow ? 1 : 0) +
      (breakoutUp ? 1 : 0) +
      (imbalance !== null && imbalance >= 0.60 ? 1 : 0) +
      (volumeRatio >= 1.4 ? 1 : 0);
    const shortScore =
      (move1 < -0.18 ? 1 : 0) +
      (move5 < -0.35 ? 1 : 0) +
      (fast !== null && slow !== null && fast < slow ? 1 : 0) +
      (breakoutDown ? 1 : 0) +
      (imbalance !== null && imbalance <= 0.40 ? 1 : 0) +
      (volumeRatio >= 1.4 ? 1 : 0);

    let side = null;
    if (longScore >= 5 && longScore > shortScore) side = "LONG";
    if (shortScore >= 5 && shortScore > longScore) side = "SHORT";
    if (!side) return;

    const entry = last;
    // Volatility proxy from recent tick-to-tick returns; stop is at least 0.35%.
    const returns = recent.slice(1).map((x,i)=>Math.abs(pct(x.p, recent[i].p)));
    const avgMove = returns.length ? returns.reduce((a,b)=>a+b,0)/returns.length : 0;
    const stopPct = Math.max(0.35, Math.min(0.9, avgMove * 3));
    const risk = entry * stopPct / 100;
    const sl = side === "LONG" ? entry-risk : entry+risk;
    const tp1 = side === "LONG" ? entry+2*risk : entry-2*risk;
    const tp2 = side === "LONG" ? entry+3*risk : entry-3*risk;
    const key = `${side}:${Math.round(entry*100)/100}`;
    if (now - this.lastSignalAt < COOLDOWN_MS || key === this.lastSignalKey) return;

    this.lastSignalAt = now;
    this.lastSignalKey = key;
    const imbalanceText = imbalance === null ? "ناموجود/قدیمی" : `${(imbalance*100).toFixed(1)}% سمت خرید`;
    const msg =
`🚨 سیگنال احتمالی ZEC ${side}
بازار: ${this.marketSymbol} Perpetual
قیمت مرجع ورود: ${fmt(entry)}
حد ضرر: ${fmt(sl)} (${stopPct.toFixed(2)}%)
هدف ۱: ${fmt(tp1)} | R:R = 1:2
هدف ۲: ${fmt(tp2)} | R:R = 1:3

تأییدها: ${side === "LONG" ? longScore : shortScore}/6
حرکت ۱ دقیقه: ${move1.toFixed(2)}%
حرکت ۵ دقیقه: ${move5.toFixed(2)}%
نسبت حجم ۱ دقیقه به میانگین ۵ دقیقه: ${volumeRatio.toFixed(2)}x
عدم‌تعادل دفتر سفارش: ${imbalanceText}

اهرم مرجع: ${LEVERAGE}x | مارجین انتخابی تو: Isolated
⚠️ سیگنال آزمایشی است؛ قیمت ورود تضمین اجرا نیست. قبل از ورود، اسپرد، کارمزد، مارک‌پرایس و فاصله لیکوییدیشن را بررسی کن. ربات سفارش ثبت نمی‌کند.`;
    await tg(this.env, msg);
  }

  async alarm() {
    // Reconnect periodically so an outbound connection never becomes the only
    // liveness mechanism. Cloudflare documents a 15-minute cap for eviction prevention.
    try {
      if (this.ws) {
        try { this.ws.close(1000, "scheduled refresh"); } catch {}
      }
      this.ws = null;
      this.subscribed = false;
      await this.findMarket();
      await this.connectStream();
      // If the server has already opened but no "connected" message was observed,
      // send subscriptions as a fallback after the socket has had time to open.
      await this.state.storage.setAlarm(Date.now() + 12000);
    } catch (e) {
      this.lastError = String(e?.message || e);
      await this.state.storage.setAlarm(Date.now() + 15000);
    }
  }
}
