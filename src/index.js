/**
 * ZEC Smart Trader — Lighter public market-data monitor
 * Signal-only: never places orders and never asks for wallet/API trading keys.
 * Runtime: Cloudflare Worker + SQLite-backed Durable Object.
 */
const API = "https://mainnet.zklighter.elliot.ai/api/v1";
const WS_URL = "wss://mainnet.zklighter.elliot.ai/stream";
const LEVERAGE = 20;
const COOLDOWN_MS = 5 * 60 * 1000;
const WINDOW_MS = 5 * 60 * 1000;      // price history used by the strategy
const MIN_HISTORY_MS = 4 * 60 * 1000; // no signals until this much history exists
const MAX_TICKS = 20000;              // memory safety cap
const HEARTBEAT_MS = 30 * 1000;       // Lighter closes sockets silent for 2 minutes
const STALE_MS = 90 * 1000;
const CONNECT_TIMEOUT_MS = 20 * 1000;
const ERROR_NOTIFY_MS = 15 * 60 * 1000;

const j = (x) => JSON.stringify(x);
const num = (x) => {
  const n = Number(x);
  return Number.isFinite(n) ? n : null;
};
const pick = (...xs) => xs.find(x => x !== undefined && x !== null);

// Low-level Telegram call. Never logs the URL: it contains the token.
async function tgApi(env, method, body) {
  if (!env.TELEGRAM_BOT_TOKEN) return null;
  try {
    const r = await fetch(`https://api.telegram.org/bot${env.TELEGRAM_BOT_TOKEN}/${method}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: j(body)
    });
    if (!r.ok) {
      console.error(`Telegram ${method} failed:`, r.status, (await r.text()).slice(0, 200));
      return null;
    }
    try { return await r.json(); } catch { return {}; }
  } catch (e) {
    console.error(`Telegram ${method} error:`, e?.name);
    return null;
  }
}

// Returns true only when Telegram accepted the message.
async function tg(env, text, chatId = env.TELEGRAM_CHAT_ID) {
  if (!env.TELEGRAM_BOT_TOKEN || !chatId) return false;
  return !!(await tgApi(env, "sendMessage", { chat_id: chatId, text, disable_web_page_preview: true }));
}

// A message with inline buttons (the fixed settings keyboard).
async function tgButtons(env, chatId, text, inline_keyboard) {
  if (!env.TELEGRAM_BOT_TOKEN || !chatId) return false;
  return !!(await tgApi(env, "sendMessage", {
    chat_id: chatId,
    text,
    disable_web_page_preview: true,
    reply_markup: { inline_keyboard }
  }));
}

// Stops the button spinner; optional small toast text.
async function tgAnswer(env, callbackId, text = "") {
  if (!env.TELEGRAM_BOT_TOKEN || !callbackId) return;
  await tgApi(env, "answerCallbackQuery", { callback_query_id: callbackId, text: String(text).slice(0, 200) });
}

// Best effort: delete a single message (used after saving an API key).
async function tgDelete(env, chatId, messageId) {
  if (!env.TELEGRAM_BOT_TOKEN || !chatId || messageId === undefined || messageId === null) return false;
  return !!(await tgApi(env, "deleteMessage", { chat_id: chatId, message_id: messageId }));
}

// "typing" indicator; best effort, never throws.
async function tgTyping(env, chatId) {
  if (!env.TELEGRAM_BOT_TOKEN || !chatId) return;
  await tgApi(env, "sendChatAction", { chat_id: chatId, action: "typing" });
}

// Telegram rejects messages longer than 4096 characters.
function splitText(text, max = 4000) {
  const s = String(text ?? "");
  if (s.length <= max) return [s];
  const parts = [];
  let rest = s;
  while (rest.length > max) {
    let cut = rest.lastIndexOf("\n", max);
    if (cut < max * 0.5) cut = rest.lastIndexOf(" ", max);
    if (cut < max * 0.5) cut = max;
    parts.push(rest.slice(0, cut));
    rest = rest.slice(cut).replace(/^\s+/, "");
  }
  if (rest) parts.push(rest);
  return parts;
}

// Sends a possibly long reply as one or more Telegram messages.
async function tgSendLong(env, chatId, text) {
  for (const part of splitText(text)) {
    const ok = await tg(env, part, chatId);
    if (!ok) return false;
  }
  return true;
}

const CHAT_SYSTEM_PROMPT = [
  "تو دستیار شخصی، گرم و صمیمی کایا در تلگرام هستی.",
  "کوتاه، طبیعی و مفید جواب بده؛ از ایموجی کم و به‌جا استفاده کن.",
  "به همان زبانی جواب بده که کایا می‌نویسد؛ پیش‌فرض فارسی است.",
  "در سوال‌های معامله‌گری و بازار، کدنویسی و سوال‌های روزمره کمک کن.",
  "هیچ‌وقت نگو که سفارش ثبت می‌کنی یا معامله انجام می‌دهی.",
  "هیچ تضمینی برای سود یا نتیجه معاملات نده و ریسک را یادآوری کن.",
  "اگر اطلاعات کافی نداری، صادقانه بگو."
].join("\n");

const AI_ERROR_TEXT = "⚠️ الان نمی‌توانم جواب بدهم. اتصال به سرویس هوش مصنوعی برقرار نشد یا کلیدش تنظیم نشده است. کمی بعد دوباره امتحان کن.";

const DEFAULT_AI_BASE = "https://integrate.api.nvidia.com/v1";
const DEFAULT_AI_MODEL = "meta/llama-3.3-70b-instruct";

function completionsUrl(baseUrl) {
  const b = String(baseUrl || "").trim().replace(/\/+$/, "");
  return b.endsWith("/chat/completions") ? b : `${b}/chat/completions`;
}

// Never show a full key in Telegram, logs or history.
function maskKey(key) {
  const k = String(key || "");
  if (!k) return "تنظیم نشده";
  if (k.length <= 4) return "••••";
  return `••••${k.slice(-4)}`;
}

// --- Fixed inline keyboard + guided settings flow -------------------------------

// The ordered steps of each flow. "full" is the model-change button.
const FLOW_MODES = {
  full: ["baseUrl", "apiKey", "model"],
  both: ["baseUrl", "apiKey"],
  base: ["baseUrl"],
  key: ["apiKey"],
  model: ["model"]
};
const FLOW_STEP_TITLES = {
  baseUrl: "🔗 Base URL",
  apiKey: "🔑 API key",
  model: "🤖 مدل"
};
const FLOW_TTL_MS = 15 * 60 * 1000; // an abandoned flow stops after this

// This keyboard is sent with every settings answer, so it stays in the chat.
const AI_KEYBOARD = [
  [{ text: "⚙️ تنظیم / تعویض Base URL و API key", callback_data: "ai:both" }],
  [{ text: "🤖 تعویض مدل (Base URL ← API key ← مدل)", callback_data: "ai:flow" }],
  [{ text: "🔗 فقط Base URL", callback_data: "ai:base" }, { text: "🔑 فقط API key", callback_data: "ai:key" }],
  [{ text: "🧪 تست اتصال", callback_data: "ai:test" }, { text: "♻️ برگشت به تنظیمات ورکر", callback_data: "ai:reset" }],
  [{ text: "📊 وضعیت ZEC", callback_data: "cmd:status" }]
];

const FLOW_KEYBOARD = [
  [{ text: "⏭ همین بمونه", callback_data: "ai:skip" }],
  [{ text: "✖️ لغو", callback_data: "ai:cancel" }]
];

function stepPrompt(step, steps, cfg) {
  const index = Math.max(0, steps.indexOf(step)) + 1;
  const current = step === "baseUrl" ? cfg.baseUrl : step === "apiKey" ? maskKey(cfg.apiKey) : cfg.model;
  const hint = step === "baseUrl"
    ? "آدرس جدید را همین‌جا بنویس و بفرست. نمونه: https://www.freeai.com/api/v1"
    : step === "apiKey"
      ? "کلید جدید را همین‌جا بفرست. پیام کلید بعد از ذخیره پاک می‌شود."
      : "نام مدل را همین‌جا بفرست. نمونه: moonshotai/kimi-k3.1-pro";
  return [
    `مرحله ${index} از ${steps.length} — ${FLOW_STEP_TITLES[step]}`,
    `مقدار فعلی: ${current || "تنظیم نشده"}`,
    "",
    hint,
    "برای نگه‌داشتن مقدار فعلی، «همین بمونه» را بزن."
  ].join("\n");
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
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/health") {
      return Response.json({ ok: true, service: "zec-smart-trader", mode: "signals-only" });
    }
    // Telegram webhook: no ?key= here, Telegram cannot send it.
    if (path === "/telegram/webhook") {
      if (request.method !== "POST") return new Response("Use POST", { status: 405 });
      return telegramWebhook(request, env, ctx);
    }
    if (!["/", "/start", "/status", "/test-telegram"].includes(path)) {
      return new Response("Use /start, /status, /health, /test-telegram or POST /telegram/webhook", { status: 404 });
    }
    // Optional protection: if the ADMIN_KEY secret is set, require ?key=...
    if (env.ADMIN_KEY && url.searchParams.get("key") !== env.ADMIN_KEY) {
      return new Response("Unauthorized", { status: 401 });
    }
    if (path === "/test-telegram") {
      const ok = await tg(env, "✅ اتصال تلگرام به ZEC Smart Trader برقرار است.");
      return Response.json(
        { ok, note: ok ? "Test message sent." : "Send failed. Check TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID and that you sent /start to the bot." },
        { status: ok ? 200 : 502 }
      );
    }
    const stub = env.MONITOR.get(env.MONITOR.idFromName("zec-mainnet-monitor"));
    return stub.fetch(`https://monitor.internal${path === "/status" ? "/status" : "/start"}`);
  }
};

// --- Telegram two-way assistant -------------------------------------------------

async function monitorStub(env) {
  return env.MONITOR.get(env.MONITOR.idFromName("zec-mainnet-monitor"));
}

async function getHistory(stub, chatId) {
  try {
    const r = await stub.fetch(`https://monitor.internal/chat/history?chat=${encodeURIComponent(chatId)}`);
    if (!r.ok) return [];
    const body = await r.json();
    return Array.isArray(body.messages) ? body.messages : [];
  } catch {
    return [];
  }
}

async function saveHistory(stub, chatId, messages) {
  try {
    await stub.fetch("https://monitor.internal/chat/history", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: j({ chat: chatId, messages: messages.slice(-20) })
    });
  } catch (e) {
    console.error("save history:", e?.name);
  }
}

async function clearHistory(stub, chatId) {
  try {
    await stub.fetch("https://monitor.internal/chat/clear", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: j({ chat: chatId })
    });
  } catch (e) {
    console.error("clear history:", e?.name);
  }
}

async function monitorStatus(env) {
  try {
    const stub = await monitorStub(env);
    const r = await stub.fetch("https://monitor.internal/status");
    if (!r.ok) return null;
    return await r.json();
  } catch {
    return null;
  }
}

// Saved DO config wins per field, then env AI_*, then NVIDIA_*, then defaults.
async function getSavedAiConfig(stub) {
  try {
    const r = await stub.fetch("https://monitor.internal/ai/config");
    if (!r.ok) return {};
    const body = await r.json();
    const c = body?.config;
    return c && typeof c === "object" ? c : {};
  } catch {
    return {};
  }
}

async function saveAiConfig(stub, patch) {
  await stub.fetch("https://monitor.internal/ai/config", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: j(patch)
  });
}

async function clearAiConfig(stub) {
  await stub.fetch("https://monitor.internal/ai/config", { method: "DELETE" });
}

// Guided flow state: { mode, step, at }. It never holds the values Kaya types.
async function getFlow(stub, chatId) {
  try {
    const r = await stub.fetch(`https://monitor.internal/ai/flow?chat=${encodeURIComponent(chatId)}`);
    if (!r.ok) return null;
    const body = await r.json();
    const flow = body?.flow;
    if (!flow || typeof flow !== "object" || !FLOW_MODES[flow.mode]) return null;
    if (!FLOW_MODES[flow.mode].includes(flow.step)) return null;
    if (Date.now() - Number(flow.at || 0) > FLOW_TTL_MS) {
      await clearFlow(stub, chatId);
      return null;
    }
    return flow;
  } catch {
    return null;
  }
}

async function setFlow(stub, chatId, mode, step) {
  try {
    await stub.fetch("https://monitor.internal/ai/flow", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: j({ chat: chatId, mode, step })
    });
  } catch (e) {
    console.error("set flow:", e?.name);
  }
}

async function clearFlow(stub, chatId) {
  try {
    await stub.fetch("https://monitor.internal/ai/flow", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: j({ chat: chatId, mode: "", step: "" })
    });
  } catch (e) {
    console.error("clear flow:", e?.name);
  }
}

async function aiSummaryText(stub, env, head) {
  const cfg = await effectiveAiConfig(stub, env);
  const saved = await getSavedAiConfig(stub);
  const source = saved.apiKey || saved.baseUrl || saved.model ? "ذخیره‌شده در ربات" : "تنظیمات ورکر (env)";
  return [
    head,
    `Base URL: ${cfg.baseUrl}`,
    `API key: ${maskKey(cfg.apiKey)}`,
    `مدل: ${cfg.model}`,
    `منبع: ${source}`
  ].join("\n");
}

async function sendAiMenu(env, stub, chatId, head) {
  const text = await aiSummaryText(stub, env, head);
  await tgButtons(env, chatId, text, AI_KEYBOARD);
}

async function startFlow(env, stub, chatId, mode) {
  const steps = FLOW_MODES[mode] || FLOW_MODES.full;
  const step = steps[0];
  await setFlow(stub, chatId, FLOW_MODES[mode] ? mode : "full", step);
  const cfg = await effectiveAiConfig(stub, env);
  await tgButtons(env, chatId, stepPrompt(step, steps, cfg), FLOW_KEYBOARD);
}

// Saves the value of the current step, then asks for the next one or confirms.
async function advanceFlow(env, stub, chatId, flow) {
  const steps = FLOW_MODES[flow.mode] || FLOW_MODES.full;
  const next = steps[steps.indexOf(flow.step) + 1];
  if (!next) {
    await clearFlow(stub, chatId);
    return sendAiMenu(env, stub, chatId, "✅ تنظیمات ذخیره شد.");
  }
  await setFlow(stub, chatId, flow.mode, next);
  const cfg = await effectiveAiConfig(stub, env);
  await tgButtons(env, chatId, stepPrompt(next, steps, cfg), FLOW_KEYBOARD);
}

// Returns true when the message was used by the flow, so the AI does not answer it.
async function handleFlowInput(env, stub, chatId, flow, text, messageId) {
  const value = String(text || "").trim();
  if (!value) return true;
  if (flow.step === "baseUrl" && !/^https?:\/\/\S+$/i.test(value)) {
    await tg(env, "❌ آدرس باید با http:// یا https:// شروع شود. دوباره بفرست یا «لغو» را بزن.", chatId);
    return true;
  }
  if (flow.step === "apiKey" && /\s/.test(value)) {
    await tg(env, "❌ کلید نباید فاصله داشته باشد. دوباره بفرست یا «لغو» را بزن.", chatId);
    return true;
  }
  if (flow.step === "baseUrl") {
    await saveAiConfig(stub, { baseUrl: value });
  } else if (flow.step === "apiKey") {
    await saveAiConfig(stub, { apiKey: value });
    await tgDelete(env, chatId, messageId); // the key must not stay in the chat
  } else if (flow.step === "model") {
    await saveAiConfig(stub, { model: value });
  }
  await advanceFlow(env, stub, chatId, flow);
  return true;
}

async function runAiTest(env, stub) {
  const cfg = await effectiveAiConfig(stub, env);
  if (!cfg.apiKey) return "❌ هیچ API key تنظیم نشده. با دکمه «API key» آن را ثبت کن.";
  const res = await callAi(cfg, [{ role: "user", content: "Reply with the single word: ok" }], 16);
  if (res.ok) return `✅ اتصال برقرار است.\nBase URL: ${cfg.baseUrl}\nمدل: ${cfg.model}`;
  const code = res.status ? `کد ${res.status}` : "خطای شبکه";
  return `❌ اتصال برقرار نشد (${code}).\nBase URL و مدل را از دکمه‌های تنظیمات بررسی کن.`;
}

async function handleCallback(env, chatId, data) {
  const stub = await monitorStub(env);
  if (data === "ai:flow") return startFlow(env, stub, chatId, "full");
  if (data === "ai:both") return startFlow(env, stub, chatId, "both");
  if (data === "ai:base") return startFlow(env, stub, chatId, "base");
  if (data === "ai:key") return startFlow(env, stub, chatId, "key");
  if (data === "ai:model") return startFlow(env, stub, chatId, "model");
  if (data === "ai:skip") {
    const flow = await getFlow(stub, chatId);
    if (!flow) return sendAiMenu(env, stub, chatId, "⚙️ تنظیمات هوش مصنوعی");
    return advanceFlow(env, stub, chatId, flow);
  }
  if (data === "ai:cancel") {
    await clearFlow(stub, chatId);
    return sendAiMenu(env, stub, chatId, "✖️ لغو شد. تغییری ذخیره نشد.");
  }
  if (data === "ai:test") return tgButtons(env, chatId, await runAiTest(env, stub), AI_KEYBOARD);
  if (data === "ai:reset") {
    await clearAiConfig(stub);
    return sendAiMenu(env, stub, chatId, "♻️ تنظیمات ذخیره‌شده پاک شد. حالا از تنظیمات ورکر (env) استفاده می‌شود.");
  }
  if (data === "cmd:status") {
    return tgButtons(env, chatId, statusText(await monitorStatus(env)), AI_KEYBOARD);
  }
  return sendAiMenu(env, stub, chatId, "⚙️ تنظیمات هوش مصنوعی");
}

async function effectiveAiConfig(stub, env) {
  const saved = await getSavedAiConfig(stub);
  const baseUrl = saved.baseUrl || env.AI_BASE_URL || DEFAULT_AI_BASE;
  const apiKey = saved.apiKey || env.AI_API_KEY || env.NVIDIA_API_KEY || "";
  const model = saved.model || env.AI_MODEL || env.NVIDIA_MODEL || DEFAULT_AI_MODEL;
  return { baseUrl: String(baseUrl).trim(), apiKey: String(apiKey).trim(), model: String(model).trim() };
}

// One provider call. Returns { ok, text, status }; never logs the key.
async function callAi(cfg, messages, maxTokens = 900) {
  try {
    const r = await fetch(completionsUrl(cfg.baseUrl), {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${cfg.apiKey}`
      },
      body: j({ model: cfg.model, messages, temperature: 0.6, max_tokens: maxTokens })
    });
    if (!r.ok) {
      console.error("AI HTTP", r.status, (await r.text()).slice(0, 200));
      return { ok: false, status: r.status };
    }
    const body = await r.json();
    const content = body?.choices?.[0]?.message?.content;
    if (typeof content !== "string" || !content.trim()) return { ok: false, status: r.status };
    return { ok: true, status: r.status, text: content.trim() };
  } catch (e) {
    console.error("AI error:", e?.name);
    return { ok: false, status: 0 };
  }
}

async function aiReply(env, chatId, text) {
  const stub = await monitorStub(env);
  const cfg = await effectiveAiConfig(stub, env);
  if (!cfg.apiKey) {
    await tg(env, AI_ERROR_TEXT, chatId);
    return;
  }
  const history = await getHistory(stub, chatId);
  const res = await callAi(cfg, [
    { role: "system", content: CHAT_SYSTEM_PROMPT },
    ...history,
    { role: "user", content: text }
  ]);
  if (!res.ok || !res.text) {
    await tg(env, AI_ERROR_TEXT, chatId);
    return;
  }
  const reply = res.text;
  await tgSendLong(env, chatId, reply);
  await saveHistory(stub, chatId, [
    ...history,
    { role: "user", content: text },
    { role: "assistant", content: reply }
  ]);
}

function statusText(st) {
  if (!st) return "📊 وضعیت مانیتور در دسترس نیست. یک بار /start را در مرورگر باز کن.";
  const price = Number.isFinite(st.last_price) ? fmt(st.last_price) : "—";
  return [
    "📊 وضعیت ZEC Monitor",
    `اتصال: ${st.connected ? "برقرار ✅" : "قطع ❌"}`,
    `بازار: ${st.market || "—"}${st.market_id !== null && st.market_id !== undefined ? ` (ID ${st.market_id})` : ""}`,
    `قیمت آخر: ${price}`,
    `تاریخ قیمت: ${st.history_seconds || 0} ثانیه`,
    `دفتر سفارش آماده: ${st.order_book_ready ? "بله" : "نه"}`,
    st.last_error ? `آخرین خطا: ${st.last_error}` : "خطایی ثبت نشده"
  ].join("\n");
}

async function handleCommand(env, chatId, cmd, arg, messageId) {
  const stub = await monitorStub(env);
  const wantsAi = ["/ai", "/settings", "/apikey"].includes(cmd);
  if (wantsAi) {
    await sendAiMenu(env, stub, chatId, [
      "⚙️ تنظیمات هوش مصنوعی",
      "دکمه‌ها را بزن. ترتیب تعویض مدل: Base URL ← API key ← مدل.",
      "دستورهای متنی هم مثل قبل کار می‌کنند: /setbase /setkey /setmodel /testai /resetai",
      ""
    ].join("\n"));
    return;
  }
  if (cmd === "/setbase") {
    if (!arg) return tgButtons(env, chatId, "نحوه استفاده: /setbase https://www.freeai.com/api/v1", AI_KEYBOARD);
    if (!/^https?:\/\//i.test(arg)) return tg(env, "❌ آدرس باید با http:// یا https:// شروع شود.", chatId);
    await saveAiConfig(stub, { baseUrl: arg });
    return tgButtons(env, chatId, `✅ Base URL ذخیره شد:\n${arg}`, AI_KEYBOARD);
  }
  if (cmd === "/setkey" || cmd === "/setapi") {
    if (!arg) return tgButtons(env, chatId, "نحوه استفاده: /setkey <api-key>", AI_KEYBOARD);
    await saveAiConfig(stub, { apiKey: arg });
    // Best effort: remove the message that contains the key.
    await tgDelete(env, chatId, messageId);
    return tgButtons(env, chatId, `✅ API key ذخیره شد (${maskKey(arg)}). پیام حاوی کلید پاک شد.`, AI_KEYBOARD);
  }
  if (cmd === "/setmodel") {
    if (!arg) return tgButtons(env, chatId, "نحوه استفاده: /setmodel moonshotai/kimi-k3.1-pro", AI_KEYBOARD);
    await saveAiConfig(stub, { model: arg });
    return tgButtons(env, chatId, `✅ مدل ذخیره شد:\n${arg}`, AI_KEYBOARD);
  }
  if (cmd === "/testai") {
    return tgButtons(env, chatId, await runAiTest(env, stub), AI_KEYBOARD);
  }
  if (cmd === "/resetai") {
    await clearAiConfig(stub);
    return sendAiMenu(env, stub, chatId, "♻️ تنظیمات ذخیره‌شده پاک شد. حالا از تنظیمات ورکر (env) استفاده می‌شود.");
  }
  if (cmd === "/start" || cmd === "/help") {
    await tgButtons(env, chatId, [
      "👋 سلام کایا! من دستیار تلگرامی ZEC Smart Trader هستم.",
      "هر سوالی داشتی بنویس؛ درباره بازار، معامله، کد یا هر چیز روزمره جواب می‌دهم.",
      "",
      "دکمه‌های تنظیمات هوش مصنوعی پایین همین پیام هستند و همیشه همراه پاسخ‌ها می‌آیند.",
      "",
      "دستورها:",
      "/status — وضعیت مانیتور ZEC",
      "/price — قیمت لحظه‌ای ZEC",
      "/reset — پاک کردن تاریخچه چت",
      "/ai — تنظیمات هوش مصنوعی و تعویض API key و مدل",
      "/cancel — لغو تنظیمات مرحله‌ای",
      "",
      "سیگنال‌های ZEC مثل قبل خودکار ارسال می‌شوند. من سفارش ثبت نمی‌کنم و سود را تضمین نمی‌کنم."
    ].join("\n"), AI_KEYBOARD);
    return;
  }
  if (cmd === "/status") {
    await tg(env, statusText(await monitorStatus(env)), chatId);
    return;
  }
  if (cmd === "/price") {
    const st = await monitorStatus(env);
    const p = st && Number.isFinite(st.last_price) ? `💰 قیمت ZEC: ${fmt(st.last_price)}` : "❌ قیمت ZEC الان در دسترس نیست.";
    await tg(env, p, chatId);
    return;
  }
  if (cmd === "/reset") {
    await clearHistory(await monitorStub(env), chatId);
    await tg(env, "🧹 تاریخچه چت پاک شد.", chatId);
    return;
  }
  await tg(env, "دستور ناشناخته. برای راهنما /help را بزن.", chatId);
}

async function processMessage(env, chatId, text, messageId) {
  try {
    if (text.startsWith("/")) {
      const parts = text.split(/\s+/);
      const cmd = parts[0].split("@")[0].toLowerCase();
      // Commands never enter chat history; key text stays out of the AI path.
      const arg = parts.slice(1).join(" ").trim();
      if (cmd === "/cancel") {
        const stub = await monitorStub(env);
        await clearFlow(stub, chatId);
        await sendAiMenu(env, stub, chatId, "✖️ تنظیمات مرحله‌ای لغو شد. حالا می‌توانی دوباره شروع کنی.");
        return;
      }
      await handleCommand(env, chatId, cmd, arg, messageId);
      return;
    }
    // An open settings step takes the next typed value, not the AI.
    const stub = await monitorStub(env);
    const flow = await getFlow(stub, chatId);
    if (flow && (await handleFlowInput(env, stub, chatId, flow, text, messageId))) return;
    await tgTyping(env, chatId);
    await aiReply(env, chatId, text);
  } catch (e) {
    console.error("processMessage:", e?.name, String(e?.message || e).slice(0, 200));
  }
}

async function telegramWebhook(request, env, ctx) {
  let update = null;
  try {
    update = await request.json();
  } catch {
    return new Response("ok");
  }
  if (env.TELEGRAM_WEBHOOK_SECRET &&
      request.headers.get("x-telegram-bot-api-secret-token") !== env.TELEGRAM_WEBHOOK_SECRET) {
    return new Response("ok");
  }
  // Inline keyboard taps arrive as callback_query, not as messages.
  const cb = update?.callback_query;
  if (cb) {
    const cbChat = cb.message?.chat?.id;
    if (cbChat === undefined || cbChat === null) return new Response("ok");
    if (!env.TELEGRAM_CHAT_ID || String(cbChat) !== String(env.TELEGRAM_CHAT_ID)) return new Response("ok");
    const data = typeof cb.data === "string" ? cb.data.trim() : "";
    if (!data) return new Response("ok");
    const cbWork = (async () => {
      await tgAnswer(env, cb.id);
      await handleCallback(env, String(cbChat), data);
    })().catch(e => console.error("callback:", e?.name, String(e?.message || e).slice(0, 200)));
    if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(cbWork);
    else await cbWork;
    return new Response("ok");
  }
  const msg = update?.message || update?.edited_message;
  const chatId = msg?.chat?.id;
  if (!msg || chatId === undefined || chatId === null) return new Response("ok");
  if (!env.TELEGRAM_CHAT_ID || String(chatId) !== String(env.TELEGRAM_CHAT_ID)) return new Response("ok");
  const text = typeof msg.text === "string" ? msg.text.trim() : "";
  if (!text) return new Response("ok");
  const work = processMessage(env, String(chatId), text, msg.message_id);
  if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(work);
  else await work;
  return new Response("ok");
}

export class ZecMonitor {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.ws = null;
    this.marketId = null;
    this.marketSymbol = null;
    this.ticks = [];
    this.seenTrades = new Set();
    this.lastSignalAt = 0;
    this.startedAt = null;
    this.lastMessageAt = null;
    this.lastPrice = null;
    this.lastError = null;
    this.connecting = false;
    this.connectStartedAt = 0;
    this.subscribed = false;
    this.lastEvalAt = 0;
    this.resetBook();
    // Survive restarts so the cooldown and "connected" notice are not repeated.
    state.blockConcurrencyWhile(async () => {
      this.lastSignalAt = (await state.storage.get("lastSignalAt")) || 0;
      this.startedAt = (await state.storage.get("startedAt")) || null;
    });
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/start") {
      await this.start();
      return Response.json({ ok: !this.lastError, status: "starting", error: this.lastError });
    }
    if (path === "/status") {
      return Response.json({
        ok: true,
        connected: !!this.ws && this.ws.readyState === 1,
        market: this.marketSymbol,
        market_id: this.marketId,
        last_price: this.lastPrice,
        ticks_in_window: this.ticks.length,
        history_seconds: this.ticks.length ? Math.round((Date.now() - this.ticks[0].t) / 1000) : 0,
        order_book_ready: this.book.ready,
        last_message_at: this.lastMessageAt,
        last_error: this.lastError,
        uptime_started_at: this.startedAt
      });
    }
    // Saved AI provider settings: { baseUrl, apiKey, model }.
    if (path === "/ai/config" && request.method === "GET") {
      const cfg = (await this.state.storage.get("aiConfig")) || {};
      return Response.json({ config: cfg && typeof cfg === "object" ? cfg : {} });
    }
    if (path === "/ai/config" && request.method === "POST") {
      let body = null;
      try { body = await request.json(); } catch {}
      const cur = (await this.state.storage.get("aiConfig")) || {};
      const next = { ...cur };
      for (const k of ["baseUrl", "apiKey", "model"]) {
        const v = body?.[k];
        if (typeof v === "string" && v.trim()) next[k] = v.trim();
      }
      await this.state.storage.put("aiConfig", next);
      return Response.json({ ok: true, fields: Object.keys(next) });
    }
    if (path === "/ai/config" && request.method === "DELETE") {
      await this.state.storage.delete("aiConfig");
      return Response.json({ ok: true });
    }
    // Guided settings flow state per chat: { mode, step, at }. Holds no values.
    if (path === "/ai/flow" && request.method === "GET") {
      const chat = new URL(request.url).searchParams.get("chat") || "";
      if (!chat) return Response.json({ flow: null });
      const flow = (await this.state.storage.get(`aiFlow:${chat}`)) || null;
      return Response.json({ flow: flow && typeof flow === "object" ? flow : null });
    }
    if (path === "/ai/flow" && request.method === "POST") {
      let body = null;
      try { body = await request.json(); } catch {}
      const chat = String(body?.chat || "");
      if (!chat) return Response.json({ ok: false, error: "chat required" }, { status: 400 });
      const mode = String(body?.mode || "");
      const step = String(body?.step || "");
      if (FLOW_MODES[mode] && FLOW_MODES[mode].includes(step)) {
        await this.state.storage.put(`aiFlow:${chat}`, { mode, step, at: Date.now() });
      } else {
        await this.state.storage.delete(`aiFlow:${chat}`);
      }
      return Response.json({ ok: true });
    }
    // Per-chat assistant history, kept in this object's SQLite storage.
    if (path === "/chat/history" && request.method === "GET") {
      const chat = new URL(request.url).searchParams.get("chat") || "";
      if (!chat) return Response.json({ messages: [] });
      const messages = (await this.state.storage.get(`chat:${chat}`)) || [];
      return Response.json({ messages: Array.isArray(messages) ? messages : [] });
    }
    if (path === "/chat/history" && request.method === "POST") {
      let body = null;
      try { body = await request.json(); } catch {}
      const chat = String(body?.chat || "");
      if (!chat) return Response.json({ ok: false, error: "chat required" }, { status: 400 });
      const messages = Array.isArray(body?.messages)
        ? body.messages
            .filter(m => m && typeof m.content === "string" && ["user", "assistant"].includes(m.role))
            .map(m => ({ role: m.role, content: m.content }))
            .slice(-20)
        : [];
      await this.state.storage.put(`chat:${chat}`, messages);
      return Response.json({ ok: true, count: messages.length });
    }
    if (path === "/chat/clear" && request.method === "POST") {
      let body = null;
      try { body = await request.json(); } catch {}
      const chat = String(body?.chat || "");
      if (chat) await this.state.storage.delete(`chat:${chat}`);
      return Response.json({ ok: true });
    }
    return new Response("not found", { status: 404 });
  }

  resetBook() {
    this.book = { bids: new Map(), asks: new Map(), nonce: null, at: 0, ready: false };
  }

  async start() {
    if (this.connecting) return;
    if (this.ws && this.ws.readyState === 1) return;
    if (this.ws && this.ws.readyState === 0 && Date.now() - this.connectStartedAt < CONNECT_TIMEOUT_MS) return;
    this.connecting = true;
    try {
      // Heartbeat / watchdog; set first so a failure below is always retried.
      await this.state.storage.setAlarm(Date.now() + HEARTBEAT_MS);
      if (this.marketId === null) await this.findMarket();
      this.connectStream();
      this.lastError = null;
    } catch (e) {
      this.lastError = String(e?.message || e);
      console.error("start:", this.lastError);
      const last = (await this.state.storage.get("lastErrorNotifyAt")) || 0;
      if (Date.now() - last > ERROR_NOTIFY_MS) {
        await this.state.storage.put("lastErrorNotifyAt", Date.now());
        await tg(this.env, `⚠️ خطای راه‌اندازی ZEC Monitor:\n${this.lastError}`);
      }
    } finally {
      this.connecting = false;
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
      return ["ZEC", "ZEC-USD", "ZEC-PERP"].includes(symbol)
        && type.includes("perp")
        && ["active", "1", "trading"].includes(status);
    });
    if (!market) throw new Error("No active ZEC perpetual found in Lighter /orderBooks. Check the market listing.");
    const id = num(pick(market.market_id, market.market_index, market.id));
    if (!Number.isInteger(id)) throw new Error("ZEC market found but market_id was missing.");
    this.marketId = id;
    this.marketSymbol = String(pick(market.symbol, "ZEC"));
  }

  closeStream(reason) {
    const ws = this.ws;
    this.ws = null;
    this.subscribed = false;
    this.resetBook();
    if (ws) {
      try { ws.close(1000, reason); } catch {}
    }
  }

  connectStream() {
    this.closeStream("reconnect");
    const ws = new WebSocket(`${WS_URL}?readonly=true`);
    this.ws = ws;
    this.connectStartedAt = Date.now();
    this.lastMessageAt = null;

    ws.addEventListener("open", async () => {
      if (this.ws !== ws) return;
      this.lastError = null;
      // Fallback in case the server does not emit a "connected" frame.
      setTimeout(() => { if (this.ws === ws) this.subscribe(); }, 1500);
      if (!this.startedAt) {
        this.startedAt = new Date().toISOString();
        await this.state.storage.put("startedAt", this.startedAt);
        await tg(this.env, `🟢 ZEC Monitor متصل شد\nبازار: ${this.marketSymbol} (ID ${this.marketId})\nحالت: Futures / Isolated reference / ${LEVERAGE}x\nفقط سیگنال؛ بدون ثبت سفارش.`);
      }
    });
    ws.addEventListener("message", ev => {
      if (this.ws !== ws) return;
      this.lastMessageAt = new Date().toISOString();
      let msg;
      try { msg = JSON.parse(typeof ev.data === "string" ? ev.data : ""); } catch { return; }
      this.handleMessage(msg).catch(e => {
        this.lastError = String(e?.message || e);
        console.error("message handler:", this.lastError);
      });
    });
    ws.addEventListener("error", () => {
      if (this.ws === ws) this.lastError = "WebSocket error";
    });
    ws.addEventListener("close", async () => {
      if (this.ws !== ws) return; // an old socket must not clear the new one
      this.closeStream("closed");
      await this.state.storage.setAlarm(Date.now() + 5000);
    });
  }

  subscribe() {
    if (!this.ws || this.ws.readyState !== 1 || this.subscribed) return;
    this.subscribed = true;
    for (const channel of ["trade", "order_book", "market_stats"]) {
      this.ws.send(j({ type: "subscribe", channel: `${channel}/${this.marketId}` }));
    }
  }

  async handleMessage(m) {
    const type = String(m.type || "");
    if (type === "connected") return this.subscribe();
    if (type === "ping") return this.ws?.send(j({ type: "pong" }));
    if (type === "shutdown") {
      this.closeStream("server shutdown");
      await this.state.storage.setAlarm(Date.now() + 2000);
      return;
    }
    if (m.error) {
      this.lastError = `Lighter: ${m.error.code} ${m.error.message}`;
      return;
    }

    if (type.endsWith("/trade")) {
      // The "subscribed/trade" snapshot seeds history; signals only fire on updates.
      const trades = [...(m.trades || []), ...(m.liquidation_trades || [])]
        .sort((a, b) => a.timestamp - b.timestamp);
      let added = false;
      for (const t of trades) added = this.addTick(t) || added;
      if (added && type === "update/trade") await this.evaluate();
      return;
    }
    if (type.endsWith("/order_book") && m.order_book) {
      this.applyBook(m.order_book, type === "subscribed/order_book");
      return;
    }
    if (type.endsWith("/market_stats") && m.market_stats) {
      const p = num(pick(m.market_stats.last_trade_price, m.market_stats.mark_price));
      if (p > 0 && !this.ticks.length) this.lastPrice = p;
    }
  }

  // The first order book message is a full snapshot; later ones are changed levels only.
  applyBook(ob, snapshot) {
    if (snapshot) this.resetBook();
    else if (!this.book.ready) return;
    else if (ob.begin_nonce !== undefined && this.book.nonce !== null && ob.begin_nonce !== this.book.nonce) {
      // Missed an update: resubscribe to get a fresh snapshot.
      this.resetBook();
      const channel = `order_book/${this.marketId}`;
      this.ws?.send(j({ type: "unsubscribe", channel }));
      this.ws?.send(j({ type: "subscribe", channel }));
      return;
    }
    for (const side of ["bids", "asks"]) {
      for (const level of ob[side] || []) {
        const price = num(level.price), size = num(level.size);
        if (price === null || size === null) continue;
        if (size > 0) this.book[side].set(price, size);
        else this.book[side].delete(price);
      }
    }
    this.book.nonce = pick(ob.nonce, null);
    this.book.at = Date.now();
    this.book.ready = true;
  }

  addTick(trade) {
    const price = num(trade.price);
    const size = num(trade.size) || 0;
    const now = Date.now();
    const t = Math.min(num(trade.timestamp) || now, now);
    if (!(price > 0) || now - t > WINDOW_MS) return false;
    const id = pick(trade.trade_id_str, trade.trade_id);
    if (id !== undefined) {
      if (this.seenTrades.has(String(id))) return false;
      this.seenTrades.add(String(id));
      if (this.seenTrades.size > MAX_TICKS) this.seenTrades.delete(this.seenTrades.values().next().value);
    }
    this.lastPrice = price;
    // Keep ticks ordered by time, also after a reconnect snapshot.
    let i = this.ticks.length;
    while (i > 0 && this.ticks[i - 1].t > t) i--;
    this.ticks.splice(i, 0, { t, p: price, v: size });
    let drop = 0;
    while (drop < this.ticks.length && now - this.ticks[drop].t > WINDOW_MS) drop++;
    drop = Math.max(drop, this.ticks.length - MAX_TICKS);
    if (drop) this.ticks.splice(0, drop);
    return true;
  }

  bookImbalance() {
    if (!this.book.ready || Date.now() - this.book.at > 15000) return null;
    const top = (map, dir) => [...map.entries()]
      .sort((a, b) => dir * (a[0] - b[0]))
      .slice(0, 10)
      .reduce((sum, [, size]) => sum + size, 0);
    const bid = top(this.book.bids, -1), ask = top(this.book.asks, 1);
    return bid + ask > 0 ? bid / (bid + ask) : null;
  }

  async evaluate() {
    const now = Date.now();
    if (now - this.lastEvalAt < 1000 || now - this.lastSignalAt < COOLDOWN_MS) return;
    this.lastEvalAt = now;
    // A 5-minute move or breakout is meaningless without enough history.
    if (!this.ticks.length || now - this.ticks[0].t < MIN_HISTORY_MS) return;
    const recent = this.ticks.filter(x => now - x.t <= 60_000);
    const older = this.ticks.filter(x => now - x.t <= 5 * 60_000);
    if (recent.length < 12 || older.length < 40) return;

    const prices = older.map(x => x.p);
    const closes1m = [];
    let close = older[0].p;
    for (let i = 4; i >= 0; i--) {
      const w = older.filter(x => x.t > now - (i+1)*60_000 && x.t <= now - i*60_000);
      if (w.length) close = w[w.length-1].p;
      closes1m.push(close); // a minute without trades keeps the previous close
    }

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

    this.lastSignalAt = now;
    await this.state.storage.put("lastSignalAt", now);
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

  // Runs every 30 s: keeps the object and socket alive, reconnects if needed.
  async alarm() {
    const open = this.ws && this.ws.readyState === 1;
    const silentSince = this.lastMessageAt ? Date.parse(this.lastMessageAt) : this.connectStartedAt;
    if (open && Date.now() - silentSince < STALE_MS) {
      try { this.ws.send(j({ type: "ping" })); } catch { this.closeStream("ping failed"); }
    } else if (open) {
      this.closeStream("stale");
    }
    await this.state.storage.setAlarm(Date.now() + HEARTBEAT_MS);
    await this.start(); // no-op while the connection is healthy
  }
}
