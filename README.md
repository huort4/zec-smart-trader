# ZEC Smart Trader — signal-only MVP

This project monitors the public Lighter ZEC perpetual market and sends Telegram alerts.
It NEVER submits orders and does not need a wallet, Lighter API key, or private key.

## Cloudflare setup
1. Create a GitHub repository and upload `src/index.js`, `wrangler.jsonc`, and `package.json`.
2. In Cloudflare Workers & Pages, connect the repository as a Worker (Workers Builds).
3. Build command: `npm install`; deploy command: `npx wrangler deploy`.
4. `wrangler.jsonc` declares a SQLite-backed Durable Object binding and migration.
5. Add Worker secrets/variables:
   - `TELEGRAM_BOT_TOKEN` (Secret)
   - `TELEGRAM_CHAT_ID` (Secret)
   - `NVIDIA_API_KEY` (Secret, needed for the two-way AI chat)
   - `NVIDIA_MODEL` (Variable, optional): default `meta/llama-3.3-70b-instruct`
   - `AI_BASE_URL`, `AI_API_KEY`, `AI_MODEL` (optional, Secret for the key): any OpenAI-compatible provider. Settings saved from Telegram override these env values.
   - `TELEGRAM_WEBHOOK_SECRET` (Secret, optional): when set, `POST /telegram/webhook` only accepts updates that carry the same `X-Telegram-Bot-Api-Secret-Token` header
   - `ADMIN_KEY` (Secret, recommended): then open `/start?key=...`, `/status?key=...`, `/test-telegram?key=...`
6. Deploy. Open the Worker URL:
   - `/health` checks the HTTP app
   - `/test-telegram` tests Telegram delivery
   - `/start` starts the market monitor
   - `/status` reports monitor status

## Telegram
Create a bot with @BotFather, send `/start` to your bot, then obtain your numeric chat ID
using a trusted Telegram getUpdates viewer or a local method. Never publish the token.
Do not paste tokens, chat IDs, wallet secrets, or API keys into GitHub or this chat.

## Two-way assistant chat
`POST /telegram/webhook` receives Telegram updates and answers the owner in the same chat.
It needs no `?key=` and only answers messages from `TELEGRAM_CHAT_ID`; all other updates
are ignored with a fast `200 OK`.

- Plain text messages go to NVIDIA's OpenAI-compatible API
  (`https://integrate.api.nvidia.com/v1/chat/completions`) with a short Persian assistant
  system prompt. The last 20 user/assistant messages per chat are kept in the `ZecMonitor`
  Durable Object storage under `chat:<chatId>`. No new binding or migration is needed.
- Commands: `/start` or `/help` (intro and command list), `/status` (monitor status),
  `/price` (last ZEC price), `/reset` (clear the chat history).
- AI provider commands from the owner chat: `/ai` (also `/settings`, `/apikey`) shows the
  current Base URL, model and masked key, `/setbase <url>` changes the Base URL,
  `/setkey <key>` (also `/setapi`) saves a key and deletes that message, `/setmodel <model>`
  changes the model, `/testai` calls the provider once, `/resetai` removes saved settings.
- Fixed inline keyboard (glass buttons): `/start`, `/help`, `/ai` and every settings answer
  carry the same inline keyboard, so the buttons stay in the chat. Buttons:
  `⚙️ تنظیم / تعویض Base URL و API key`, `🤖 تعویض مدل` (guided order: Base URL, then API key,
  then model), `🔗 فقط Base URL`, `🔑 فقط API key`, `🧪 تست اتصال`,
  `♻️ برگشت به تنظیمات ورکر`, `📊 وضعیت ZEC`.
- Guided flow: each step shows the current value and waits for a typed text message. The bot
  saves it, then asks for the next step. `⏭ همین بمونه` keeps the current value and `✖️ لغو`
  (or `/cancel`) stops the flow. An untouched flow expires after 15 minutes. The API key
  message is deleted after saving, and the flow state (`aiFlow:<chatId>` in the Durable
  Object) never contains the values. The last answer shows Base URL, masked key and model
  with the keyboard, and `🧪 تست اتصال` runs the same test as `/testai`.
- Inline buttons need `callback_query` updates. When you register the webhook, include both:
  `"allowed_updates":["message","callback_query"]`. Without it, Telegram does not deliver
  button taps and the buttons do nothing.
- Provider choice: saved settings in the Durable Object (`aiConfig` key) first, then
  `AI_BASE_URL` / `AI_API_KEY` / `AI_MODEL`, then `NVIDIA_API_KEY` / `NVIDIA_MODEL`, then
  `https://integrate.api.nvidia.com/v1` with `meta/llama-3.3-70b-instruct`. The request goes
  to `<baseUrl>/chat/completions` with `Authorization: Bearer <key>`. Any OpenAI-compatible
  provider and any model name work (for example `moonshotai/kimi-k3.1-pro`).
- Keys are shown masked (last 4 characters only) and are never written to chat history or
  logs. If no key is set or the API call fails, the bot sends a short Persian error message.
  Long answers are split below Telegram's 4096-character limit.
- HTTP `GET /start` still starts the market monitor; it is separate from the Telegram command.

Register the webhook once after the deploy (replace `<TOKEN>` and `<WORKER_URL>`; keep the
values out of git). Add `"secret_token"` only if you also set `TELEGRAM_WEBHOOK_SECRET`:

```bash
curl -X POST "https://api.telegram.org/bot<TOKEN>/setWebhook" \
  -H "content-type: application/json" \
  -d '{"url":"https://<WORKER_URL>/telegram/webhook","allowed_updates":["message","callback_query"]}'
```

The ZEC signal engine and its WebSocket monitor are independent of the webhook, so chat
requests do not block market monitoring.

## Important limitations
- This is an experimental first-pass signal engine, not a proven profitable strategy.
- The market ID is discovered dynamically from Lighter's public `/api/v1/orderBooks`.
- It subscribes to public `trade`, `order_book`, and `market_stats` channels.
- Signals are based on tick-derived short windows and a simple confluence score; it is NOT a full candle-history backtest engine.
- The 20x value is informational only. The bot does not set exchange leverage or Isolated mode.
- No automatic entry, exit, stop-loss, or take-profit orders are placed.
- Validate the live feed and parser in Telegram before considering any real-money trade.
- Cloudflare outbound WebSocket lifecycle and reconnects can interrupt data. Check `/status` regularly.
- Signals start only after about 4 minutes of price history has been collected.
