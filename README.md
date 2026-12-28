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
- If `NVIDIA_API_KEY` is missing or the API call fails, the bot sends a short Persian error
  message. Long answers are split below Telegram's 4096-character limit.
- HTTP `GET /start` still starts the market monitor; it is separate from the Telegram command.

Register the webhook once after the deploy (replace `<TOKEN>` and `<WORKER_URL>`; keep the
values out of git). Add `"secret_token"` only if you also set `TELEGRAM_WEBHOOK_SECRET`:

```bash
curl -X POST "https://api.telegram.org/bot<TOKEN>/setWebhook" \
  -H "content-type: application/json" \
  -d '{"url":"https://<WORKER_URL>/telegram/webhook","allowed_updates":["message"]}'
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
