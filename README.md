# Lagos Skies Online Server (Go + Pxxl + Cloudflare D1)

Ultra-fast, zero-allocation authoritative WebSocket game server for **Lagos Skies** (`https://lagos-skies.pages.dev/`).

- **Binary wire protocol** (`~1.2 – 2.2 KB/s` egress per active player)
- **Modes:** Free-For-All (`FFA`) & Team A vs Team B (`TDM`, friendly fire off)
- **Custom Rooms:** Host sets room name, mode, time limit, kill limit, max players (2–8), public/private code
- **Cloudflare D1** for Google Sign-In accounts, unique usernames, Armory inventory, rewards & match history (zero DB queries during 60 Hz gameplay!)

## Deploy to Pxxl (Free Tier)

1. Push this repo to `https://github.com/naija-ads/lagos-skies-server`.
2. In Pxxl Dashboard -> **New Project** -> connect `lagos-skies-server` (Dockerfile detected automatically).
3. In **Project Settings -> Networking -> WebSockets**, turn ON **Allow WebSockets for the project**.
4. Add environment variables:
   - `ALLOWED_ORIGINS=https://lagos-skies.pages.dev`
   - `GOOGLE_CLIENT_ID=256494304928-e5q7gn7em6369qdj040kgdt8u8bi4isr.apps.googleusercontent.com`
   - `D1_ACCOUNT_ID=3571c3a9d871540faea8153fd0ad0972`
   - `D1_DATABASE_ID=<your-lagos-skies-db-id>`
   - `D1_API_TOKEN=<d1-read-write-token>`
   - `MAX_ROOMS=50`
   - `MAX_PLAYERS=200`
   - `BANDWIDTH_BUDGET_KBPS=1800`
5. Apply D1 schema once:
   ```sh
   npx wrangler d1 create lagos-skies-db
   npx wrangler d1 execute lagos-skies-db --remote --file=migrations/0001_init.sql
   ```
6. Add `https://lagos-skies.pages.dev` to **Authorized JavaScript origins** in Google Cloud Console for your OAuth client ID.
