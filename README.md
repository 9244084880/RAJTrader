# RAJTrader

A mobile-friendly Indian market dashboard using Angel One SmartAPI.

## Markets
- NIFTY 50
- BANKNIFTY
- SENSEX
- CRUDEOIL MINI
- NATURALGAS MINI

## Current implementation
- Node.js HTTP server and dashboard served from `public/`.
- Angel One SmartAPI login using API key, client code, PIN and TOTP secret from environment variables.
- Angel One WebSocket V2 market feed and instrument-master lookup.
- Index spot/futures and selected-expiry option subscriptions.
- Option-chain snapshots with per-contract LTP, volume, OI, previous OI baseline, change in OI and average-price range checks.
- Paper-trading endpoints and simulated positions only; this repository does not place real broker orders.
- Live option-side aggregate totals now exclude quotes older than 15 seconds. Coverage counts show how many subscribed contracts contributed; if none are fresh, aggregate totals are withheld.

## Required environment variables
Configure these only in the hosting provider's secret/environment settings. Never commit them to GitHub.
- `ANGEL_API_KEY`
- `ANGEL_CLIENT_CODE`
- `ANGEL_PIN`
- `ANGEL_TOTP_SECRET`
- `PORT` (optional; defaults to 3000)

## Run locally
```bash
npm install
npm start
```
Open `http://localhost:3000`.

## Render
- Runtime: Node
- Build command: `npm install`
- Start command: `npm start`
- Health endpoint: `/health`

## Important data notes
- `LIVE` means recent feed ticks have been received; it is not a guarantee that every option contract is fresh. Check the per-market coverage counters.
- Option-side volume/OI totals are based only on option contracts with a tick received within the last 15 seconds. Partial coverage must not be interpreted as a complete chain total.
- Previous-session OI is loaded separately through the broker's historical OI endpoint. If a baseline is missing, change-in-OI is not fully available for that contract.
- Average traded price is shown per option contract in the option chain. Aggregate side averages are volume-weighted summaries, not executable prices.
- Verify broker field units and contract mapping against live Angel One responses before relying on values for trading.

## Security
Do not expose broker credentials, API keys, PINs, TOTP secrets, JWTs, refresh tokens or feed tokens in source control or client-side code. Protect state-changing paper-trading endpoints before deploying to a public production environment.
