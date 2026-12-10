# RAJTrader

A lightweight, mobile-friendly Indian market dashboard scaffold for Angel One.

## Markets planned
- NIFTY 50
- BANKNIFTY
- SENSEX
- CRUDEOIL MINI
- NATURALGAS MINI

## Dashboard status
The current version serves the dashboard UI and a health/status endpoint. It does **not** yet authenticate with Angel One or display live market data. It deliberately shows blank values rather than fabricated live prices.

## Run locally
```bash
npm start
```

Open http://localhost:3000

## Render
- Runtime: Node
- Build command: `npm install`
- Start command: `npm start`
- Health endpoint: `/health`

## Security
Never commit broker credentials, API keys, PINs, or TOTP secrets to GitHub. Configure secrets in the hosting provider's environment settings. Broker authentication and WebSocket integration must be implemented and tested before enabling live-data labels.
