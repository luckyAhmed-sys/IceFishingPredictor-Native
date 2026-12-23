# IceFishingPredictor-Native Server v3.0.0

## Included
- LynxMetrics Server-Sent Events (SSE) collector (`/stream`) using `LYNX_API_KEY`.
- CasinoScores 15-second collector retained as fallback/secondary source.
- PostgreSQL storage with duplicate protection.
- Source-aware prediction tracking and automatic evaluation.
- Existing health, rounds, results, history, prediction and stats endpoints.

## Back4App environment variables
Required:
- `DATABASE_URL`
- `INGEST_TOKEN` (only needed for manual ingestion)
- `LYNX_API_KEY` (LynxMetrics API key; store the key value only)

Do not put API keys in source files, GitHub, screenshots, or chat. If a key has been exposed, revoke/rotate it in the provider dashboard and update the Back4App environment variable.

## Deploy
Upload the `server` folder contents into the existing repository's `server` directory, preserving:
- `server/src/index.js`
- `server/package.json`
- `server/Dockerfile`

Then redeploy the existing Back4App app. Do not create a new Back4App app.

## Verify after deployment
1. `/health` should show `server: online`, `database: connected`, and `lynxApiKeyConfigured: true`.
2. `/api/lynx/status` should show `source: lynx_metrics_sse`, `running: true`, and eventually `connected: true`.
3. `/api/lynx/history?limit=10` should begin showing settled rounds.
4. `/api/collector/status` shows the retained CasinoScores fallback collector.

## Notes
- LynxMetrics SSE is the primary live source. CasinoScores polling is retained as a secondary source.
- Prediction source switches to LynxMetrics after at least 50 Lynx rounds are stored; before then it uses CasinoScores so prediction history does not go empty during initial collection.
- Prediction output is an experimental historical-frequency indicator, not a guarantee of future outcomes.
