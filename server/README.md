ICE FISHING PREDICTOR — LYNXMETRICS SSE UPDATE 3.1.0

This package contains four updated project files:
  1. server/src/index.js  — LynxMetrics SSE parser, round mapping, reconnect and
                             collector status route.
  2. server/package.json  — version 3.1.0 and start/syntax-check scripts.
  3. server/Dockerfile    — Node 22 production image and /health probe.
  4. README.txt           — deployment and verification instructions.

LIVE DATA SOURCE
  LynxMetrics API: https://api.lynxmetrics.com/v1/ice-fishing
  Stream:          https://api.lynxmetrics.com/v1/ice-fishing/stream
  Authentication:  x-api-key header, read from LYNX_API_KEY.

INDEX.JS FIXES
  - Parses real LF/CRLF SSE lines, multi-line data fields and keepalive comments.
  - Processes ready.missed and ready.data, plus round/message/gap/closed events.
  - Normalizes supported Lynx round wrappers and category names.
  - Recovers missed rounds through the results endpoint when requested.
  - Reconnects after stream interruption; does not reconnect when closed as
    reason="replaced".
  - Disables CasinoScores polling at startup; LynxMetrics is the active source.
  - /api/collector/status now reports LynxMetrics rather than CasinoScores.

BACK4APP ENVIRONMENT VARIABLES
  DATABASE_URL   PostgreSQL connection string
  LYNX_API_KEY   LynxMetrics trial/API key
  INGEST_TOKEN  Optional token for the protected manual-ingestion route

DEPLOY
  Keep the Back4App root directory set to: server
  Build method: Dockerfile
  Port: 3000 (or the PORT value supplied by the platform)
  Upload/replace all four files at the paths listed above, then redeploy.

VERIFY AFTER REDEPLOY
  GET /health
  GET /api/collector/status
  GET /api/lynx/status
  GET /api/latest
  GET /api/rounds?limit=5

A connected stream alone does not prove that rounds have been inserted. Confirm
that /api/collector/status shows Lynx events/inserts and /api/rounds returns
saved records. Never paste API keys into chat or commit them to GitHub.

NOTE
  This ZIP is the four-file LynxMetrics update based on the previously supplied
  Lynx SSE ZIP. It does not replace a separate newer AI-engine/APK project tree
  unless those files are merged deliberately.
