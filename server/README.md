IceFishingPredictor-Native — LynxMetrics collector update

Files:
  server/src/index.js

Back4App environment variables:
  DATABASE_URL   (keep the existing PostgreSQL connection string)
  LYNX_API_KEY   (paste your LynxMetrics API key in Back4App; do not put it in source code)
  INGEST_TOKEN   (keep the existing value if manual ingestion is still used)

Deployment:
1. Replace repository file server/src/index.js with the file in this ZIP.
2. Commit/push to the main branch.
3. Confirm LYNX_API_KEY is set in Back4App environment variables, then redeploy/restart.
4. Check:
   /health
   /api/collector/status
   /api/collector/diagnostics
   /api/lynx/test
   /api/latest
   /api/lynx/history

The collector uses the LynxMetrics SSE stream and persists rounds into the existing
game_rounds table with source='lynxmetrics'. It resumes using the latest saved round
ID, processes replayed rounds, and uses the results endpoint to recover gaps.
The existing AI, prediction, manual-ingestion, and APK-facing route paths are retained.

Important:
- Do not share your LYNX_API_KEY publicly or paste it into chat.
- The API plan's own request/history limits still apply.
