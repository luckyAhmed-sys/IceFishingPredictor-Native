const express = require("express");
const { Pool } = require("pg");
const { predict: predictWithAI } = require("./ai-engine");

const app = express();
const PORT = Number(process.env.PORT || 3000);

const CATEGORIES = [
  "WHITE_LEAF",
  "GRAY_LEAF",
  "LIL_BLUES",
  "BIG_ORANGES",
  "HUGE_REDS"
];

const LYNX_API_BASE = "https://api.lynxmetrics.com/v1/ice-fishing";
const LYNX_STREAM_URL = `${LYNX_API_BASE}/stream`;
const LYNX_RESULTS_URL = `${LYNX_API_BASE}/results`;
const LYNX_RECONNECT_INITIAL_MS = 5000;
const LYNX_RECONNECT_MAX_MS = 300000;
const LYNX_RECOVERY_PAGE_SIZE = 250;

let lynxReconnectTimer = null;
let lynxStreamController = null;
let lynxStopRequested = false;

const PREDICTION_HISTORY_LIMIT = 500;

let predictionCache = {
  key: null,
  value: null
};

app.use(express.json({ limit: "2mb" }));

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader(
    "Access-Control-Allow-Headers",
    "Content-Type, Authorization, X-Ingest-Token"
  );

  if (req.method === "OPTIONS") {
    return res.sendStatus(204);
  }

  next();
});

const ALIASES = {
  WHITELEAF: "WHITE_LEAF",
  WHITE_LEAF: "WHITE_LEAF",
  LEAF1: "WHITE_LEAF",

  GRAYLEAF: "GRAY_LEAF",
  GRAY_LEAF: "GRAY_LEAF",
  LEAF2: "GRAY_LEAF",

  LILBLUES: "LIL_BLUES",
  LIL_BLUES: "LIL_BLUES",

  BIGORANGES: "BIG_ORANGES",
  BIG_ORANGES: "BIG_ORANGES",

  HUGEREDS: "HUGE_REDS",
  HUGE_REDS: "HUGE_REDS"
};

function normalizeCategory(value) {
  const raw = String(value || "")
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9]/g, "");

  return ALIASES[raw] || null;
}

const pool = process.env.DATABASE_URL
  ? new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: { rejectUnauthorized: false },
      max: 5,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 10000
    })
  : null;

const lynxCollector = {
  running: false, connected: false, state: "starting", source: "lynxmetrics",
  endpoint: LYNX_STREAM_URL, lastConnectAt: null, connectedAt: null,
  // Compatibility aliases retained for older APK status consumers.
  lastPollAt: null, lastSuccessAt: null,
  lastEventAt: null, lastRoundAt: null, lastRoundId: null,
  lastFetched: 0, lastInserted: 0, lastDuplicates: 0,
  totalInserted: 0, totalDuplicates: 0, reconnects: 0,
  consecutiveErrors: 0, currentRetryDelayMs: 0, nextReconnectAt: null,
  lastHttpStatus: null, lastRetryAfter: null, lastError: null,
  lastCloseReason: null
};

const lynxDiagnostics = {
  eventsReceived: 0, roundsReceived: 0, recoveryRuns: 0,
  recoveredRounds: 0, lastEventType: null, lastEventPayload: null,
  lastRecoveryAt: null, lastRecoveryError: null, lastHttpError: null
};

function requireDatabase(req, res, next) {
  if (!pool) {
    return res.status(503).json({
      success: false,
      error: "DATABASE_URL is not configured"
    });
  }
  next();
}

async function initializeDatabase() {
  if (!pool) return;

  await pool.query(`
    CREATE TABLE IF NOT EXISTS results (
      id BIGSERIAL PRIMARY KEY,
      result TEXT,
      category TEXT,
      source TEXT DEFAULT 'manual',
      confidence NUMERIC DEFAULT 0,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS game_rounds (
      id BIGSERIAL PRIMARY KEY,
      source TEXT NOT NULL,
      source_round_id TEXT NOT NULL,
      category TEXT NOT NULL,
      outcome TEXT NOT NULL,
      multiplier NUMERIC,
      payout NUMERIC,
      bonus BOOLEAN NOT NULL DEFAULT FALSE,
      bonus_type TEXT,
      bonus_multiplier NUMERIC,
      started_at TIMESTAMPTZ,
      settled_at TIMESTAMPTZ NOT NULL,
      source_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      UNIQUE (source, source_round_id)
    )
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS game_rounds_settled_at_idx
    ON game_rounds (settled_at DESC)
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS prediction_records (
      id BIGSERIAL PRIMARY KEY,
      baseline_round_id TEXT NOT NULL,
      baseline_source TEXT NOT NULL DEFAULT 'lynxmetrics',
      baseline_category TEXT NOT NULL,
      baseline_settled_at TIMESTAMPTZ NOT NULL,
      predicted_category TEXT NOT NULL,
      sample_size INTEGER NOT NULL,
      transition_samples INTEGER NOT NULL DEFAULT 0,
      next_category_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
      status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','correct','wrong')),
      actual_round_id TEXT,
      actual_category TEXT,
      predicted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      evaluated_at TIMESTAMPTZ,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE prediction_records
    ADD COLUMN IF NOT EXISTS baseline_source
    TEXT NOT NULL DEFAULT 'lynxmetrics'
  `);

  await pool.query(`
    ALTER TABLE prediction_records
    ALTER COLUMN baseline_source SET DEFAULT 'lynxmetrics'
  `);

  await pool.query(`
    ALTER TABLE prediction_records
    DROP CONSTRAINT IF EXISTS prediction_records_baseline_round_id_key
  `);

  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS prediction_records_source_round_idx
    ON prediction_records (baseline_source, baseline_round_id)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS prediction_records_status_idx
    ON prediction_records (status, predicted_at DESC)
  `);
}

async function resolvePendingPredictions(db = pool, source = null) {
  if (!db) return 0;

  const result = await db.query(`
    WITH first_results AS (
      SELECT
        p.id AS prediction_id,
        nxt.source_round_id AS actual_round_id,
        nxt.category AS actual_category

      FROM prediction_records p

      CROSS JOIN LATERAL (
        SELECT
          gr.source_round_id,
          gr.category

        FROM game_rounds gr

        WHERE gr.source = p.baseline_source
          AND gr.settled_at > p.baseline_settled_at

        ORDER BY gr.settled_at ASC, gr.id ASC
        LIMIT 1
      ) nxt

      WHERE p.status = 'pending'
        AND ($1::text IS NULL OR p.baseline_source = $1)
    )

    UPDATE prediction_records p

    SET
      actual_round_id = f.actual_round_id,
      actual_category = f.actual_category,

      status = CASE
        WHEN p.predicted_category = f.actual_category
        THEN 'correct'
        ELSE 'wrong'
      END,

      evaluated_at = NOW()

    FROM first_results f

    WHERE p.id = f.prediction_id

    RETURNING p.id
  `, [source]);

  return result.rowCount;
}

async function saveRound(round) {
  if (!pool || !round) {
    return {
      inserted: false,
      duplicate: false
    };
  }

  const result = await pool.query(`
    INSERT INTO game_rounds (
      source,
      source_round_id,
      category,
      outcome,
      multiplier,
      payout,
      bonus,
      bonus_type,
      bonus_multiplier,
      started_at,
      settled_at,
      source_payload
    )

    VALUES (
      $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb
    )

    ON CONFLICT (source, source_round_id)
    DO NOTHING

    RETURNING id
  `, [
    round.source,
    round.sourceRoundId,
    round.category,
    round.outcome,
    round.multiplier,
    round.payout,
    round.bonus,
    round.bonusType,
    round.bonusMultiplier,
    round.startedAt,
    round.settledAt,
    JSON.stringify(round.sourcePayload || {})
  ]);

  if (result.rowCount) {
    await resolvePendingPredictions(pool, round.source);

    return {
      inserted: true,
      duplicate: false
    };
  }

  return {
    inserted: false,
    duplicate: true
  };
}

function numericOrNull(value) {
  if (value === null || value === undefined || value === "") return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function mapLynxRecord(record) {
  if (!record || typeof record !== "object") return null;
  const data = record.data && typeof record.data === "object" ? record.data : {};
  const outcome = record.outcome || data.segment || data.outcome || record.segment;
  const category = normalizeCategory(outcome);
  const sourceRoundId = record.id ?? record.roundId ?? record.round_id;
  const settledAt = record.settledAt || record.settled_at || data.settledAt || data.settled_at;
  if (!category || sourceRoundId == null || !settledAt || Number.isNaN(Date.parse(settledAt))) return null;

  const bonusResult = data.bonusResult || record.bonusResult || {};
  return {
    source: "lynxmetrics",
    sourceRoundId: String(sourceRoundId),
    category,
    outcome: String(outcome),
    multiplier: numericOrNull(data.wheelMultiplier ?? record.wheelMultiplier ?? data.multiplier ?? record.multiplier),
    payout: numericOrNull(data.payout ?? record.payout),
    bonus: Boolean(data.bonus ?? record.bonus),
    bonusType: bonusResult.bonusType || bonusResult.type || data.bonusType || record.bonusType || null,
    bonusMultiplier: numericOrNull(bonusResult.multiplier ?? data.bonusMultiplier ?? record.bonusMultiplier),
    startedAt: record.startedAt || record.started_at || data.startedAt || data.started_at || null,
    settledAt: new Date(settledAt).toISOString(),
    sourcePayload: record
  };
}

function getLynxApiKey() {
  return String(process.env.LYNX_API_KEY || "").trim();
}

function parseRetryAfterMs(value) {
  if (!value) return null;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) return seconds * 1000;
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : null;
}

function extractLynxRecords(payload) {
  if (Array.isArray(payload)) return payload;
  if (!payload || typeof payload !== "object") return [];
  for (const key of ["data", "results", "rounds", "items"]) {
    if (Array.isArray(payload[key])) return payload[key];
  }
  if (payload.data && typeof payload.data === "object") {
    for (const key of ["results", "rounds", "items"]) {
      if (Array.isArray(payload.data[key])) return payload.data[key];
    }
  }
  return [];
}

async function getLastSavedLynxRoundId() {
  if (!pool) return lynxCollector.lastRoundId;
  const result = await pool.query(
    `SELECT source_round_id FROM game_rounds
     WHERE source='lynxmetrics'
     ORDER BY settled_at DESC, id DESC LIMIT 1`
  );
  return result.rows[0]?.source_round_id || lynxCollector.lastRoundId || null;
}

async function saveLynxRecord(record) {
  const round = mapLynxRecord(record);
  if (!round) return { inserted: false, duplicate: false, invalid: true };
  const saved = await saveRound(round);
  lynxCollector.lastRoundId = round.sourceRoundId;
  lynxCollector.lastRoundAt = new Date().toISOString();
  lynxCollector.lastFetched++;
  if (saved.inserted) {
    lynxCollector.lastInserted++;
    lynxCollector.totalInserted++;
  } else if (saved.duplicate) {
    lynxCollector.lastDuplicates++;
    lynxCollector.totalDuplicates++;
  }
  return saved;
}

async function fetchLynxJson(url) {
  const key = getLynxApiKey();
  if (!key) throw new Error("LYNX_API_KEY is not configured");
  const response = await fetch(url, {
    method: "GET",
    headers: {
      "x-api-key": key,
      Accept: "application/json",
      "User-Agent": "IceFishingPredictor-Native/5.0"
    },
    signal: AbortSignal.timeout(20000)
  });
  lynxCollector.lastHttpStatus = response.status;
  lynxCollector.lastRetryAfter = response.headers.get("retry-after");
  if (!response.ok) {
    const body = (await response.text()).slice(0, 3000);
    lynxDiagnostics.lastHttpError = {
      status: response.status, statusText: response.statusText,
      body, at: new Date().toISOString()
    };
    const error = new Error(`LynxMetrics API HTTP ${response.status}: ${body}`);
    error.status = response.status;
    error.retryAfterMs = parseRetryAfterMs(lynxCollector.lastRetryAfter);
    throw error;
  }
  lynxDiagnostics.lastHttpError = null;
  return response.json();
}

async function recoverLynxRounds(afterValue) {
  if (!afterValue) return { fetched: 0, inserted: 0 };
  lynxDiagnostics.recoveryRuns++;
  lynxDiagnostics.lastRecoveryAt = new Date().toISOString();
  let cursor = String(afterValue);
  let fetched = 0;
  let inserted = 0;
  const visited = new Set();

  for (let page = 0; page < 20; page++) {
    const url = new URL(LYNX_RESULTS_URL);
    url.searchParams.set("after", cursor);
    url.searchParams.set("limit", String(LYNX_RECOVERY_PAGE_SIZE));
    const payload = await fetchLynxJson(url.toString());
    const records = extractLynxRecords(payload);
    if (!records.length) break;

    const ordered = [...records].sort((a, b) => {
      const av = Date.parse(a.settledAt || a.settled_at || a.data?.settledAt || 0);
      const bv = Date.parse(b.settledAt || b.settled_at || b.data?.settledAt || 0);
      return (Number.isFinite(av) ? av : 0) - (Number.isFinite(bv) ? bv : 0);
    });
    for (const record of ordered) {
      const result = await saveLynxRecord(record);
      if (!result.invalid) fetched++;
      if (result.inserted) inserted++;
    }

    const nextCursor = payload?.nextCursor ??
      payload?.pagination?.nextCursor ?? payload?.data?.nextCursor ?? null;
    if (!nextCursor || records.length < LYNX_RECOVERY_PAGE_SIZE) break;
    const next = String(nextCursor);
    if (visited.has(next) || next === cursor) break;
    visited.add(next);
    cursor = next;
  }
  lynxDiagnostics.recoveredRounds += fetched;
  return { fetched, inserted };
}

async function handleLynxEvent(eventName, rawData) {
  let payload;
  try { payload = rawData ? JSON.parse(rawData) : {}; }
  catch (_) { throw new Error(`Invalid JSON in LynxMetrics SSE ${eventName} event`); }

  lynxDiagnostics.eventsReceived++;
  lynxDiagnostics.lastEventType = eventName;
  lynxDiagnostics.lastEventPayload = payload;
  lynxCollector.lastEventAt = new Date().toISOString();

  if (eventName === "ready") {
    const missed = Array.isArray(payload.missed) ? payload.missed :
      (Array.isArray(payload.data?.missed) ? payload.data.missed : []);
    for (const record of missed) await saveLynxRecord(record);
    if (payload.too_many_missed || payload.resyncRequired ||
        payload.data?.too_many_missed || payload.data?.resyncRequired) {
      const lastId = await getLastSavedLynxRoundId();
      if (lastId) await recoverLynxRounds(lastId);
    }
  } else if (eventName === "round") {
    const record = payload.round || payload.data?.round || payload.data || payload;
    const saved = await saveLynxRecord(record);
    lynxDiagnostics.roundsReceived++;
    if (saved.invalid) console.warn("LynxMetrics sent an unrecognized round payload");
  } else if (eventName === "gap") {
    const lastId = await getLastSavedLynxRoundId();
    if (lastId) await recoverLynxRounds(lastId);
  } else if (eventName === "closed") {
    const reason = payload.reason || payload.data?.reason || "unknown";
    lynxCollector.lastCloseReason = reason;
    if (reason === "replaced") {
      lynxStopRequested = true;
      lynxCollector.state = "replaced";
      lynxCollector.lastError = "Stream closed because another connection replaced it.";
    }
  }
}

async function consumeLynxSse(response) {
  if (!response.body) throw new Error("LynxMetrics SSE response has no body");
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let eventName = "message";
  let dataLines = [];

  const dispatch = async () => {
    if (dataLines.length) await handleLynxEvent(eventName, dataLines.join("\\n"));
    eventName = "message";
    dataLines = [];
  };

  try {
    while (!lynxStopRequested) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let newline;
      while ((newline = buffer.indexOf("\\n")) >= 0) {
        let line = buffer.slice(0, newline);
        buffer = buffer.slice(newline + 1);
        if (line.endsWith("\\r")) line = line.slice(0, -1);
        if (line === "") await dispatch();
        else if (line.startsWith(":")) continue;
        else if (line.startsWith("event:")) eventName = line.slice(6).trim() || "message";
        else if (line.startsWith("data:")) dataLines.push(line.slice(5).replace(/^ /, ""));
      }
    }
    if (dataLines.length) await dispatch();
  } finally {
    try { await reader.cancel(); } catch (_) {}
  }
}

function scheduleLynxReconnect(delayMs) {
  if (!lynxCollector.running || lynxStopRequested) return;
  if (lynxReconnectTimer) clearTimeout(lynxReconnectTimer);
  // Honour provider Retry-After even when it exceeds the normal backoff cap.
  const delay = Math.max(1000, Number(delayMs) || LYNX_RECONNECT_INITIAL_MS);
  lynxCollector.currentRetryDelayMs = delay;
  lynxCollector.nextReconnectAt = new Date(Date.now() + delay).toISOString();
  lynxReconnectTimer = setTimeout(() => {
    lynxReconnectTimer = null;
    void connectLynxStream();
  }, delay);
}

async function connectLynxStream() {
  if (!pool || !lynxCollector.running || lynxStopRequested) return;
  const apiKey = getLynxApiKey();
  if (!apiKey) {
    lynxCollector.state = "missing_api_key";
    lynxCollector.connected = false;
    lynxCollector.lastError = "LYNX_API_KEY is not configured";
    scheduleLynxReconnect(LYNX_RECONNECT_MAX_MS);
    return;
  }

  lynxCollector.lastConnectAt = new Date().toISOString();
  lynxCollector.lastPollAt = lynxCollector.lastConnectAt;
  lynxCollector.lastFetched = 0;
  lynxCollector.lastInserted = 0;
  lynxCollector.lastDuplicates = 0;
  lynxCollector.state = "connecting";

  try {
    const lastRoundId = await getLastSavedLynxRoundId();
    lynxCollector.lastRoundId = lastRoundId;
    lynxStreamController = new AbortController();
    const headers = {
      "x-api-key": apiKey,
      Accept: "text/event-stream",
      "Cache-Control": "no-cache",
      "User-Agent": "IceFishingPredictor-Native/5.0"
    };
    // Lynx round events do not carry SSE id fields: resume with saved round ID.
    if (lastRoundId) headers["last-event-id"] = String(lastRoundId);

    const response = await fetch(LYNX_STREAM_URL, {
      method: "GET", headers, signal: lynxStreamController.signal
    });
    lynxCollector.lastHttpStatus = response.status;
    lynxCollector.lastRetryAfter = response.headers.get("retry-after");
    if (!response.ok) {
      const body = (await response.text()).slice(0, 3000);
      const error = new Error(`LynxMetrics stream HTTP ${response.status}: ${body}`);
      error.status = response.status;
      error.retryAfterMs = parseRetryAfterMs(lynxCollector.lastRetryAfter);
      lynxDiagnostics.lastHttpError = {
        status: response.status, statusText: response.statusText,
        body, at: new Date().toISOString()
      };
      throw error;
    }

    lynxCollector.connected = true;
    lynxCollector.state = "connected";
    lynxCollector.connectedAt = new Date().toISOString();
    lynxCollector.lastSuccessAt = lynxCollector.connectedAt;
    lynxCollector.lastError = null;
    lynxCollector.consecutiveErrors = 0;
    lynxCollector.reconnects++;
    await consumeLynxSse(response);
    lynxCollector.connected = false;
    if (lynxStopRequested) return;
    throw new Error("LynxMetrics SSE connection ended");
  } catch (error) {
    lynxCollector.connected = false;
    if (lynxStopRequested) return;
    lynxCollector.lastError = error.message;
    lynxCollector.consecutiveErrors++;
    lynxCollector.state = error.status === 401 ? "unauthorized" :
      error.status === 403 ? "forbidden" :
      error.status === 429 ? "rate_limited" : "reconnecting";
    console.error("LynxMetrics collector:", error.message);
    const exponent = Math.min(lynxCollector.consecutiveErrors - 1, 10);
    const exponentialDelay = Math.min(
      LYNX_RECONNECT_INITIAL_MS * (2 ** exponent), LYNX_RECONNECT_MAX_MS
    );
    scheduleLynxReconnect(
      Math.max(exponentialDelay, error.retryAfterMs || 0)
    );
  } finally {
    lynxStreamController = null;
  }
}

function startLynxCollector() {
  if (!pool || lynxCollector.running) return;
  lynxCollector.running = true;
  lynxStopRequested = false;
  void connectLynxStream();
}

// SERVER ROUTES
// ==========================================

app.get("/", (req, res) => {
  res.json({
    name: "IceFishingPredictor-Native",
    status: "running",
    version: "5.0.0",
    databaseConfigured: Boolean(pool),
    resultSource: "lynxmetrics",
    predictionEngine: "LAEEQ_AI_2.1"
  });
});

app.get("/health", async (req, res) => {
  let database = "not_configured";

  if (pool) {
    try {
      await pool.query("SELECT 1");
      database = "connected";
    } catch (_) {
      database = "disconnected";
    }
  }

  res.json({
    success: true,
    server: "online",
    database,

    ingestionTokenConfigured:
      Boolean(process.env.INGEST_TOKEN),

    lynxApiKeyConfigured:
      Boolean(getLynxApiKey()),

    resultSource: "lynxmetrics",

    timestamp: new Date().toISOString()
  });
});

app.get("/api/collector/status", (req, res) => {
  res.json({
    success: true,
    source: "lynxmetrics",
    endpoint: LYNX_STREAM_URL,
    intervalMs: 0,
    apiKeyConfigured: Boolean(getLynxApiKey()),
    ...lynxCollector
  });
});

app.get("/api/collector/diagnostics", (req, res) => {
  res.json({
    success: true,
    source: "lynxmetrics",
    pollIntervalMs: 0,
    collector: lynxCollector,
    diagnostics: lynxDiagnostics
  });
});

app.get("/api/lynx/status", (req, res) => {
  res.json({
    success: true,
    enabled: Boolean(getLynxApiKey()),
    apiKeyConfigured: Boolean(getLynxApiKey()),
    source: "lynxmetrics",
    endpoint: LYNX_STREAM_URL,
    collector: lynxCollector,
    diagnostics: lynxDiagnostics
  });
});

app.get("/api/lynx/test", async (req, res) => {
  const startedAt = Date.now();
  try {
    const payload = await fetchLynxJson(`${LYNX_API_BASE}/latest`);
    res.json({
      success: true,
      source: "lynxmetrics",
      httpStatus: lynxCollector.lastHttpStatus,
      elapsedMs: Date.now() - startedAt,
      latest: payload
    });
  } catch (error) {
    res.status(error.status || 502).json({
      success: false,
      source: "lynxmetrics",
      error: error.message,
      httpStatus: error.status || null,
      elapsedMs: Date.now() - startedAt
    });
  }
});

// ROUND HISTORY
// ==========================================

app.get("/api/rounds", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(
      Math.max(parseInt(req.query.limit, 10) || 50, 1),
      1000
    );

    const source = req.query.source
      ? String(req.query.source)
      : "lynxmetrics";

    const result = await pool.query(
      `SELECT *
       FROM game_rounds
       WHERE ($2::text IS NULL OR source=$2)
       ORDER BY settled_at DESC,id DESC
       LIMIT $1`,
      [limit, source]
    );

    res.json({
      success: true,
      count: result.rowCount,
      data: result.rows
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to fetch round history"
    });
  }
});

app.get("/api/lynx/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 1000);
    const result = await pool.query(
      `SELECT * FROM game_rounds
       WHERE source='lynxmetrics'
       ORDER BY settled_at DESC, id DESC LIMIT $1`,
      [limit]
    );
    res.json({ success: true, count: result.rowCount, enabled: true, data: result.rows });
  } catch (error) {
    res.status(500).json({ success: false, error: "Unable to fetch LynxMetrics history" });
  }
});

app.get("/api/latest", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT *
      FROM game_rounds
      WHERE source='lynxmetrics'
      ORDER BY settled_at DESC,id DESC
      LIMIT 1
    `);

    res.json({
      success: true,
      data: result.rows[0] || null
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to fetch latest result"
    });
  }
});

app.get("/api/results", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(
      Math.max(parseInt(req.query.limit, 10) || 50, 1),
      500
    );

    const result = await pool.query(
      `SELECT *
       FROM results
       ORDER BY created_at DESC,id DESC
       LIMIT $1`,
      [limit]
    );

    res.json({
      success: true,
      count: result.rowCount,
      data: result.rows
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to fetch results history"
    });
  }
});

app.post("/api/results", requireDatabase, async (req, res) => {
  try {
    const category = normalizeCategory(
      req.body.category || req.body.result
    );

    if (!category) {
      return res.status(400).json({
        success: false,
        error: "Invalid result category",
        allowed: CATEGORIES
      });
    }

    const source = String(
      req.body.source || "manual"
    ).slice(0, 50);

    const confidence = Math.min(
      Math.max(Number(req.body.confidence) || 0, 0),
      100
    );

    const saved = await pool.query(
      `INSERT INTO results
       (result,category,source,confidence)
       VALUES ($1,$1,$2,$3)
       RETURNING *`,
      [category, source, confidence]
    );

    res.status(201).json({
      success: true,
      data: saved.rows[0]
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to save result"
    });
  }
});

app.get("/api/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(
      Math.max(parseInt(req.query.limit, 10) || 50, 1),
      500
    );

    const source = "lynxmetrics";

    const result = await pool.query(`
      SELECT
        source_round_id,
        category,
        outcome,
        multiplier,
        bonus,
        bonus_multiplier,
        started_at,
        settled_at

      FROM game_rounds

      WHERE source=$1

      ORDER BY settled_at DESC,id DESC

      LIMIT $2
    `, [source, limit]);

    res.json({
      success: true,
      count: result.rowCount,
      data: result.rows
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to fetch history"
    });
  }
});

// ==========================================
// LIVE AI PREDICTION
// ==========================================

app.get("/api/prediction", requireDatabase, async (req, res) => {
  try {
    const source = "lynxmetrics";

    const result = await pool.query(`
      SELECT
        source_round_id,
        category,
        settled_at

      FROM game_rounds

      WHERE source=$1

      ORDER BY settled_at DESC,id DESC

      LIMIT $2
    `, [source, PREDICTION_HISTORY_LIMIT]);

    const rows = result.rows;

    const latest = rows[0] || null;

    const categoryFrequency = Object.fromEntries(
      CATEGORIES.map(c => [c, 0])
    );

    for (const row of rows) {
      if (categoryFrequency[row.category] !== undefined) {
        categoryFrequency[row.category]++;
      }
    }

    // Train once per latest LynxMetrics round.
    const cacheKey = latest
      ? `${latest.source_round_id}:${rows.length}`
      : `empty:${rows.length}`;

    if (predictionCache.key !== cacheKey) {
      predictionCache = {
        key: cacheKey,
        value: predictWithAI(rows)
      };
    }

    const ai =
      predictionCache.value || predictWithAI(rows);

    const suggestion = ai.suggestion || null;

    let tracking = null;

    if (suggestion && latest) {
      const saved = await pool.query(`
        INSERT INTO prediction_records (
          baseline_round_id,
          baseline_source,
          baseline_category,
          baseline_settled_at,
          predicted_category,
          sample_size,
          transition_samples,
          next_category_counts
        )

        VALUES ($1,$2,$3,$4,$5,$6,0,'{}'::jsonb)

        ON CONFLICT (baseline_source,baseline_round_id)
        DO NOTHING

        RETURNING *
      `, [
        latest.source_round_id,
        source,
        latest.category,
        latest.settled_at,
        suggestion,
        rows.length
      ]);

      let record = saved.rows[0];

      if (!record) {
        const existing = await pool.query(
          `SELECT *
           FROM prediction_records
           WHERE baseline_source=$1
             AND baseline_round_id=$2`,
          [source, latest.source_round_id]
        );

        record = existing.rows[0] || null;
      }

      if (record) {
        tracking = {
          id: record.id,
          status: record.status,
          predictedCategory: record.predicted_category,
          actualCategory: record.actual_category,
          baselineRoundId: record.baseline_round_id,
          baselineSource: record.baseline_source
        };
      }
    }

    res.json({
      success: true,
      source,

      modelVersion: ai.engine || "LAEEQ_AI_2.1",

      model:
        ai.model ||
        "multiclass_softmax_machine_learning",

      sampleSize: ai.sampleSize ?? rows.length,

      trainingSamples: ai.trainingSamples ?? 0,

      latestCategory:
        ai.latestCategory ||
        (latest ? latest.category : null),

      categoryFrequency,

      probabilities: ai.probabilities || {},

      ranked: ai.ranked || [],

      confidence: ai.confidence ?? null,

      margin: ai.margin ?? null,

      suggestion,

      signal: ai.signal || "insufficient_data",

      tracking,

      transitionSamples: 0,

      nextCategoryCounts: {},

      note:
        ai.note ||
        "Experimental AI estimates only. No future outcome is guaranteed."
    });

  } catch (e) {
    console.error("AI prediction error:", e.message);

    res.status(500).json({
      success: false,
      error: "Unable to generate AI prediction"
    });
  }
});

app.get("/api/prediction/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(
      Math.max(parseInt(req.query.limit, 10) || 50, 1),
      500
    );

    const result = await pool.query(
      `SELECT *
       FROM prediction_records
       WHERE baseline_source='lynxmetrics'
       ORDER BY predicted_at DESC,id DESC
       LIMIT $1`,
      [limit]
    );

    res.json({
      success: true,
      count: result.rowCount,
      data: result.rows
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to fetch prediction history"
    });
  }
});

app.get("/api/prediction/stats", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT
        COUNT(*) AS total,

        COUNT(*) FILTER (
          WHERE status='correct'
        ) AS correct,

        COUNT(*) FILTER (
          WHERE status='wrong'
        ) AS wrong,

        COUNT(*) FILTER (
          WHERE status='pending'
        ) AS pending

      FROM prediction_records

      WHERE baseline_source='lynxmetrics'
    `);

    const r = result.rows[0];

    const correct = Number(r.correct);
    const wrong = Number(r.wrong);

    const evaluated = correct + wrong;

    res.json({
      success: true,

      total: Number(r.total),

      correct,
      wrong,

      pending: Number(r.pending),

      evaluated,

      accuracy: evaluated
        ? Number((correct / evaluated * 100).toFixed(2))
        : null
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to calculate prediction statistics"
    });
  }
});

app.get("/api/stats", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT
        COUNT(*) AS total_results,

        COUNT(*) FILTER (
          WHERE category='WHITE_LEAF'
        ) AS white_leaf,

        COUNT(*) FILTER (
          WHERE category='GRAY_LEAF'
        ) AS gray_leaf,

        COUNT(*) FILTER (
          WHERE category='LIL_BLUES'
        ) AS lil_blues,

        COUNT(*) FILTER (
          WHERE category='BIG_ORANGES'
        ) AS big_oranges,

        COUNT(*) FILTER (
          WHERE category='HUGE_REDS'
        ) AS huge_reds

      FROM game_rounds

      WHERE source='lynxmetrics'
    `);

    res.json({
      success: true,
      statistics: result.rows[0]
    });

  } catch (e) {
    res.status(500).json({
      success: false,
      error: "Unable to calculate statistics"
    });
  }
});

// ==========================================
// MANUAL INGESTION
// ==========================================

app.post("/api/ingest/gamblingcounting", requireDatabase, async (req, res) => {
  const expected = process.env.INGEST_TOKEN;

  const supplied =
    req.get("X-Ingest-Token") ||
    (req.get("Authorization") || "")
      .replace(/^Bearer\s+/i, "");

  if (!expected || supplied !== expected) {
    return res.status(401).json({
      success: false,
      error: "Ingestion token is missing or invalid"
    });
  }

  const records = Array.isArray(req.body)
    ? req.body
    : (
        Array.isArray(req.body.data)
          ? req.body.data
          : [req.body.data || req.body]
      );

  if (!records.length || records.length > 1000) {
    return res.status(400).json({
      success: false,
      error: "Submit between 1 and 1000 records"
    });
  }

  const normalized = records.map(input => {
    if (
      !input ||
      typeof input !== "object" ||
      Array.isArray(input)
    ) {
      return null;
    }

    const category = normalizeCategory(
      input.category ||
      input.outcome ||
      input.segment
    );

    const sourceRoundId = String(
      input.roundId ||
      input.round_id ||
      input.id ||
      ""
    ).trim();

    const settled =
      input.settledAt ||
      input.settled_at ||
      input.timestamp ||
      input.createdAt;

    if (
      !category ||
      !sourceRoundId ||
      !settled ||
      Number.isNaN(Date.parse(settled))
    ) {
      return null;
    }

    return {
      sourceRoundId,
      category,

      outcome: String(
        input.outcome ||
        input.segment ||
        category
      ),

      multiplier: input.multiplier ?? null,

      payout: input.payout ?? null,

      bonus: Boolean(input.bonus),

      bonusType:
        input.bonusType ||
        input.bonus_type ||
        null,

      bonusMultiplier:
        input.bonusMultiplier ??
        input.bonus_multiplier ??
        null,

      startedAt:
        input.startedAt ||
        input.started_at ||
        null,

      settledAt: new Date(settled).toISOString(),

      sourcePayload: input
    };
  });

  if (normalized.some(x => !x)) {
    return res.status(400).json({
      success: false,
      error: "Each record needs a valid round ID, category and settledAt"
    });
  }

  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    let inserted = 0;
    let duplicates = 0;

    for (const r of normalized) {
      const saved = await client.query(`
        INSERT INTO game_rounds (
          source,
          source_round_id,
          category,
          outcome,
          multiplier,
          payout,
          bonus,
          bonus_type,
          bonus_multiplier,
          started_at,
          settled_at,
          source_payload
        )

        VALUES (
          'manual_ingest',
          $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb
        )

        ON CONFLICT (source,source_round_id)
        DO NOTHING

        RETURNING id
      `, [
        r.sourceRoundId,
        r.category,
        r.outcome,
        r.multiplier,
        r.payout,
        r.bonus,
        r.bonusType,
        r.bonusMultiplier,
        r.startedAt,
        r.settledAt,
        JSON.stringify(r.sourcePayload)
      ]);

      if (saved.rowCount) {
        inserted++;
      } else {
        duplicates++;
      }
    }

    await resolvePendingPredictions(
      client,
      "manual_ingest"
    );

    await client.query("COMMIT");

    res.json({
      success: true,
      received: records.length,
      inserted,
      duplicates
    });

  } catch (e) {
    await client.query("ROLLBACK");

    console.error(
      "Manual ingestion:",
      e.message
    );

    res.status(500).json({
      success: false,
      error: "Unable to save records"
    });

  } finally {
    client.release();
  }
});

// ==========================================
// 404 HANDLER
// ==========================================

app.use((req, res) => {
  res.status(404).json({
    success: false,
    error: "API endpoint not found"
  });
});

// ==========================================
// START SERVER
// ==========================================

async function startServer() {
  try {
    await initializeDatabase();

    if (pool) {
      await resolvePendingPredictions(pool);

      startLynxCollector();
    }

  } catch (e) {
    console.error(
      "Startup database error:",
      e.message
    );
  }

  app.listen(PORT, "0.0.0.0", () => {
    console.log(
      `IceFishingPredictor Native v5.0.0 listening on ${PORT}`
    );
  });
}

startServer();
