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

const CASINO_URL = "https://api-cs.casino.org/svc-evolution-game-events/api/icefishing?page=0&size=16&sort=data.settledAt,desc&duration=30&isMatched=false&wheelResults=LilBlues,BigOranges,HugeReds,Leaf1,Leaf2";

const CASINO_POLL_MS = 5000;
const CASINO_INITIAL_BACKOFF_MS = 10000;
const CASINO_MAX_BACKOFF_MS = 300000;

let casinoPollTimer = null;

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

const casinoCollector = {
  running: false,
  lastPollAt: null,
  lastSuccessAt: null,
  lastFetched: 0,
  lastInserted: 0,
  lastDuplicates: 0,
  lastError: null,
  skippedOverlappingPolls: 0,
  pollInProgress: false,
  consecutiveErrors: 0,
  currentPollIntervalMs: CASINO_POLL_MS,
  nextPollAt: null
};

// In-memory diagnostics.
// This does not change the AI prediction pipeline.
const casinoDiagnostics = {
  checks: 0,
  lastHttpStatus: null,
  lastContentType: null,
  lastResponseAt: null,
  lastResponseShape: null,
  lastTopLevelKeys: [],
  lastRecordKeys: [],
  lastRawResponse: null,
  samples: [],
  firstSeen: {},

  // New HTTP error diagnostics
  lastHttpError: null,
  lastResponseHeaders: {},
  lastResponseStatusText: null,
  lastResponseDurationMs: null,
  lastRetryAfter: null,
  lastRetryAfterMs: null,
  lastErrorAt: null
};

function scheduleCasinoPoll(delayMs) {
  if (!casinoCollector.running) return;

  if (casinoPollTimer) {
    clearTimeout(casinoPollTimer);
  }

  casinoCollector.currentPollIntervalMs = delayMs;

  casinoCollector.nextPollAt = new Date(
    Date.now() + delayMs
  ).toISOString();

  casinoPollTimer = setTimeout(() => {
    casinoPollTimer = null;
    void pollCasinoScores();
  }, delayMs);
}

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
      baseline_source TEXT NOT NULL DEFAULT 'casino_scores',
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
    TEXT NOT NULL DEFAULT 'casino_scores'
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

function mapCasinoRecord(record) {
  const data = record && record.data;

  const wheel =
    data &&
    data.result &&
    data.result.wheelResult;

  if (!data || !wheel || data.status !== "Resolved") {
    return null;
  }

  const category = normalizeCategory(wheel.wheelSector);

  if (
    !category ||
    !record.id ||
    !data.settledAt ||
    Number.isNaN(Date.parse(data.settledAt))
  ) {
    return null;
  }

  return {
    source: "casino_scores",
    sourceRoundId: String(record.id),
    category,

    outcome: String(wheel.wheelSector),

    multiplier:
      wheel.maxMultiplier == null
        ? null
        : Number(wheel.maxMultiplier),

    payout:
      record.totalAmount == null
        ? null
        : Number(record.totalAmount),

    bonus:
      wheel.type === "Bonus" ||
      Boolean(wheel.isBonusMultiplierMatched),

    bonusType: wheel.type || null,

    bonusMultiplier:
      wheel.bonusMultiplier == null
        ? null
        : Number(wheel.bonusMultiplier),

    startedAt: data.startedAt || null,

    settledAt: new Date(data.settledAt).toISOString(),

    sourcePayload: record
  };
}

async function pollCasinoScores() {
  if (!pool || !casinoCollector.running) return;

  // Prevent overlapping requests.
  if (casinoCollector.pollInProgress) {
    casinoCollector.skippedOverlappingPolls++;
    return;
  }

  casinoCollector.pollInProgress = true;

  casinoCollector.lastPollAt = new Date().toISOString();

  casinoDiagnostics.checks++;

  let retryAfterMs = null;
  let pollSucceeded = false;

  try {
    const requestStartedAt = Date.now();

    const response = await fetch(CASINO_URL, {
      headers: {
        Accept: "application/json",
        "User-Agent": "IceFishingPredictor/3.0"
      },

      signal: AbortSignal.timeout(15000)
    });

    casinoDiagnostics.lastHttpStatus = response.status;

    casinoDiagnostics.lastContentType =
      response.headers.get("content-type");

    casinoDiagnostics.lastResponseStatusText =
      response.statusText;

    const rawText = await response.text();

    const observedAt = new Date().toISOString();

    casinoDiagnostics.lastResponseAt = observedAt;

    casinoDiagnostics.lastResponseDurationMs =
      Date.now() - requestStartedAt;

    // Capture useful response headers.
    // Sensitive headers such as cookies and authorization are excluded.
    const headerNames = [
      "retry-after",
      "date",
      "server",
      "via",
      "content-type",
      "x-request-id",
      "x-correlation-id",
      "cf-ray",
      "traceparent"
    ];

    casinoDiagnostics.lastResponseHeaders = {};

    for (const name of headerNames) {
      const value = response.headers.get(name);

      if (value) {
        casinoDiagnostics.lastResponseHeaders[name] = value;
      }
    }

    // Capture Retry-After.
    const retryAfter = response.headers.get("retry-after");

    casinoDiagnostics.lastRetryAfter = retryAfter;

    casinoDiagnostics.lastRetryAfterMs = null;

    if (retryAfter) {
      const seconds = Number(retryAfter);

      if (Number.isFinite(seconds) && seconds >= 0) {
        retryAfterMs = seconds * 1000;
      } else {
        const retryDate = Date.parse(retryAfter);

        if (Number.isFinite(retryDate)) {
          retryAfterMs = Math.max(
            0,
            retryDate - Date.now()
          );
        }
      }
    }

    casinoDiagnostics.lastRetryAfterMs = retryAfterMs;

    // HTTP error diagnostics.
    if (!response.ok) {
      let errorBody;

      try {
        errorBody = JSON.parse(rawText.slice(0, 4000));
      } catch (_) {
        errorBody = rawText.slice(0, 4000);
      }

      casinoDiagnostics.lastResponseShape = "http_error";

      casinoDiagnostics.lastRawResponse = errorBody;

      casinoDiagnostics.lastHttpError = {
        status: response.status,
        statusText: response.statusText,
        body: errorBody,
        observedAt
      };

      casinoDiagnostics.lastErrorAt = observedAt;

      throw new Error(
        `CasinoScores API HTTP ${response.status}`
      );
    }

    // Successful response.
    casinoDiagnostics.lastHttpError = null;

    let payload;

    try {
      payload = JSON.parse(rawText);
    } catch (_) {
      throw new Error("CasinoScores returned invalid JSON");
    }

    casinoDiagnostics.lastRawResponse = payload;

    casinoDiagnostics.lastResponseShape =
      Array.isArray(payload)
        ? "array"
        : (payload === null ? "null" : typeof payload);

    casinoDiagnostics.lastTopLevelKeys =
      payload &&
      !Array.isArray(payload) &&
      typeof payload === "object"
        ? Object.keys(payload)
        : [];

    const records = Array.isArray(payload)
      ? payload
      : (
          payload && Array.isArray(payload.data)
            ? payload.data
            : (
                payload && Array.isArray(payload.results)
                  ? payload.results
                  : null
              )
        );

    if (!records) {
      throw new Error(
        "Unexpected CasinoScores response shape; inspect /api/collector/diagnostics"
      );
    }

    let inserted = 0;
    let duplicates = 0;

    const diagnosticSamples = [];

    for (const record of records) {
      const data = record && record.data;

      const wheel =
        data &&
        data.result &&
        data.result.wheelResult;

      const roundId =
        record && record.id != null
          ? String(record.id)
          : null;

      const startedAt =
        data && data.startedAt
          ? data.startedAt
          : null;

      const settledAt =
        data && data.settledAt
          ? data.settledAt
          : null;

      let firstSeenAt = null;

      if (roundId) {
        firstSeenAt =
          casinoDiagnostics.firstSeen[roundId] || observedAt;

        casinoDiagnostics.firstSeen[roundId] = firstSeenAt;
      }

      const startedMs = startedAt
        ? Date.parse(startedAt)
        : NaN;

      const settledMs = settledAt
        ? Date.parse(settledAt)
        : NaN;

      diagnosticSamples.push({
        roundId,

        status: data && data.status || null,

        outcome: wheel && wheel.wheelSector || null,

        firstSeenAt,
        startedAt,
        settledAt,
        observedAt,

        firstSeenAfterStartedMs:
          Number.isFinite(startedMs) && firstSeenAt
            ? Date.parse(firstSeenAt) - startedMs
            : null,

        firstSeenAfterSettledMs:
          Number.isFinite(settledMs) && firstSeenAt
            ? Date.parse(firstSeenAt) - settledMs
            : null,

        observedSinceStartedMs:
          Number.isFinite(startedMs)
            ? Date.parse(observedAt) - startedMs
            : null,

        observedSinceSettledMs:
          Number.isFinite(settledMs)
            ? Date.parse(observedAt) - settledMs
            : null,

        recordKeys:
          record && typeof record === "object"
            ? Object.keys(record)
            : [],

        dataKeys:
          data && typeof data === "object"
            ? Object.keys(data)
            : [],

        wheelResultKeys:
          wheel && typeof wheel === "object"
            ? Object.keys(wheel)
            : []
      });

      const round = mapCasinoRecord(record);

      if (!round) continue;

      const saved = await saveRound(round);

      if (saved.inserted) inserted++;

      if (saved.duplicate) duplicates++;
    }

    casinoDiagnostics.lastRecordKeys =
      records[0] && typeof records[0] === "object"
        ? Object.keys(records[0])
        : [];

    casinoDiagnostics.samples =
      diagnosticSamples.slice(0, 100);

    // Bound the first-seen cache.
    const seenIds = Object.keys(
      casinoDiagnostics.firstSeen
    );

    if (seenIds.length > 1000) {
      for (
        const id of seenIds.slice(0, seenIds.length - 500)
      ) {
        delete casinoDiagnostics.firstSeen[id];
      }
    }

    casinoCollector.lastSuccessAt = observedAt;

    casinoCollector.lastFetched = records.length;

    casinoCollector.lastInserted = inserted;

    casinoCollector.lastDuplicates = duplicates;

    casinoCollector.lastError = null;

    casinoCollector.consecutiveErrors = 0;

    pollSucceeded = true;

  } catch (e) {
    casinoCollector.lastError = e.message;

    casinoCollector.consecutiveErrors++;

    casinoDiagnostics.lastErrorAt =
      new Date().toISOString();

    console.error(
      "CasinoScores collector:",
      e.message
    );

  } finally {
    casinoCollector.pollInProgress = false;

    if (casinoCollector.running) {
      if (pollSucceeded) {
        scheduleCasinoPoll(CASINO_POLL_MS);

      } else {
        const exponent = Math.min(
          casinoCollector.consecutiveErrors - 1,
          10
        );

        const exponentialDelay = Math.min(
          CASINO_INITIAL_BACKOFF_MS *
            (2 ** Math.max(0, exponent)),
          CASINO_MAX_BACKOFF_MS
        );

        const delay = Math.min(
          CASINO_MAX_BACKOFF_MS,

          Math.max(
            CASINO_INITIAL_BACKOFF_MS,
            retryAfterMs || 0,
            exponentialDelay
          )
        );

        scheduleCasinoPoll(delay);
      }
    }
  }
}

function startCasinoCollector() {
  if (!pool || casinoCollector.running) return;

  casinoCollector.running = true;

  void pollCasinoScores();
}

// ==========================================
// SERVER ROUTES
// ==========================================

app.get("/", (req, res) => {
  res.json({
    name: "IceFishingPredictor-Native",
    status: "running",
    version: "4.1.0",
    databaseConfigured: Boolean(pool),
    resultSource: "casino_scores",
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

    resultSource: "casino_scores",

    timestamp: new Date().toISOString()
  });
});

app.get("/api/collector/status", (req, res) => {
  res.json({
    success: true,
    source: "casino_scores",
    endpoint: CASINO_URL,
    intervalMs: CASINO_POLL_MS,
    ...casinoCollector
  });
});

app.get("/api/collector/diagnostics", (req, res) => {
  res.json({
    success: true,
    source: "casino_scores",
    pollIntervalMs: CASINO_POLL_MS,
    collector: casinoCollector,
    diagnostics: casinoDiagnostics
  });
});

app.get("/api/lynx/status", (req, res) => {
  res.json({
    success: true,
    enabled: false,
    source: "casino_scores",
    message: "LynxMetrics integration is disabled."
  });
});

// ==========================================
// LYNXMETRICS PUBLIC PAGE - READ ONLY TEST
// ==========================================

let lastLynxProbeAt = 0;

app.get("/api/lynx/test", async (req, res) => {
  const now = Date.now();

  // Prevent repeated requests
  if (now - lastLynxProbeAt < 30000) {
    return res.status(429).json({
      success: false,
      error: "Please wait 30 seconds before testing again."
    });
  }

  lastLynxProbeAt = now;

  const pageUrl =
    "https://lynxmetrics.com/en/live/ice-fishing";

  const startedAt = Date.now();

  try {
    const response = await fetch(pageUrl, {
      method: "GET",
      headers: {
        Accept: "text/html,application/xhtml+xml",
        "User-Agent": "Mozilla/5.0 IceFishingPredictor/4.1"
      },
      signal: AbortSignal.timeout(15000)
    });

    const html = await response.text();

    const cleanText = html
      .replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi, " ")
      .replace(/<style\b[^>]*>[\s\S]*?<\/style>/gi, " ")
      .replace(/<[^>]+>/g, " ")
      .replace(/\s+/g, " ")
      .replace(/&nbsp;/g, " ")
      .replace(/&amp;/g, "&")
      .trim();

    const titleMatch = html.match(
      /<title[^>]*>([\s\S]*?)<\/title>/i
    );

    const tableRows =
      html.match(/<tr\b[^>]*>[\s\S]*?<\/tr>/gi) || [];

    res.status(response.ok ? 200 : 502).json({
      success: response.ok,

      httpStatus: response.status,
      statusText: response.statusText,

      contentType:
        response.headers.get("content-type"),

      responseSizeBytes:
        Buffer.byteLength(html, "utf8"),

      elapsedMs:
        Date.now() - startedAt,

      title: titleMatch
        ? titleMatch[1].replace(/\s+/g, " ").trim()
        : null,

      checks: {
        latestRounds:
          cleanText.includes("Latest Ice Fishing rounds"),

        leaf1: cleanText.includes("Leaf 1"),
        leaf2: cleanText.includes("Leaf 2"),
        lilBlues: cleanText.includes("Lil Blues"),
        bigOranges: cleanText.includes("Big Oranges"),
        hugeReds: cleanText.includes("Huge Reds")
      },

      htmlTableRowCount: tableRows.length,

      visibleTextSample: cleanText.slice(0, 5000)
    });

  } catch (error) {
    res.status(502).json({
      success: false,
      error: error.message,
      elapsedMs: Date.now() - startedAt
    });
  }
});


// ==========================================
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
      : "casino_scores";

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

app.get("/api/lynx/history", requireDatabase, (req, res) => {
  res.json({
    success: true,
    count: 0,
    data: [],
    enabled: false
  });
});

app.get("/api/latest", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT *
      FROM game_rounds
      WHERE source='casino_scores'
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

    const source = "casino_scores";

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
    const source = "casino_scores";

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

    // Train once per latest CasinoScores round.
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
       WHERE baseline_source='casino_scores'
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

      WHERE baseline_source='casino_scores'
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

      WHERE source='casino_scores'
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

      startCasinoCollector();
    }

  } catch (e) {
    console.error(
      "Startup database error:",
      e.message
    );
  }

  app.listen(PORT, "0.0.0.0", () => {
    console.log(
      `IceFishingPredictor Native v4.1.0 listening on ${PORT}`
    );
  });
}

startServer();
