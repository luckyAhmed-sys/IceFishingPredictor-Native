const express = require("express");
const { Pool } = require("pg");

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json({ limit: "2mb" }));

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Ingest-Token");
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

const CATEGORY_ALIASES = {
  WHITELEAF: "WHITE_LEAF",
  WHITE_LEAF: "WHITE_LEAF",
  GRAYLEAF: "GRAY_LEAF",
  GRAY_LEAF: "GRAY_LEAF",
  LILBLUES: "LIL_BLUES",
  LIL_BLUES: "LIL_BLUES",
  BIGORANGES: "BIG_ORANGES",
  BIG_ORANGES: "BIG_ORANGES",
  HUGEREDS: "HUGE_REDS",
  HUGE_REDS: "HUGE_REDS"
};

const pool = process.env.DATABASE_URL
  ? new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: { rejectUnauthorized: false },
      max: 5,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 10000
    })
  : null;

async function initializeDatabase() {
  if (!pool) {
    console.warn("DATABASE_URL is not configured");
    return;
  }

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

  console.log("PostgreSQL tables are ready");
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

function normalizeRound(input) {
  if (!input || typeof input !== "object" || Array.isArray(input)) return null;

  const rawCategory = String(
    input.category || input.outcome || input.segment || ""
  ).trim().toUpperCase().replace(/[^A-Z_]/g, "");

  const category = CATEGORY_ALIASES[rawCategory];

  const sourceRoundId = String(
    input.roundId || input.round_id || input.id || ""
  ).trim();

  const settledValue =
    input.settledAt || input.settled_at || input.timestamp || input.createdAt;

  if (!category || !sourceRoundId || !settledValue) return null;

  const settledDate = new Date(settledValue);
  if (Number.isNaN(settledDate.getTime())) return null;

  const toNumberOrNull = (value) => {
    if (value === undefined || value === null || value === "") return null;
    const number = Number(value);
    return Number.isFinite(number) ? number : null;
  };

  return {
    sourceRoundId,
    category,
    outcome: String(input.outcome || input.segment || category).slice(0, 100),
    multiplier: toNumberOrNull(input.multiplier),
    payout: toNumberOrNull(input.payout),
    bonus: Boolean(input.bonus),
    bonusType: input.bonusType || input.bonus_type
      ? String(input.bonusType || input.bonus_type).slice(0, 100)
      : null,
    bonusMultiplier: toNumberOrNull(
      input.bonusMultiplier ?? input.bonus_multiplier
    ),
    startedAt: input.startedAt || input.started_at || null,
    settledAt: settledDate.toISOString(),
    sourcePayload: input
  };
}

app.get("/", (req, res) => {
  res.json({
    name: "IceFishingPredictor-Native",
    status: "running",
    version: "1.1.0",
    databaseConfigured: Boolean(pool),
    collectorStatus: "awaiting_verified_gamblingcounting_feed",
    message: "Server is online. No unverified website scraping is running."
  });
});

app.get("/health", async (req, res) => {
  let database = "not_configured";

  if (pool) {
    try {
      await pool.query("SELECT 1");
      database = "connected";
    } catch (error) {
      database = "disconnected";
    }
  }

  res.json({
    success: true,
    server: "online",
    database,
    ingestionTokenConfigured: Boolean(process.env.INGEST_TOKEN),
    timestamp: new Date().toISOString()
  });
});

// Secure GamblingCounting data receiver
app.post("/api/ingest/gamblingcounting", requireDatabase, async (req, res) => {
  const expectedToken = process.env.INGEST_TOKEN;

  const suppliedToken =
    req.get("X-Ingest-Token") ||
    (req.get("Authorization") || "").replace(/^Bearer\s+/i, "");

  if (!expectedToken || suppliedToken !== expectedToken) {
    return res.status(401).json({
      success: false,
      error: "Ingestion token is missing or invalid"
    });
  }

  const records = Array.isArray(req.body)
    ? req.body
    : Array.isArray(req.body.data)
      ? req.body.data
      : [req.body.data || req.body];

  if (records.length < 1 || records.length > 1000) {
    return res.status(400).json({
      success: false,
      error: "Submit between 1 and 1000 round records"
    });
  }

  const normalized = records.map(normalizeRound);

  if (normalized.some((round) => !round)) {
    return res.status(400).json({
      success: false,
      error: "Invalid record. Each record needs a stable round ID, supported category and valid settledAt timestamp."
    });
  }

  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    let inserted = 0;
    let duplicates = 0;

    for (const round of normalized) {
      const result = await client.query(
        `INSERT INTO game_rounds
          (source, source_round_id, category, outcome, multiplier, payout,
           bonus, bonus_type, bonus_multiplier, started_at, settled_at,
           source_payload)
         VALUES
          ('gamblingcounting', $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
         ON CONFLICT (source, source_round_id) DO NOTHING
         RETURNING id`,
        [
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
          JSON.stringify(round.sourcePayload)
        ]
      );

      if (result.rowCount) inserted++;
      else duplicates++;
    }

    await client.query("COMMIT");

    return res.json({
      success: true,
      received: records.length,
      inserted,
      duplicates
    });

  } catch (error) {
    await client.query("ROLLBACK");

    console.error("Ingestion error:", error.message);

    return res.status(500).json({
      success: false,
      error: "Unable to save incoming round records"
    });

  } finally {
    client.release();
  }
});

// Round history
app.get("/api/rounds", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(
      Math.max(parseInt(req.query.limit, 10) || 50, 1),
      1000
    );

    const result = await pool.query(
      `SELECT * FROM game_rounds
       ORDER BY settled_at DESC, id DESC
       LIMIT $1`,
      [limit]
    );

    res.json({
      success: true,
      count: result.rowCount,
      data: result.rows
    });

  } catch (error) {
    console.error("Round history error:", error.message);

    res.status(500).json({
      success: false,
      error: "Unable to fetch round history"
    });
  }
});

// Legacy latest result endpoint
app.get("/api/latest", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(
      "SELECT * FROM results ORDER BY created_at DESC, id DESC LIMIT 1"
    );

    res.json({
      success: true,
      data: result.rows[0] || null
    });

  } catch (error) {
    console.error("Latest result error:", error.message);

    res.status(500).json({
      success: false,
      error: "Unable to fetch latest result"
    });
  }
});

// Legacy results history
app.get("/api/results", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(
      Math.max(parseInt(req.query.limit, 10) || 50, 1),
      500
    );

    const result = await pool.query(
      `SELECT * FROM results
       ORDER BY created_at DESC, id DESC
       LIMIT $1`,
      [limit]
    );

    res.json({
      success: true,
      count: result.rowCount,
      data: result.rows
    });

  } catch (error) {
    console.error("Results history error:", error.message);

    res.status(500).json({
      success: false,
      error: "Unable to fetch results history"
    });
  }
});

// Legacy result saving
app.post("/api/results", requireDatabase, async (req, res) => {
  try {
    const category = String(
      req.body.category || req.body.result || ""
    ).trim().toUpperCase();

    if (!Object.values(CATEGORY_ALIASES).includes(category)) {
      return res.status(400).json({
        success: false,
        error: "Invalid result category",
        allowed: [...new Set(Object.values(CATEGORY_ALIASES))]
      });
    }

    const source = String(req.body.source || "manual").slice(0, 50);

    const confidence = Math.min(
      Math.max(Number(req.body.confidence) || 0, 0),
      100
    );

    const saved = await pool.query(
      `INSERT INTO results (result, category, source, confidence)
       VALUES ($1, $1, $2, $3)
       RETURNING *`,
      [category, source, confidence]
    );

    res.status(201).json({
      success: true,
      message: "Result saved successfully",
      data: saved.rows[0]
    });

  } catch (error) {
    console.error("Save result error:", error.message);

    res.status(500).json({
      success: false,
      error: "Unable to save result"
    });
  }
});

// Statistics from collected game rounds
app.get("/api/stats", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT
        COUNT(*) AS total_results,
        COUNT(*) FILTER (WHERE category = 'WHITE_LEAF') AS white_leaf,
        COUNT(*) FILTER (WHERE category = 'GRAY_LEAF') AS gray_leaf,
        COUNT(*) FILTER (WHERE category = 'LIL_BLUES') AS lil_blues,
        COUNT(*) FILTER (WHERE category = 'BIG_ORANGES') AS big_oranges,
        COUNT(*) FILTER (WHERE category = 'HUGE_REDS') AS huge_reds
      FROM game_rounds
    `);

    res.json({
      success: true,
      statistics: result.rows[0],
      source: "gamblingcounting"
    });

  } catch (error) {
    console.error("Statistics error:", error.message);

    res.status(500).json({
      success: false,
      error: "Unable to calculate statistics"
    });
  }
});

app.use((req, res) => {
  res.status(404).json({
    success: false,
    error: "API endpoint not found"
  });
});

async function startServer() {
  try {
    await initializeDatabase();
  } catch (error) {
    console.error("Database initialization warning:", error.message);
  }

  app.listen(PORT, "0.0.0.0", () => {
    console.log(`IceFishingPredictor server listening on port ${PORT}`);
  });
}

startServer();
