const express = require("express");
const { Pool } = require("pg");

const app = express();
const PORT = process.env.PORT || 3000;
const SOURCE_URL = "https://api-cs.casino.org/svc-evolution-game-events/api/icefishing?page=0&size=16&sort=data.settledAt,desc&duration=30&isMatched=false&wheelResults=LilBlues,BigOranges,HugeReds,Leaf1,Leaf2";
const POLL_MS = 15000;
const CATEGORIES = ["WHITE_LEAF", "GRAY_LEAF", "LIL_BLUES", "BIG_ORANGES", "HUGE_REDS"];

app.use(express.json({ limit: "2mb" }));
app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Ingest-Token");
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

const ALIASES = {
  WHITELEAF: "WHITE_LEAF", WHITE_LEAF: "WHITE_LEAF",
  GRAYLEAF: "GRAY_LEAF", GRAY_LEAF: "GRAY_LEAF",
  LILBLUES: "LIL_BLUES", LIL_BLUES: "LIL_BLUES",
  BIGORANGES: "BIG_ORANGES", BIG_ORANGES: "BIG_ORANGES",
  HUGEREDS: "HUGE_REDS", HUGE_REDS: "HUGE_REDS"
};

const pool = process.env.DATABASE_URL ? new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 5,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 10000
}) : null;

const collector = {
  running: false, lastPollAt: null, lastSuccessAt: null,
  lastFetched: 0, lastInserted: 0, lastDuplicates: 0, lastError: null
};

async function initializeDatabase() {
  if (!pool) {
    console.warn("DATABASE_URL is not configured");
    return;
  }

  await pool.query(`
    CREATE TABLE IF NOT EXISTS results (
      id BIGSERIAL PRIMARY KEY,
      result TEXT, category TEXT, source TEXT DEFAULT 'manual',
      confidence NUMERIC DEFAULT 0, created_at TIMESTAMPTZ DEFAULT NOW()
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
      baseline_round_id TEXT NOT NULL UNIQUE,
      baseline_category TEXT NOT NULL,
      baseline_settled_at TIMESTAMPTZ NOT NULL,
      predicted_category TEXT NOT NULL,
      sample_size INTEGER NOT NULL,
      transition_samples INTEGER NOT NULL,
      next_category_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
      status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'correct', 'wrong')),
      actual_round_id TEXT,
      actual_category TEXT,
      predicted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      evaluated_at TIMESTAMPTZ,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS prediction_records_status_idx
    ON prediction_records (status, predicted_at DESC)
  `);

  console.log("Database tables ready");
}

function requireDatabase(req, res, next) {
  if (!pool) return res.status(503).json({ success: false, error: "DATABASE_URL is not configured" });
  next();
}

function mapRecord(record) {
  const data = record && record.data;
  const wheel = data && data.result && data.result.wheelResult;
  if (!data || !wheel || data.status !== "Resolved") return null;

  const map = {
    Leaf1: "WHITE_LEAF", Leaf2: "GRAY_LEAF",
    LilBlues: "LIL_BLUES", BigOranges: "BIG_ORANGES", HugeReds: "HUGE_REDS"
  };
  const category = map[wheel.wheelSector];
  if (!category || !record.id || !data.settledAt || Number.isNaN(Date.parse(data.settledAt))) return null;

  return {
    sourceRoundId: String(record.id),
    category,
    outcome: String(wheel.wheelSector),
    multiplier: wheel.maxMultiplier == null ? null : Number(wheel.maxMultiplier),
    payout: record.totalAmount == null ? null : Number(record.totalAmount),
    bonus: wheel.type === "Bonus" || Boolean(wheel.isBonusMultiplierMatched),
    bonusType: wheel.type || null,
    bonusMultiplier: wheel.bonusMultiplier == null ? null : Number(wheel.bonusMultiplier),
    startedAt: data.startedAt || null,
    settledAt: new Date(data.settledAt).toISOString(),
    sourcePayload: record
  };
}

/* Score each pending prediction against the first subsequent CasinoScores round. */
async function resolvePendingPredictions(db = pool) {
  if (!db) return 0;
  const result = await db.query(`
    WITH first_results AS (
      SELECT p.id AS prediction_id,
             next_round.source_round_id AS actual_round_id,
             next_round.category AS actual_category
      FROM prediction_records p
      CROSS JOIN LATERAL (
        SELECT gr.source_round_id, gr.category
        FROM game_rounds gr
        WHERE gr.source = 'casino_scores'
          AND gr.settled_at > p.baseline_settled_at
        ORDER BY gr.settled_at ASC, gr.id ASC
        LIMIT 1
      ) next_round
      WHERE p.status = 'pending'
    )
    UPDATE prediction_records p
    SET actual_round_id = f.actual_round_id,
        actual_category = f.actual_category,
        status = CASE WHEN p.predicted_category = f.actual_category THEN 'correct' ELSE 'wrong' END,
        evaluated_at = NOW()
    FROM first_results f
    WHERE p.id = f.prediction_id
    RETURNING p.id
  `);
  if (result.rowCount) console.log(`Evaluated ${result.rowCount} prediction(s)`);
  return result.rowCount;
}

async function pollCasinoScores() {
  if (!pool) {
    collector.lastError = "DATABASE_URL is not configured";
    return;
  }
  collector.lastPollAt = new Date().toISOString();

  try {
    const response = await fetch(SOURCE_URL, {
      headers: { Accept: "application/json", "User-Agent": "IceFishingPredictor/2.0" },
      signal: AbortSignal.timeout(15000)
    });
    if (!response.ok) throw new Error(`CasinoScores API HTTP ${response.status}`);

    const payload = await response.json();
    if (!Array.isArray(payload)) throw new Error("Unexpected CasinoScores response");

    const rounds = payload.map(mapRecord).filter(Boolean);
    if (!rounds.length) throw new Error("No valid resolved rounds found");

    const client = await pool.connect();
    let inserted = 0;
    let duplicates = 0;

    try {
      await client.query("BEGIN");
      for (const r of rounds) {
        const saved = await client.query(`
          INSERT INTO game_rounds
            (source, source_round_id, category, outcome, multiplier, payout,
             bonus, bonus_type, bonus_multiplier, started_at, settled_at, source_payload)
          VALUES ('casino_scores', $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
          ON CONFLICT (source, source_round_id) DO NOTHING
          RETURNING id
        `, [
          r.sourceRoundId, r.category, r.outcome, r.multiplier, r.payout,
          r.bonus, r.bonusType, r.bonusMultiplier, r.startedAt, r.settledAt,
          JSON.stringify(r.sourcePayload)
        ]);
        if (saved.rowCount) inserted++;
        else duplicates++;
      }
      await resolvePendingPredictions(client);
      await client.query("COMMIT");
    } catch (e) {
      await client.query("ROLLBACK");
      throw e;
    } finally {
      client.release();
    }

    collector.lastSuccessAt = new Date().toISOString();
    collector.lastFetched = rounds.length;
    collector.lastInserted = inserted;
    collector.lastDuplicates = duplicates;
    collector.lastError = null;
    console.log(`Collector fetched=${rounds.length}, inserted=${inserted}, duplicates=${duplicates}`);
  } catch (e) {
    collector.lastError = e.message;
    console.error("Collector error:", e.message);
  }
}

function startCollector() {
  if (!pool || collector.running) return;
  collector.running = true;
  console.log(`Collector started; interval=${POLL_MS}ms`);
  pollCasinoScores();
  setInterval(pollCasinoScores, POLL_MS);
}

app.get("/", (req, res) => res.json({
  name: "IceFishingPredictor-Native",
  status: "running",
  version: "2.0.0",
  databaseConfigured: Boolean(pool),
  collectorStatus: collector.running ? "running" : "not_running"
}));

app.get("/health", async (req, res) => {
  let database = "not_configured";
  if (pool) {
    try { await pool.query("SELECT 1"); database = "connected"; }
    catch (_) { database = "disconnected"; }
  }
  res.json({
    success: true, server: "online", database,
    ingestionTokenConfigured: Boolean(process.env.INGEST_TOKEN),
    timestamp: new Date().toISOString()
  });
});

app.get("/api/collector/status", (req, res) => res.json({
  success: true, source: "casino_scores",
  endpoint: "https://api-cs.casino.org/svc-evolution-game-events/api/icefishing",
  intervalMs: POLL_MS, ...collector
}));

app.get("/api/rounds", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 1000);
    const result = await pool.query(
      "SELECT * FROM game_rounds ORDER BY settled_at DESC, id DESC LIMIT $1", [limit]
    );
    res.json({ success: true, count: result.rowCount, data: result.rows });
  } catch (e) {
    console.error("Round history:", e.message);
    res.status(500).json({ success: false, error: "Unable to fetch round history" });
  }
});

app.get("/api/latest", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query("SELECT * FROM results ORDER BY created_at DESC, id DESC LIMIT 1");
    res.json({ success: true, data: result.rows[0] || null });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to fetch latest result" });
  }
});

app.get("/api/results", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 500);
    const result = await pool.query("SELECT * FROM results ORDER BY created_at DESC, id DESC LIMIT $1", [limit]);
    res.json({ success: true, count: result.rowCount, data: result.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to fetch results history" });
  }
});

app.post("/api/results", requireDatabase, async (req, res) => {
  try {
    const category = String(req.body.category || req.body.result || "").trim().toUpperCase();
    if (!CATEGORIES.includes(category)) {
      return res.status(400).json({ success: false, error: "Invalid result category", allowed: CATEGORIES });
    }
    const source = String(req.body.source || "manual").slice(0, 50);
    const confidence = Math.min(Math.max(Number(req.body.confidence) || 0, 0), 100);
    const saved = await pool.query(
      "INSERT INTO results (result, category, source, confidence) VALUES ($1, $1, $2, $3) RETURNING *",
      [category, source, confidence]
    );
    res.status(201).json({ success: true, message: "Result saved successfully", data: saved.rows[0] });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to save result" });
  }
});

app.get("/api/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 500);
    const offset = Math.max(parseInt(req.query.offset, 10) || 0, 0);
    const result = await pool.query(`
      SELECT id, source_round_id, category, outcome, multiplier, bonus,
             bonus_multiplier, started_at, settled_at
      FROM game_rounds
      WHERE source = 'casino_scores'
      ORDER BY settled_at DESC, id DESC
      LIMIT $1 OFFSET $2
    `, [limit, offset]);
    res.json({ success: true, count: result.rowCount, limit, offset, data: result.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/* Existing transition-frequency prediction algorithm, now with persistent tracking. */
app.get("/api/prediction", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT source_round_id, category, settled_at
      FROM game_rounds
      WHERE source = 'casino_scores'
      ORDER BY settled_at DESC, id DESC
      LIMIT 200
    `);
    const rows = result.rows;
    const frequency = Object.fromEntries(CATEGORIES.map(c => [c, 0]));
    const transitions = Object.fromEntries(CATEGORIES.map(c => [
      c, Object.fromEntries(CATEGORIES.map(n => [n, 0]))
    ]));

    rows.forEach(r => { if (frequency[r.category] !== undefined) frequency[r.category]++; });
    for (let i = 0; i < rows.length - 1; i++) {
      const from = rows[i + 1].category;
      const to = rows[i].category;
      if (transitions[from] && transitions[from][to] !== undefined) transitions[from][to]++;
    }

    const latestRow = rows[0] || null;
    const latest = latestRow ? latestRow.category : null;
    const nextCounts = latest ? transitions[latest] : null;
    const samples = nextCounts ? Object.values(nextCounts).reduce((a, b) => a + b, 0) : 0;
    const ranked = nextCounts ? Object.entries(nextCounts).sort((a, b) => b[1] - a[1]) : [];
    const enoughData = rows.length >= 50 && samples >= 10;
    const suggestion = enoughData && ranked[0] && ranked[0][1] > 0 ? ranked[0][0] : null;

    let tracking = null;
    if (suggestion && latestRow && latestRow.source_round_id && latestRow.settled_at) {
      const saved = await pool.query(`
        INSERT INTO prediction_records
          (baseline_round_id, baseline_category, baseline_settled_at,
           predicted_category, sample_size, transition_samples, next_category_counts)
        VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
        ON CONFLICT (baseline_round_id) DO NOTHING
        RETURNING *
      `, [
        latestRow.source_round_id, latestRow.category, latestRow.settled_at,
        suggestion, rows.length, samples, JSON.stringify(nextCounts)
      ]);

      let tracked = saved.rows[0];
      if (!tracked) {
        const existing = await pool.query(
          "SELECT * FROM prediction_records WHERE baseline_round_id = $1",
          [latestRow.source_round_id]
        );
        tracked = existing.rows[0] || null;
      }
      if (tracked) tracking = {
        id: tracked.id,
        status: tracked.status,
        predictedCategory: tracked.predicted_category,
        actualCategory: tracked.actual_category,
        baselineRoundId: tracked.baseline_round_id
      };
    }

    res.json({
      success: true,
      sampleSize: rows.length,
      latestCategory: latest,
      categoryFrequency: frequency,
      transitionSamples: samples,
      nextCategoryCounts: nextCounts,
      suggestion,
      signal: enoughData ? "experimental" : "insufficient_data",
      tracking,
      note: "Historical statistical indicator only. No outcome is guaranteed."
    });
  } catch (e) {
    console.error("Prediction error:", e.message);
    res.status(500).json({ success: false, error: e.message });
  }
});

app.get("/api/prediction/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 500);
    const offset = Math.max(parseInt(req.query.offset, 10) || 0, 0);
    const result = await pool.query(`
      SELECT * FROM prediction_records
      ORDER BY predicted_at DESC, id DESC
      LIMIT $1 OFFSET $2
    `, [limit, offset]);
    res.json({ success: true, count: result.rowCount, limit, offset, data: result.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to fetch prediction history" });
  }
});

app.get("/api/prediction/stats", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT COUNT(*) AS total,
        COUNT(*) FILTER (WHERE status = 'correct') AS correct,
        COUNT(*) FILTER (WHERE status = 'wrong') AS wrong,
        COUNT(*) FILTER (WHERE status = 'pending') AS pending
      FROM prediction_records
    `);
    const row = result.rows[0];
    const total = Number(row.total);
    const correct = Number(row.correct);
    const wrong = Number(row.wrong);
    const pending = Number(row.pending);
    const evaluated = correct + wrong;
    res.json({
      success: true, total, correct, wrong, pending, evaluated,
      accuracy: evaluated ? Number(((correct / evaluated) * 100).toFixed(2)) : null
    });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to calculate prediction statistics" });
  }
});

app.get("/api/stats", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT COUNT(*) AS total_results,
        COUNT(*) FILTER (WHERE category = 'WHITE_LEAF') AS white_leaf,
        COUNT(*) FILTER (WHERE category = 'GRAY_LEAF') AS gray_leaf,
        COUNT(*) FILTER (WHERE category = 'LIL_BLUES') AS lil_blues,
        COUNT(*) FILTER (WHERE category = 'BIG_ORANGES') AS big_oranges,
        COUNT(*) FILTER (WHERE category = 'HUGE_REDS') AS huge_reds
      FROM game_rounds WHERE source = 'casino_scores'
    `);
    res.json({ success: true, statistics: result.rows[0], source: "casino_scores" });
  } catch (e) {
    console.error("Statistics error:", e.message);
    res.status(500).json({ success: false, error: "Unable to calculate statistics" });
  }
});

/* Keep the existing authenticated manual-ingestion endpoint. */
app.post("/api/ingest/gamblingcounting", requireDatabase, async (req, res) => {
  const expectedToken = process.env.INGEST_TOKEN;
  const suppliedToken = req.get("X-Ingest-Token") ||
    (req.get("Authorization") || "").replace(/^Bearer\s+/i, "");
  if (!expectedToken || suppliedToken !== expectedToken) {
    return res.status(401).json({ success: false, error: "Ingestion token is missing or invalid" });
  }

  const records = Array.isArray(req.body) ? req.body :
    Array.isArray(req.body.data) ? req.body.data : [req.body.data || req.body];
  if (records.length < 1 || records.length > 1000) {
    return res.status(400).json({ success: false, error: "Submit between 1 and 1000 round records" });
  }

  const normalized = records.map(input => {
    if (!input || typeof input !== "object" || Array.isArray(input)) return null;
    const raw = String(input.category || input.outcome || input.segment || "")
      .trim().toUpperCase().replace(/[^A-Z_]/g, "");
    const category = ALIASES[raw];
    const sourceRoundId = String(input.roundId || input.round_id || input.id || "").trim();
    const settledValue = input.settledAt || input.settled_at || input.timestamp || input.createdAt;
    const date = new Date(settledValue);
    if (!category || !sourceRoundId || !settledValue || Number.isNaN(date.getTime())) return null;

    const num = value => {
      if (value === undefined || value === null || value === "") return null;
      const n = Number(value);
      return Number.isFinite(n) ? n : null;
    };
    return {
      sourceRoundId, category,
      outcome: String(input.outcome || input.segment || category).slice(0, 100),
      multiplier: num(input.multiplier), payout: num(input.payout),
      bonus: Boolean(input.bonus),
      bonusType: input.bonusType || input.bonus_type || null,
      bonusMultiplier: num(input.bonusMultiplier ?? input.bonus_multiplier),
      startedAt: input.startedAt || input.started_at || null,
      settledAt: date.toISOString(), sourcePayload: input
    };
  });

  if (normalized.some(r => !r)) {
    return res.status(400).json({
      success: false,
      error: "Invalid record: stable round ID, supported category and valid settledAt are required"
    });
  }

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    let inserted = 0;
    let duplicates = 0;
    for (const r of normalized) {
      const saved = await client.query(`
        INSERT INTO game_rounds
          (source, source_round_id, category, outcome, multiplier, payout,
           bonus, bonus_type, bonus_multiplier, started_at, settled_at, source_payload)
        VALUES ('manual_ingest', $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
        ON CONFLICT (source, source_round_id) DO NOTHING
        RETURNING id
      `, [
        r.sourceRoundId, r.category, r.outcome, r.multiplier, r.payout,
        r.bonus, r.bonusType, r.bonusMultiplier, r.startedAt, r.settledAt,
        JSON.stringify(r.sourcePayload)
      ]);
      if (saved.rowCount) inserted++;
      else duplicates++;
    }
    await client.query("COMMIT");
    res.json({ success: true, received: records.length, inserted, duplicates });
  } catch (e) {
    await client.query("ROLLBACK");
    console.error("Ingestion error:", e.message);
    res.status(500).json({ success: false, error: "Unable to save records" });
  } finally {
    client.release();
  }
});

app.use((req, res) => res.status(404).json({ success: false, error: "API endpoint not found" }));

async function startServer() {
  try {
    await initializeDatabase();
    if (pool) {
      await resolvePendingPredictions(pool);
      startCollector();
    }
  } catch (e) {
    console.error("Database initialization warning:", e.message);
  }

  app.listen(PORT, "0.0.0.0", () => {
    console.log(`IceFishingPredictor server listening on port ${PORT}`);
  });
}

startServer();
