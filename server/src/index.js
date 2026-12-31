const express = require("express");
const { Pool } = require("pg");

const app = express();
const PORT = Number(process.env.PORT || 3000);
const CASINO_URL = "https://api-cs.casino.org/svc-evolution-game-events/api/icefishing?page=0&size=16&sort=data.settledAt,desc&duration=30&isMatched=false&wheelResults=LilBlues,BigOranges,HugeReds,Leaf1,Leaf2";
const CASINO_POLL_MS = 15000;
const LYNX_BASE = "https://api.lynxmetrics.com/v1/ice-fishing";
const LYNX_KEY = process.env.LYNX_API_KEY || "";
const LYNX_RECONNECT_MS = 3000;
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
  WHITELEAF: "WHITE_LEAF", WHITE_LEAF: "WHITE_LEAF", LEAF1: "WHITE_LEAF",
  GRAYLEAF: "GRAY_LEAF", GRAY_LEAF: "GRAY_LEAF", LEAF2: "GRAY_LEAF",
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

const casinoCollector = {
  running: false, lastPollAt: null, lastSuccessAt: null,
  lastFetched: 0, lastInserted: 0, lastDuplicates: 0, lastError: null
};
const lynxCollector = {
  configured: Boolean(LYNX_KEY), running: false, connected: false,
  startedAt: null, lastEventAt: null, lastRoundAt: null,
  lastRoundId: null, lastCategory: null, events: 0,
  lastInserted: 0, lastDuplicates: 0, reconnects: 0, lastError: null
};

function normalizeCategory(value) {
  const raw = String(value || "").trim().toUpperCase().replace(/[^A-Z0-9]/g, "");
  return ALIASES[raw] || null;
}

function mapCasinoRecord(record) {
  const data = record && record.data;
  const wheel = data && data.result && data.result.wheelResult;
  if (!data || !wheel || data.status !== "Resolved") return null;
  const category = normalizeCategory(wheel.wheelSector);
  if (!category || !record.id || !data.settledAt || Number.isNaN(Date.parse(data.settledAt))) return null;
  return {
    source: "casino_scores",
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

function mapLynxRound(input) {
  const round = input && input.data && input.data.id ? input.data : input;
  if (!round || !round.id) return null;
  const category = normalizeCategory(
    round.outcome || round.segment || (round.data && round.data.segment)
  );
  const settled = round.settledAt || round.settled_at;
  if (!category || !settled || Number.isNaN(Date.parse(settled))) return null;
  const detail = round.data || {};
  const bonusResult = round.bonusResult || round.bonus_result || detail.bonusResult || detail.bonus_result || {};
  const bonusType = round.bonusType || round.bonus_type || bonusResult.type || detail.bonusType || detail.bonus_type || null;
  const bonusValue = round.bonus ?? round.isBonus ?? round.is_bonus ?? detail.bonus ?? detail.isBonus ?? detail.is_bonus;
  const bonusMultiplier = round.bonusMultiplier ?? round.bonus_multiplier ?? bonusResult.multiplier ?? detail.bonusMultiplier ?? detail.bonus_multiplier ?? null;
  return {
    source: "lynx_metrics",
    sourceRoundId: String(round.id),
    category,
    outcome: String(round.outcome || round.segment || detail.segment || category),
    multiplier: round.wheelMultiplier ?? round.wheel_multiplier ?? round.multiplier ?? detail.wheelMultiplier ?? detail.wheel_multiplier ?? detail.multiplier ?? null,
    payout: round.payout ?? detail.payout ?? null,
    bonus: bonusValue == null ? Boolean(bonusType || bonusMultiplier != null) : Boolean(bonusValue),
    bonusType,
    bonusMultiplier,
    startedAt: round.startedAt || round.started_at || null,
    settledAt: new Date(settled).toISOString(),
    sourcePayload: input
  };
}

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
  await pool.query(`CREATE INDEX IF NOT EXISTS game_rounds_settled_at_idx ON game_rounds (settled_at DESC)`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS prediction_records (
      id BIGSERIAL PRIMARY KEY,
      baseline_round_id TEXT NOT NULL,
      baseline_source TEXT NOT NULL DEFAULT 'casino_scores',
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
  await pool.query(`ALTER TABLE prediction_records ADD COLUMN IF NOT EXISTS baseline_source TEXT NOT NULL DEFAULT 'casino_scores'`);
  await pool.query(`ALTER TABLE prediction_records DROP CONSTRAINT IF EXISTS prediction_records_baseline_round_id_key`);
  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS prediction_records_source_round_idx
    ON prediction_records (baseline_source, baseline_round_id)
  `);
  await pool.query(`CREATE INDEX IF NOT EXISTS prediction_records_status_idx ON prediction_records (status, predicted_at DESC)`);
  console.log("Database tables and compatibility migrations ready");
}

function requireDatabase(req, res, next) {
  if (!pool) return res.status(503).json({ success: false, error: "DATABASE_URL is not configured" });
  next();
}

async function saveRound(round) {
  if (!pool || !round) return { inserted: false, duplicate: false };
  const result = await pool.query(`
    INSERT INTO game_rounds
      (source, source_round_id, category, outcome, multiplier, payout, bonus,
       bonus_type, bonus_multiplier, started_at, settled_at, source_payload)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)
    ON CONFLICT (source, source_round_id) DO NOTHING
    RETURNING id
  `, [
    round.source, round.sourceRoundId, round.category, round.outcome,
    round.multiplier, round.payout, round.bonus, round.bonusType,
    round.bonusMultiplier, round.startedAt, round.settledAt,
    JSON.stringify(round.sourcePayload || {})
  ]);
  if (result.rowCount) {
    await resolvePendingPredictions(pool, round.source);
    return { inserted: true, duplicate: false };
  }
  return { inserted: false, duplicate: true };
}

async function resolvePendingPredictions(db = pool, source = null) {
  if (!db) return 0;
  const result = await db.query(`
    WITH first_results AS (
      SELECT p.id AS prediction_id, nxt.source_round_id AS actual_round_id,
             nxt.category AS actual_category
      FROM prediction_records p
      CROSS JOIN LATERAL (
        SELECT gr.source_round_id, gr.category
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
    SET actual_round_id = f.actual_round_id,
        actual_category = f.actual_category,
        status = CASE WHEN p.predicted_category = f.actual_category THEN 'correct' ELSE 'wrong' END,
        evaluated_at = NOW()
    FROM first_results f
    WHERE p.id = f.prediction_id
    RETURNING p.id
  `, [source]);
  if (result.rowCount) console.log(`Evaluated ${result.rowCount} prediction(s)`);
  return result.rowCount;
}

/* CasinoScores remains as a secondary/fallback collector. */
async function pollCasinoScores() {
  if (!pool) return;
  casinoCollector.lastPollAt = new Date().toISOString();
  try {
    const response = await fetch(CASINO_URL, {
      headers: { Accept: "application/json", "User-Agent": "IceFishingPredictor/3.0" },
      signal: AbortSignal.timeout(15000)
    });
    if (!response.ok) throw new Error(`CasinoScores API HTTP ${response.status}`);
    const payload = await response.json();
    if (!Array.isArray(payload)) throw new Error("Unexpected CasinoScores response");
    const rounds = payload.map(mapCasinoRecord).filter(Boolean);
    let inserted = 0, duplicates = 0;
    for (const round of rounds) {
      const saved = await saveRound(round);
      if (saved.inserted) inserted++;
      if (saved.duplicate) duplicates++;
    }
    casinoCollector.lastSuccessAt = new Date().toISOString();
    casinoCollector.lastFetched = rounds.length;
    casinoCollector.lastInserted = inserted;
    casinoCollector.lastDuplicates = duplicates;
    casinoCollector.lastError = null;
  } catch (e) {
    casinoCollector.lastError = e.message;
    console.error("CasinoScores collector:", e.message);
  }
}
function startCasinoCollector() {
  if (!pool || casinoCollector.running) return;
  casinoCollector.running = true;
  pollCasinoScores();
  setInterval(pollCasinoScores, CASINO_POLL_MS);
}

async function fetchLynxResultsAfter(lastId) {
  if (!LYNX_KEY || !lastId) return;
  const url = new URL(`${LYNX_BASE}/results`);
  url.searchParams.set("after", lastId);
  const response = await fetch(url, {
    headers: { "x-api-key": LYNX_KEY, Accept: "application/json" },
    signal: AbortSignal.timeout(15000)
  });
  if (!response.ok) throw new Error(`Lynx recovery HTTP ${response.status}`);
  const payload = await response.json();
  const items = Array.isArray(payload) ? payload :
    Array.isArray(payload.data) ? payload.data :
    Array.isArray(payload.results) ? payload.results : [];
  let inserted = 0;
  for (const item of items) {
    const mapped = mapLynxRound(item);
    if (mapped && (await saveRound(mapped)).inserted) inserted++;
  }
  return inserted;
}

async function processLynxPayload(payload) {
  const mapped = mapLynxRound(payload);
  if (!mapped) {
    console.warn("Lynx event ignored: unsupported or incomplete round");
    return;
  }
  const saved = await saveRound(mapped);
  lynxCollector.lastRoundId = mapped.sourceRoundId;
  lynxCollector.lastCategory = mapped.category;
  lynxCollector.lastRoundAt = mapped.settledAt;
  if (saved.inserted) lynxCollector.lastInserted++;
  if (saved.duplicate) lynxCollector.lastDuplicates++;
}

async function listenLynxMetrics() {
  while (lynxCollector.running) {
    let shouldReconnect = true;
    try {
      const response = await fetch(`${LYNX_BASE}/stream`, {
        headers: {
          "x-api-key": LYNX_KEY,
          Accept: "text/event-stream",
          "Cache-Control": "no-cache"
        }
      });
      if (!response.ok) throw new Error(`Lynx stream HTTP ${response.status}`);
      if (!response.body) throw new Error("Lynx stream returned no response body");

      lynxCollector.connected = true;
      lynxCollector.lastError = null;
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      let closeStream = false;

      while (lynxCollector.running && !closeStream) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        buffer = buffer.replace(/\r\n/g, "\n");

        let separator;
        while ((separator = buffer.indexOf("\n\n")) !== -1) {
          const block = buffer.slice(0, separator);
          buffer = buffer.slice(separator + 2);
          let eventName = "message";
          const dataLines = [];
          for (const line of block.split("\n")) {
            if (line.startsWith("event:")) eventName = line.slice(6).trim();
            else if (line.startsWith("data:")) dataLines.push(line.slice(5).trim());
          }
          if (!dataLines.length) continue;
          let payload;
          try { payload = JSON.parse(dataLines.join("\n")); }
          catch (_) { console.warn("Ignored malformed Lynx SSE JSON"); continue; }

          lynxCollector.events++;
          lynxCollector.lastEventAt = new Date().toISOString();

          if (eventName === "ready") {
            if (Array.isArray(payload.missed)) {
              for (const item of payload.missed) await processLynxPayload(item);
            } else if (payload.too_many_missed) {
              console.warn("Lynx stream reports too_many_missed; history recovery will be attempted");
              if (lynxCollector.lastRoundId) {
                try { await fetchLynxResultsAfter(lynxCollector.lastRoundId); }
                catch (e) { lynxCollector.lastError = e.message; }
              }
            }
            if (payload.data) await processLynxPayload(payload.data);
          } else if (eventName === "round" || eventName === "message") {
            await processLynxPayload(payload);
          } else if (eventName === "closed") {
            closeStream = true;
            shouldReconnect = true;
            break;
          }
        }
      }
      try { await reader.cancel(); } catch (_) {}
      lynxCollector.connected = false;
    } catch (e) {
      lynxCollector.connected = false;
      lynxCollector.lastError = e.message;
      console.error("LynxMetrics stream:", e.message);
    }
    if (lynxCollector.running && shouldReconnect) {
      lynxCollector.reconnects++;
      await new Promise(resolve => setTimeout(resolve, LYNX_RECONNECT_MS));
    }
  }
}

function startLynxCollector() {
  if (!pool || !LYNX_KEY || lynxCollector.running) return;
  lynxCollector.running = true;
  lynxCollector.startedAt = new Date().toISOString();
  console.log("LynxMetrics SSE collector starting");
  listenLynxMetrics();
}

app.get("/", (req, res) => res.json({
  name: "IceFishingPredictor-Native",
  status: "running",
  version: "3.1.0",
  databaseConfigured: Boolean(pool),
  lynxConfigured: Boolean(LYNX_KEY),
  lynxCollector: lynxCollector.running ? "running" : "not_running"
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
    lynxApiKeyConfigured: Boolean(LYNX_KEY),
    timestamp: new Date().toISOString()
  });
});

app.get("/api/collector/status", (req, res) => res.json({
  success: true, source: "lynxmetrics", endpoint: `${LYNX_BASE}/stream`,
  intervalMs: 0, apiKeyConfigured: Boolean(LYNX_KEY),
  configured: Boolean(pool && LYNX_KEY), ...lynxCollector
}));
app.get("/api/lynx/status", (req, res) => res.json({
  success: true, source: "lynx_metrics_sse", endpoint: `${LYNX_BASE}/stream`,
  ...lynxCollector
}));

app.get("/api/rounds", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 1000);
    const source = req.query.source ? String(req.query.source) : null;
    const result = await pool.query(`
      SELECT * FROM game_rounds
      WHERE ($2::text IS NULL OR source = $2)
      ORDER BY settled_at DESC, id DESC LIMIT $1
    `, [limit, source]);
    res.json({ success: true, count: result.rowCount, data: result.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to fetch round history" });
  }
});
app.get("/api/lynx/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 500);
    const result = await pool.query(`
      SELECT source_round_id, category, outcome, multiplier, payout, bonus,
             bonus_type, bonus_multiplier, started_at, settled_at
      FROM game_rounds WHERE source = 'lynx_metrics'
      ORDER BY settled_at DESC, id DESC LIMIT $1
    `, [limit]);
    res.json({ success: true, count: result.rowCount, data: result.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to fetch Lynx history" });
  }
});
app.get("/api/latest", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT * FROM game_rounds ORDER BY settled_at DESC, id DESC LIMIT 1
    `);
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
    const category = normalizeCategory(req.body.category || req.body.result);
    if (!category) return res.status(400).json({ success: false, error: "Invalid result category", allowed: CATEGORIES });
    const source = String(req.body.source || "manual").slice(0, 50);
    const confidence = Math.min(Math.max(Number(req.body.confidence) || 0, 0), 100);
    const saved = await pool.query(
      "INSERT INTO results (result, category, source, confidence) VALUES ($1,$1,$2,$3) RETURNING *",
      [category, source, confidence]
    );
    res.status(201).json({ success: true, data: saved.rows[0] });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to save result" });
  }
});
app.get("/api/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 500);
    const source = req.query.source || "lynx_metrics";
    const result = await pool.query(`
      SELECT source_round_id, category, outcome, multiplier, bonus,
             bonus_multiplier, started_at, settled_at
      FROM game_rounds WHERE source = $1
      ORDER BY settled_at DESC, id DESC LIMIT $2
    `, [source, limit]);
    res.json({ success: true, count: result.rowCount, data: result.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to fetch history" });
  }
});

app.get("/api/prediction", requireDatabase, async (req, res) => {
  try {
    // LynxMetrics is the sole live source. Never silently fall back to CasinoScores.
    const result = await pool.query(`
      SELECT source_round_id, category, settled_at, bonus, bonus_type, bonus_multiplier, payout
      FROM game_rounds WHERE source = 'lynx_metrics'
      ORDER BY settled_at DESC, id DESC LIMIT 500
    `);
    const rows = result.rows;
    const frequency = Object.fromEntries(CATEGORIES.map(c => [c, 0]));
    const transitions = Object.fromEntries(CATEGORIES.map(c => [
      c, Object.fromEntries(CATEGORIES.map(n => [n, 0]))
    ]));
    rows.forEach(r => { if (frequency[r.category] !== undefined) frequency[r.category]++; });
    for (let i = 0; i < rows.length - 1; i++) {
      const from = rows[i + 1].category, to = rows[i].category;
      if (transitions[from] && transitions[from][to] !== undefined) transitions[from][to]++;
    }

    const latest = rows[0] || null;
    const nextCounts = latest ? transitions[latest.category] : null;
    const transitionSamples = nextCounts ? Object.values(nextCounts).reduce((a, b) => a + b, 0) : 0;
    const totalSamples = rows.length;
    const ranked = nextCounts ? Object.entries(nextCounts).sort((a, b) => b[1] - a[1]) : [];
    const enough = totalSamples >= 50 && transitionSamples >= 10;
    const suggestion = enough && ranked[0] && ranked[0][1] > 0 ? ranked[0][0] : null;

    // Show a separate estimate for every category, including rare categories.
    const categorySignals = CATEGORIES.map(category => {
      const hits = nextCounts ? Number(nextCounts[category] || 0) : 0;
      const probability = transitionSamples ? hits / transitionSamples : null;
      const baseRate = totalSamples ? frequency[category] / totalSamples : null;
      let signal = "INSUFFICIENT_DATA";
      if (transitionSamples >= 20 && hits >= 3) signal = "TRACKING";
      else if (transitionSamples >= 10) signal = "LOW_CONFIDENCE";
      return {
        category,
        probability: probability == null ? null : Number((probability * 100).toFixed(2)),
        historicalRate: baseRate == null ? null : Number((baseRate * 100).toFixed(2)),
        transitionHits: hits,
        transitionSamples,
        signal
      };
    });

    // Bonus is an attribute of a round, not a sixth category.
    const bonusCount = rows.filter(r => r.bonus === true).length;
    const bonusRate = totalSamples ? bonusCount / totalSamples : null;
    let conditionalBonusCount = 0, conditionalBonusSamples = 0;
    if (latest) {
      for (let i = 0; i < rows.length - 1; i++) {
        if (rows[i + 1].category === latest.category) {
          conditionalBonusSamples++;
          if (rows[i].bonus === true) conditionalBonusCount++;
        }
      }
    }
    const conditionalBonusRate = conditionalBonusSamples ? conditionalBonusCount / conditionalBonusSamples : null;
    const bonusPrediction = {
      probability: conditionalBonusRate == null ? (bonusRate == null ? null : Number((bonusRate * 100).toFixed(2))) : Number((conditionalBonusRate * 100).toFixed(2)),
      historicalRate: bonusRate == null ? null : Number((bonusRate * 100).toFixed(2)),
      bonusRounds: bonusCount,
      sampleSize: totalSamples,
      conditionalSamples: conditionalBonusSamples,
      signal: conditionalBonusSamples >= 20 ? "TRACKING" : conditionalBonusSamples >= 10 ? "LOW_CONFIDENCE" : "INSUFFICIENT_DATA"
    };

    // Preserve the original single-suggestion tracking contract for APK compatibility.
    let tracking = null;
    if (suggestion && latest) {
      const saved = await pool.query(`
        INSERT INTO prediction_records
          (baseline_round_id, baseline_source, baseline_category, baseline_settled_at,
           predicted_category, sample_size, transition_samples, next_category_counts)
        VALUES ($1,'lynx_metrics',$2,$3,$4,$5,$6,$7::jsonb)
        ON CONFLICT (baseline_source, baseline_round_id) DO NOTHING
        RETURNING *
      `, [latest.source_round_id, latest.category, latest.settled_at,
          suggestion, rows.length, transitionSamples, JSON.stringify(nextCounts)]);
      let record = saved.rows[0];
      if (!record) {
        const existing = await pool.query(
          "SELECT * FROM prediction_records WHERE baseline_source='lynx_metrics' AND baseline_round_id=$1",
          [latest.source_round_id]
        );
        record = existing.rows[0] || null;
      }
      if (record) tracking = {
        id: record.id, status: record.status,
        predictedCategory: record.predicted_category,
        actualCategory: record.actual_category,
        baselineRoundId: record.baseline_round_id,
        baselineSource: record.baseline_source
      };
    }

    res.json({
      success: true,
      source: "lynx_metrics",
      sampleSize: totalSamples,
      latestCategory: latest ? latest.category : null,
      categoryFrequency: frequency,
      transitionSamples,
      nextCategoryCounts: nextCounts,
      suggestion,
      signal: enough ? "experimental" : "insufficient_data",
      tracking,
      categorySignals,
      bonusPrediction,
      note: "Historical statistical estimates only. They do not reveal or guarantee the next random outcome."
    });
  } catch (e) {
    console.error("Prediction error:", e.message);
    res.status(500).json({ success: false, error: "Unable to generate prediction" });
  }
});
app.get("/api/prediction/history", requireDatabase, async (req, res) => {
  try {
    const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 50, 1), 500);
    const result = await pool.query(
      "SELECT * FROM prediction_records ORDER BY predicted_at DESC,id DESC LIMIT $1", [limit]
    );
    res.json({ success: true, count: result.rowCount, data: result.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to fetch prediction history" });
  }
});
app.get("/api/prediction/stats", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT COUNT(*) AS total,
        COUNT(*) FILTER (WHERE status='correct') AS correct,
        COUNT(*) FILTER (WHERE status='wrong') AS wrong,
        COUNT(*) FILTER (WHERE status='pending') AS pending
      FROM prediction_records WHERE baseline_source='lynx_metrics'
    `);
    const r = result.rows[0], total = Number(r.total), correct = Number(r.correct);
    const wrong = Number(r.wrong), pending = Number(r.pending), evaluated = correct + wrong;
    const byCategoryResult = await pool.query(`
      SELECT predicted_category,
        COUNT(*) FILTER (WHERE status IN ('correct','wrong'))::int AS evaluated,
        COUNT(*) FILTER (WHERE status='correct')::int AS correct,
        COUNT(*) FILTER (WHERE status='wrong')::int AS wrong
      FROM prediction_records
      WHERE baseline_source='lynx_metrics'
      GROUP BY predicted_category
    `);
    const byCategory = Object.fromEntries(byCategoryResult.rows.map(row => [row.predicted_category, {
      evaluated: row.evaluated,
      correct: row.correct,
      wrong: row.wrong,
      accuracy: row.evaluated ? Number((row.correct / row.evaluated * 100).toFixed(2)) : null
    }]));
    res.json({ success: true, total, correct, wrong, pending, evaluated,
      accuracy: evaluated ? Number((correct / evaluated * 100).toFixed(2)) : null,
      byCategory });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to calculate prediction statistics" });
  }
});
app.get("/api/stats", requireDatabase, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT COUNT(*) AS total_results,
        COUNT(*) FILTER (WHERE category='WHITE_LEAF') AS white_leaf,
        COUNT(*) FILTER (WHERE category='GRAY_LEAF') AS gray_leaf,
        COUNT(*) FILTER (WHERE category='LIL_BLUES') AS lil_blues,
        COUNT(*) FILTER (WHERE category='BIG_ORANGES') AS big_oranges,
        COUNT(*) FILTER (WHERE category='HUGE_REDS') AS huge_reds
      FROM game_rounds WHERE source='lynx_metrics'
    `);
    res.json({ success: true, source: "lynx_metrics", statistics: result.rows[0] });
  } catch (e) {
    res.status(500).json({ success: false, error: "Unable to calculate statistics" });
  }
});

app.post("/api/ingest/gamblingcounting", requireDatabase, async (req, res) => {
  const expected = process.env.INGEST_TOKEN;
  const supplied = req.get("X-Ingest-Token") ||
    (req.get("Authorization") || "").replace(/^Bearer\s+/i, "");
  if (!expected || supplied !== expected) {
    return res.status(401).json({ success: false, error: "Ingestion token is missing or invalid" });
  }
  const records = Array.isArray(req.body) ? req.body :
    Array.isArray(req.body.data) ? req.body.data : [req.body.data || req.body];
  if (!records.length || records.length > 1000) {
    return res.status(400).json({ success: false, error: "Submit between 1 and 1000 records" });
  }
  const normalized = records.map(input => {
    if (!input || typeof input !== "object" || Array.isArray(input)) return null;
    const category = normalizeCategory(input.category || input.outcome || input.segment);
    const sourceRoundId = String(input.roundId || input.round_id || input.id || "").trim();
    const settled = input.settledAt || input.settled_at || input.timestamp || input.createdAt;
    if (!category || !sourceRoundId || !settled || Number.isNaN(Date.parse(settled))) return null;
    return {
      sourceRoundId, category,
      outcome: String(input.outcome || input.segment || category),
      multiplier: input.multiplier ?? null, payout: input.payout ?? null,
      bonus: Boolean(input.bonus), bonusType: input.bonusType || input.bonus_type || null,
      bonusMultiplier: input.bonusMultiplier ?? input.bonus_multiplier ?? null,
      startedAt: input.startedAt || input.started_at || null,
      settledAt: new Date(settled).toISOString(), sourcePayload: input
    };
  });
  if (normalized.some(x => !x)) {
    return res.status(400).json({ success: false, error: "Each record needs a valid round ID, category and settledAt" });
  }
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    let inserted = 0, duplicates = 0;
    for (const r of normalized) {
      const saved = await client.query(`
        INSERT INTO game_rounds
          (source,source_round_id,category,outcome,multiplier,payout,bonus,bonus_type,
           bonus_multiplier,started_at,settled_at,source_payload)
        VALUES ('manual_ingest',$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb)
        ON CONFLICT (source,source_round_id) DO NOTHING RETURNING id
      `, [r.sourceRoundId,r.category,r.outcome,r.multiplier,r.payout,r.bonus,
          r.bonusType,r.bonusMultiplier,r.startedAt,r.settledAt,JSON.stringify(r.sourcePayload)]);
      if (saved.rowCount) inserted++; else duplicates++;
    }
    await resolvePendingPredictions(client, "manual_ingest");
    await client.query("COMMIT");
    res.json({ success: true, received: records.length, inserted, duplicates });
  } catch (e) {
    await client.query("ROLLBACK");
    console.error("Manual ingestion:", e.message);
    res.status(500).json({ success: false, error: "Unable to save records" });
  } finally { client.release(); }
});

app.use((req, res) => res.status(404).json({ success: false, error: "API endpoint not found" }));

async function startServer() {
  try {
    await initializeDatabase();
    if (pool) {
      await resolvePendingPredictions(pool);
      if (LYNX_KEY) startLynxCollector();
      else console.warn("LYNX_API_KEY missing; LynxMetrics SSE collector disabled");
    }
  } catch (e) {
    console.error("Startup database error:", e.message);
  }
  app.listen(PORT, "0.0.0.0", () => {
    console.log(`IceFishingPredictor Native Lynx SSE v3.1.0 listening on ${PORT}`);
  });
}
startServer();
