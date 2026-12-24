const crypto = require("node:crypto");

const DEFAULT_INTERVAL_MS = 5000;
const MAX_MINUTES = 30;

module.exports = function installCasinoDiagnostics(app, pool, casinoUrl) {
  const state = {
    running: false,
    startedAt: null,
    stopsAt: null,
    intervalMs: DEFAULT_INTERVAL_MS,
    polls: 0,
    lastPollAt: null,
    lastSuccessAt: null,
    lastError: null,
    lastHttpStatus: null,
    lastDurationMs: null,
    lastRoundId: null,
    lastRoundStatus: null,
    lastStartedAt: null,
    lastSettledAt: null,
    timer: null,
    busy: false
  };

  let tableReady = false;
  async function ensureTable() {
    if (tableReady) return;
    if (!pool) throw new Error("DATABASE_URL is not configured");
    await pool.query(`
      CREATE TABLE IF NOT EXISTS casino_api_diagnostics (
        id BIGSERIAL PRIMARY KEY,
        observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        request_started_at TIMESTAMPTZ,
        response_received_at TIMESTAMPTZ,
        duration_ms INTEGER,
        http_status INTEGER,
        response_type TEXT,
        top_level_keys JSONB NOT NULL DEFAULT '[]'::jsonb,
        sample_record_keys JSONB NOT NULL DEFAULT '[]'::jsonb,
        sample_data_keys JSONB NOT NULL DEFAULT '[]'::jsonb,
        latest_round_id TEXT,
        latest_round_status TEXT,
        latest_started_at TIMESTAMPTZ,
        latest_settled_at TIMESTAMPTZ,
        response_hash TEXT,
        sample_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
        error TEXT
      )
    `);
    await pool.query(`
      CREATE INDEX IF NOT EXISTS casino_api_diagnostics_observed_idx
      ON casino_api_diagnostics (observed_at DESC)
    `);
    tableReady = true;
  }

  function getRecords(payload) {
    if (Array.isArray(payload)) return payload;
    if (payload && Array.isArray(payload.data)) return payload.data;
    if (payload && payload.data && Array.isArray(payload.data.content)) return payload.data.content;
    if (payload && Array.isArray(payload.content)) return payload.content;
    return [];
  }

  function safeDate(value) {
    if (!value) return null;
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? null : date.toISOString();
  }

  function jsonObject(value) {
    return value && typeof value === "object" && !Array.isArray(value) ? value : {};
  }

  async function pollOnce() {
    if (state.busy || !state.running) return;
    state.busy = true;
    const requestStarted = new Date();
    const startedMs = Date.now();
    let httpStatus = null;
    let responseType = "unknown";
    let topKeys = [];
    let recordKeys = [];
    let dataKeys = [];
    let latest = null;
    let latestData = {};
    let latestRoundId = null;
    let latestStatus = null;
    let latestStartedAt = null;
    let latestSettledAt = null;
    let responseHash = null;
    let samplePayload = {};
    let errorText = null;

    try {
      const response = await fetch(casinoUrl, {
        headers: {
          Accept: "application/json",
          "User-Agent": "IceFishingPredictor-CasinoDiagnostics/1.0",
          "Cache-Control": "no-cache"
        },
        signal: AbortSignal.timeout(12000)
      });
      httpStatus = response.status;
      if (!response.ok) throw new Error(`CasinoScores HTTP ${response.status}`);

      const rawText = await response.text();
      responseHash = crypto.createHash("sha256").update(rawText).digest("hex");
      let payload;
      try {
        payload = JSON.parse(rawText);
      } catch (_) {
        throw new Error("CasinoScores returned non-JSON response");
      }

      responseType = Array.isArray(payload) ? "array" : typeof payload;
      topKeys = payload && typeof payload === "object" && !Array.isArray(payload)
        ? Object.keys(payload).slice(0, 40) : [];
      const records = getRecords(payload);
      latest = records[0] || null;
      const latestObject = jsonObject(latest);
      latestData = jsonObject(latestObject.data);
      const result = jsonObject(latestData.result);
      const wheel = jsonObject(result.wheelResult);

      recordKeys = Object.keys(latestObject).slice(0, 60);
      dataKeys = Object.keys(latestData).slice(0, 60);
      latestRoundId = latestObject.id == null ? null : String(latestObject.id);
      latestStatus = latestData.status == null ? null : String(latestData.status);
      latestStartedAt = safeDate(latestData.startedAt || latestData.started_at);
      latestSettledAt = safeDate(latestData.settledAt || latestData.settled_at);

      samplePayload = {
        recordCount: records.length,
        firstRecords: records.slice(0, 3),
        latestResultKeys: Object.keys(result).slice(0, 40),
        latestWheelResultKeys: Object.keys(wheel).slice(0, 40)
      };

      state.polls++;
      state.lastSuccessAt = new Date().toISOString();
      state.lastError = null;
      state.lastHttpStatus = httpStatus;
      state.lastDurationMs = Date.now() - startedMs;
      state.lastRoundId = latestRoundId;
      state.lastRoundStatus = latestStatus;
      state.lastStartedAt = latestStartedAt;
      state.lastSettledAt = latestSettledAt;
    } catch (error) {
      errorText = String(error && error.message ? error.message : error).slice(0, 1000);
      state.lastError = errorText;
      state.lastHttpStatus = httpStatus;
      state.lastDurationMs = Date.now() - startedMs;
    } finally {
      const received = new Date();
      state.lastPollAt = received.toISOString();
      try {
        await ensureTable();
        await pool.query(`
          INSERT INTO casino_api_diagnostics
            (observed_at, request_started_at, response_received_at, duration_ms,
             http_status, response_type, top_level_keys, sample_record_keys,
             sample_data_keys, latest_round_id, latest_round_status,
             latest_started_at, latest_settled_at, response_hash, sample_payload, error)
          VALUES
            (NOW(), $1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb,
             $9, $10, $11, $12, $13, $14::jsonb, $15)
        `, [
          requestStarted.toISOString(),
          received.toISOString(),
          Date.now() - startedMs,
          httpStatus,
          responseType,
          JSON.stringify(topKeys),
          JSON.stringify(recordKeys),
          JSON.stringify(dataKeys),
          latestRoundId,
          latestStatus,
          latestStartedAt,
          latestSettledAt,
          responseHash,
          JSON.stringify(samplePayload),
          errorText
        ]);
      } catch (dbError) {
        state.lastError = `Diagnostic DB write: ${dbError.message}`.slice(0, 1000);
      }
      state.busy = false;
    }
  }

  function stop() {
    if (state.timer) clearInterval(state.timer);
    state.timer = null;
    state.running = false;
    state.stopsAt = new Date().toISOString();
  }

  function authorized(req) {
    const expected = process.env.INGEST_TOKEN;
    const supplied = req.get("X-Ingest-Token") ||
      (req.get("Authorization") || "").replace(/^Bearer\s+/i, "");
    return Boolean(expected && supplied === expected);
  }

  function protect(req, res, next) {
    if (!authorized(req)) {
      return res.status(401).json({
        success: false,
        error: "Send the configured INGEST_TOKEN using X-Ingest-Token header"
      });
    }
    next();
  }

  app.post("/api/diagnostics/casino/start", protect, async (req, res) => {
    try {
      await ensureTable();
      const minutes = Math.min(Math.max(Number(req.body.minutes) || 20, 1), MAX_MINUTES);
      if (state.running) {
        return res.json({ success: true, alreadyRunning: true, status: publicState() });
      }
      state.running = true;
      state.startedAt = new Date().toISOString();
      state.stopsAt = new Date(Date.now() + minutes * 60000).toISOString();
      state.intervalMs = DEFAULT_INTERVAL_MS;
      state.polls = 0;
      state.lastError = null;
      await pollOnce();
      state.timer = setInterval(() => {
        if (Date.now() >= Date.parse(state.stopsAt)) {
          stop();
          return;
        }
        pollOnce();
      }, state.intervalMs);
      res.json({
        success: true,
        message: `CasinoScores diagnostic started for up to ${minutes} minutes`,
        status: publicState()
      });
    } catch (error) {
      stop();
      res.status(500).json({ success: false, error: error.message });
    }
  });

  function publicState() {
    return {
      running: state.running,
      startedAt: state.startedAt,
      stopsAt: state.stopsAt,
      intervalMs: state.intervalMs,
      polls: state.polls,
      lastPollAt: state.lastPollAt,
      lastSuccessAt: state.lastSuccessAt,
      lastError: state.lastError,
      lastHttpStatus: state.lastHttpStatus,
      lastDurationMs: state.lastDurationMs,
      lastRoundId: state.lastRoundId,
      lastRoundStatus: state.lastRoundStatus,
      lastStartedAt: state.lastStartedAt,
      lastSettledAt: state.lastSettledAt
    };
  }

  app.get("/api/diagnostics/casino/status", protect, (req, res) => {
    res.json({ success: true, status: publicState() });
  });

  app.post("/api/diagnostics/casino/stop", protect, (req, res) => {
    stop();
    res.json({ success: true, status: publicState() });
  });

  app.get("/api/diagnostics/casino/logs", protect, async (req, res) => {
    try {
      await ensureTable();
      const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 100, 1), 500);
      const result = await pool.query(`
        SELECT id, observed_at, request_started_at, response_received_at,
               duration_ms, http_status, response_type, top_level_keys,
               sample_record_keys, sample_data_keys, latest_round_id,
               latest_round_status, latest_started_at, latest_settled_at,
               response_hash, sample_payload, error
        FROM casino_api_diagnostics
        ORDER BY observed_at DESC, id DESC
        LIMIT $1
      `, [limit]);
      res.json({ success: true, count: result.rowCount, data: result.rows });
    } catch (error) {
      res.status(500).json({ success: false, error: "Unable to read diagnostic logs" });
    }
  });

  return { stop };
};
