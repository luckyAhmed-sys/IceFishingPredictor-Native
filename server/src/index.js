const express = require("express");
const { Pool } = require("pg");

const app = express();
app.use(express.json({ limit: "1mb" }));

const PORT = process.env.PORT || 3000;
const DATABASE_URL = process.env.DATABASE_URL;

if (!DATABASE_URL) {
  console.error("DATABASE_URL environment variable is required.");
  process.exit(1);
}

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 5,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 10000
});

const validCategories = [
  "WHITE_LEAF",
  "GRAY_LEAF",
  "LIL_BLUES",
  "BIG_ORANGES",
  "HUGE_REDS"
];

async function initializeDatabase() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS results (
      id BIGSERIAL PRIMARY KEY,
      category TEXT NOT NULL,
      round_id TEXT,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
}

app.get("/health", async (req, res) => {
  try {
    await pool.query("SELECT 1");
    res.json({
      status: "ok",
      database: "connected",
      service: "icefishingpredictor-server"
    });
  } catch (error) {
    console.error("Health check failed:", error.message);
    res.status(503).json({
      status: "error",
      database: "disconnected"
    });
  }
});

app.get("/api/latest", async (req, res) => {
  try {
    const result = await pool.query(
      "SELECT * FROM results ORDER BY id DESC LIMIT 1"
    );

    res.json({ result: result.rows[0] || null });
  } catch (error) {
    console.error("Latest result error:", error.message);
    res.status(500).json({
      error: "Could not load latest result"
    });
  }
});

app.get("/api/results", async (req, res) => {
  try {
    const parsedLimit = Number.parseInt(req.query.limit, 10);
    const limit = Math.min(Math.max(parsedLimit || 50, 1), 200);

    const result = await pool.query(
      "
