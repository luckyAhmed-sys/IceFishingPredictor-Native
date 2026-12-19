const express = require("express");
const { Pool } = require("pg");

const app = express();
app.use(express.json({ limit: "1mb" }));

const PORT = process.env.PORT || 3000;
const DATABASE_URL = process.env.DATABASE_URL;

if (!DATABASE_URL) {
  console.error("DATABASE_URL is missing");
  process.exit(1);
}

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 5,
  connectionTimeoutMillis: 10000
});

const categories = [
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
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
}

app.get("/", (req, res) => {
  res.json({ service: "Ice Fishing Predictor API", status: "running" });
});

app.get("/health", async (req, res) => {
  try {
    await pool.query("SELECT 1");
    res.json({ status: "ok", database: "connected" });
  } catch (error) {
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
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/results", async (req, res) => {
  try {
    const parsedLimit = parseInt(req.query.limit, 10);
    const limit = Math.min(Math.max(parsedLimit || 50, 1), 200);

    const result = await pool.query(
      "SELECT * FROM results ORDER BY id DESC LIMIT $1",
      [limit]
    );

    res.json({
      count: result.rowCount,
      results: result.rows
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/stats", async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT category, COUNT(*)::int AS total
      FROM results
      GROUP BY category
      ORDER BY total DESC
    `);

    const total = await pool.query(
      "SELECT COUNT(*)::int AS total FROM results"
    );

    res.json({
      totalResults: total.rows[0].total,
      categories: result.rows
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post("/api/results", async (req, res) => {
  try {
    const category = String(req.body.category || "").toUpperCase();
    const roundId = req.body.round_id
      ? String(req.body.round_id)
      : null;

    if (!categories.includes(category)) {
      return res.status(400).json({
        error: "Invalid category",
        allowedCategories: categories
      });
    }

    const result = await pool.query(
      `INSERT INTO results (category, round_id)
       VALUES ($1, $2)
       RETURNING *`,
      [category, roundId]
    );

    res.status(201).json({
      success: true,
      result: result.rows[0]
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

async function startServer() {
  try {
    await initializeDatabase();

    app.listen(PORT, "0.0.0.0", () => {
      console.log(`Ice Fishing API running on port ${PORT}`);
    });
  } catch (error) {
    console.error("Server startup failed:", error);
    process.exit(1);
  }
}

startServer();
