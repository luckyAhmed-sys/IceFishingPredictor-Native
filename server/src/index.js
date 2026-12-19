const express = require("express");
const Database = require("better-sqlite3");
const fs = require("fs");
const path = require("path");

const app = express();
app.use(express.json({ limit: "1mb" }));

const PORT = process.env.PORT || 3000;
const DATA_DIR =
  process.env.DATA_DIR || "/opt/render/project/src/data";

fs.mkdirSync(DATA_DIR, { recursive: true });

const db = new Database(path.join(DATA_DIR, "results.sqlite"));

db.exec(`
  CREATE TABLE IF NOT EXISTS results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    category TEXT NOT NULL,
    round_id TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  )
`);

const validCategories = [
  "WHITE_LEAF",
  "GRAY_LEAF",
  "LIL_BLUES",
  "BIG_ORANGES",
  "HUGE_REDS"
];

app.get("/health", (req, res) => {
  res.json({ status: "ok", service: "icefishingpredictor-server" });
});

app.get("/api/latest", (req, res) => {
  const result = db.prepare(
    "SELECT * FROM results ORDER BY id DESC LIMIT 1"
  ).get();

  res.json({ result: result || null });
});

app.get("/api/results", (req, res) => {
  const limit = Math.min(
    Math.max(parseInt(req.query.limit, 10) || 50, 1),
    200
  );

  const results = db.prepare(
    "SELECT * FROM results ORDER BY id DESC LIMIT ?"
  ).all(limit);

  res.json({ results });
});

app.get("/api/stats", (req, res) => {
  const stats = db.prepare(`
    SELECT category, COUNT(*) AS total
    FROM results
    GROUP BY category
  `).all();

  const total = db.prepare(
    "SELECT COUNT(*) AS total FROM results"
  ).get();

  res.json({ total: total.total, stats });
});

app.post("/api/results", (req, res) => {
  const { category, round_id } = req.body || {};

  if (!validCategories.includes(category)) {
    return res.status(400).json({ error: "Invalid category" });
  }

  const result = db.prepare(
    "INSERT INTO results (category, round_id) VALUES (?, ?)"
  ).run(category, round_id || null);

  res.status(201).json({
    success: true,
    id: result.lastInsertRowid
  });
});

app.listen(PORT, "0.0.0.0", () => {
  console.log(`Server running on port ${PORT}`);
});
