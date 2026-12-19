const express = require("express");
const { Pool } = require("pg");

const app = express();

const PORT = process.env.PORT || 3000;

app.use(express.json({ limit: "1mb" }));

// CORS
app.use((req, res, next) => {
    res.header("Access-Control-Allow-Origin", "*");
    res.header(
        "Access-Control-Allow-Methods",
        "GET, POST, OPTIONS"
    );
    res.header(
        "Access-Control-Allow-Headers",
        "Content-Type, Authorization"
    );

    if (req.method === "OPTIONS") {
        return res.sendStatus(204);
    }

    next();
});

// Allowed game categories
const CATEGORIES = [
    "WHITE_LEAF",
    "GRAY_LEAF",
    "LIL_BLUES",
    "BIG_ORANGES",
    "HUGE_REDS"
];

// Database connection
const pool = process.env.DATABASE_URL
    ? new Pool({
        connectionString: process.env.DATABASE_URL,
        ssl: {
            rejectUnauthorized: false
        },
        max: 5,
        idleTimeoutMillis: 30000,
        connectionTimeoutMillis: 10000
    })
    : null;

// Database initialization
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
        ALTER TABLE results
        ADD COLUMN IF NOT EXISTS result TEXT
    `);

    await pool.query(`
        ALTER TABLE results
        ADD COLUMN IF NOT EXISTS category TEXT
    `);

    await pool.query(`
        ALTER TABLE results
        ADD COLUMN IF NOT EXISTS source TEXT DEFAULT 'manual'
    `);

    await pool.query(`
        ALTER TABLE results
        ADD COLUMN IF NOT EXISTS confidence NUMERIC DEFAULT 0
    `);

    await pool.query(`
        ALTER TABLE results
        ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()
    `);

    console.log("Database initialized successfully");
}

// Database availability check
function requireDatabase(req, res, next) {
    if (!pool) {
        return res.status(503).json({
            success: false,
            error: "Database is not configured"
        });
    }

    next();
}

// Home
app.get("/", (req, res) => {
    res.json({
        name: "IceFishingPredictor-Native",
        status: "running",
        version: "1.0.0",
        message: "Ice Fishing Predictor API is online"
    });
});

// Health check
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
        database: database,
        timestamp: new Date().toISOString()
    });
});

// Get latest result
app.get("/api/latest", requireDatabase, async (req, res) => {
    try {
        const result = await pool.query(`
            SELECT *
            FROM results
            ORDER BY created_at DESC, id DESC
            LIMIT 1
        `);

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

// Get result history
app.get("/api/results", requireDatabase, async (req, res) => {
    try {
        const limit = Math.min(
            Math.max(parseInt(req.query.limit, 10) || 50, 1),
            500
        );

        const result = await pool.query(
            `SELECT *
             FROM results
             ORDER BY created_at DESC, id DESC
             LIMIT $1`,
            [limit]
        );

        res.json({
            success: true,
            count: result.rows.length,
            data: result.rows
        });

    } catch (error) {
        console.error("History error:", error.message);

        res.status(500).json({
            success: false,
            error: "Unable to fetch history"
        });
    }
});

// Save new result
app.post("/api/results", requireDatabase, async (req, res) => {
    try {
        const resultValue = String(
            req.body.category || req.body.result || ""
        ).trim().toUpperCase();

        if (!CATEGORIES.includes(resultValue)) {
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
             (result, category, source, confidence)
             VALUES ($1, $1, $2, $3)
             RETURNING *`,
            [resultValue, source, confidence]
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

// Statistics
app.get("/api/stats", requireDatabase, async (req, res) => {
    try {
        const result = await pool.query(`
            SELECT
                COUNT(*) AS total_results,
                COUNT(*) FILTER (
                    WHERE category = 'WHITE_LEAF'
                ) AS white_leaf,
                COUNT(*) FILTER (
                    WHERE category = 'GRAY_LEAF'
                ) AS gray_leaf,
                COUNT(*) FILTER (
                    WHERE category = 'LIL_BLUES'
                ) AS lil_blues,
                COUNT(*) FILTER (
                    WHERE category = 'BIG_ORANGES'
                ) AS big_oranges,
                COUNT(*) FILTER (
                    WHERE category = 'HUGE_REDS'
                ) AS huge_reds
            FROM results
        `);

        res.json({
            success: true,
            statistics: result.rows[0]
        });

    } catch (error) {
        console.error("Statistics error:", error.message);

        res.status(500).json({
            success: false,
            error: "Unable to calculate statistics"
        });
    }
});

// 404
app.use((req, res) => {
    res.status(404).json({
        success: false,
        error: "API endpoint not found"
    });
});

// Start server
async function startServer() {
    try {
        await initializeDatabase();

        app.listen(PORT, "0.0.0.0", () => {
            console.log(
                `IceFishingPredictor server running on port ${PORT}`
            );
        });

    } catch (error) {
        console.error(
            "Database initialization warning:",
            error.message
        );

        // Keep server alive even if database is temporarily unavailable
        app.listen(PORT, "0.0.0.0", () => {
            console.log(
                `Server running on port ${PORT}, database unavailable`
            );
        });
    }
}

startServer();
