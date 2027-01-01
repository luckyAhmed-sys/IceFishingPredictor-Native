/**
 * LAEEQ AI 3.0 - Five-category adaptive predictor
 * Uses LynxMetrics history and chooses its prediction method by walk-forward testing.
 * It always ranks all five categories and returns exactly one top suggestion.
 * Statistical estimates only; random outcomes cannot be guaranteed.
 */
"use strict";

const CATEGORIES = ["WHITE_LEAF", "GRAY_LEAF", "LIL_BLUES", "BIG_ORANGES", "HUGE_REDS"];
const ALPHA = 0.5;

function normalizeHistory(input) {
  if (!Array.isArray(input)) return [];
  const rows = input.map((row, i) => {
    const category = typeof row === "string" ? row : row && row.category;
    if (!CATEGORIES.includes(category)) return null;
    const time = row && typeof row === "object"
      ? Date.parse(row.settled_at || row.settledAt || "") : NaN;
    return { category, time, i };
  }).filter(Boolean);

  if (rows.length > 1 && rows.every(x => Number.isFinite(x.time))) {
    rows.sort((a, b) => a.time - b.time || a.i - b.i);
  } else {
    rows.reverse(); // API input is newest-first.
  }
  return rows.map(x => x.category);
}

function distribution(counts, prior) {
  const total = counts.reduce((a, b) => a + b, 0);
  const denom = total + ALPHA * CATEGORIES.length;
  return counts.map((n, i) => (n + ALPHA * (prior ? prior[i] : 1)) /
    (denom + (prior ? ALPHA * CATEGORIES.length : 0)));
}

function predictWithMethod(history, method) {
  const counts = Array(CATEGORIES.length).fill(0);
  const idx = CATEGORIES.indexOf(history[history.length - 1]);
  const priorCounts = Array(CATEGORIES.length).fill(0);
  history.forEach(x => priorCounts[CATEGORIES.indexOf(x)]++);
  const prior = distribution(priorCounts);

  if (method === "frequency") {
    return distribution(priorCounts);
  }

  if (method === "recency") {
    history.forEach((x, i) => {
      const age = history.length - 1 - i;
      counts[CATEGORIES.indexOf(x)] += Math.exp(-age / 45);
    });
    return distribution(counts);
  }

  if (method === "markov1") {
    if (idx >= 0) {
      for (let i = 0; i < history.length - 1; i++)
        if (history[i] === history[history.length - 1])
          counts[CATEGORIES.indexOf(history[i + 1])]++;
    }
    return counts.reduce((a,b)=>a+b,0) ? distribution(counts, prior) : prior;
  }

  if (method === "markov2") {
    if (history.length >= 2) {
      const a = history[history.length - 2], b = history[history.length - 1];
      for (let i = 0; i < history.length - 2; i++)
        if (history[i] === a && history[i + 1] === b)
          counts[CATEGORIES.indexOf(history[i + 2])]++;
    }
    return counts.reduce((a,b)=>a+b,0) >= 2 ? distribution(counts, prior) :
      predictWithMethod(history, "markov1");
  }
  return prior;
}

function predict(input) {
  const history = normalizeHistory(input);
  if (!history.length) {
    return {
      success: true, engine: "LAEEQ_AI_3.0", model: "walk_forward_selected",
      sampleSize: 0, trainingSamples: 0, latestCategory: null,
      probabilities: {}, ranked: [], confidence: null, margin: null,
      suggestion: CATEGORIES[0], signal: "insufficient_data",
      selectedMethod: "frequency", backtest: { tested: 0, accuracy: null }
    };
  }

  const methods = ["frequency", "recency", "markov1", "markov2"];
  const start = Math.max(60, history.length - 250);
  const scores = methods.map(method => {
    let correct = 0, tested = 0;
    for (let i = start; i < history.length; i++) {
      const p = predictWithMethod(history.slice(0, i), method);
      const best = p.indexOf(Math.max(...p));
      if (CATEGORIES[best] === history[i]) correct++;
      tested++;
    }
    return { method, correct, tested, accuracy: tested ? correct / tested : 0 };
  });

  // Select the strongest method using only historical, out-of-sample predictions.
  scores.sort((a, b) => b.accuracy - a.accuracy || b.correct - a.correct);
  const selected = scores[0];
  const probabilities = predictWithMethod(history, selected.method);
  const ranked = CATEGORIES.map((category, i) => ({
    category, probability: Number((probabilities[i] * 100).toFixed(2))
  })).sort((a, b) => b.probability - a.probability);
  const best = ranked[0], second = ranked[1];
  const entropy = -probabilities.reduce((s, p) => s + (p > 0 ? p * Math.log(p) : 0), 0);
  const confidence = Math.max(0, (1 - entropy / Math.log(CATEGORIES.length)) * 100);

  return {
    success: true,
    engine: "LAEEQ_AI_3.0",
    model: "walk_forward_selected_statistical_ensemble",
    sampleSize: history.length,
    trainingSamples: Math.max(0, history.length - 1),
    latestCategory: history[history.length - 1],
    probabilities: Object.fromEntries(ranked.map(x => [x.category, x.probability])),
    ranked,
    confidence: Number(confidence.toFixed(2)),
    margin: Number((best.probability - second.probability).toFixed(2)),
    suggestion: best.category,
    signal: history.length >= 100 ? "experimental" : "building_history",
    selectedMethod: selected.method,
    backtest: {
      tested: selected.tested,
      correct: selected.correct,
      accuracy: selected.tested ? Number((selected.accuracy * 100).toFixed(2)) : null,
      methods: scores.map(x => ({
        method: x.method, tested: x.tested, correct: x.correct,
        accuracy: Number((x.accuracy * 100).toFixed(2))
      }))
    },
    note: "One category is selected from five. Method is selected by walk-forward historical testing; future random outcomes are not guaranteed."
  };
}

module.exports = { predict, CATEGORIES };
