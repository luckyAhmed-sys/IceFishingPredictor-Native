/**
 * LAEEQ AI 3.1 - Five-category adaptive statistical predictor
 * Uses only chronological LynxMetrics history supplied by the server.
 * Forecasts are probability estimates, not guarantees of random outcomes.
 */
"use strict";

const CATEGORIES = ["WHITE_LEAF", "GRAY_LEAF", "LIL_BLUES", "BIG_ORANGES", "HUGE_REDS"];
const METHODS = ["frequency", "recency", "markov1", "markov2"];
const ALPHA = 0.5;
const RECENCY_HALF_LIFE = 45;
const MAX_BACKTEST = 200;
const MIN_HISTORY = 60;
const EPSILON = 1e-12;

function normalizeHistory(input) {
  if (!Array.isArray(input)) return [];
  const rows = input.map((row, i) => {
    const raw = typeof row === "string" ? row : row && row.category;
    const category = String(raw || "").trim().toUpperCase();
    if (!CATEGORIES.includes(category)) return null;
    const time = row && typeof row === "object"
      ? Date.parse(row.settled_at || row.settledAt || "") : NaN;
    return { category, time, i };
  }).filter(Boolean);

  // The API normally supplies newest-first rows. Sort by time only when every
  // row has a valid timestamp; otherwise preserve API order and reverse it.
  if (rows.length > 1 && rows.every(x => Number.isFinite(x.time))) {
    rows.sort((a, b) => a.time - b.time || a.i - b.i);
  } else {
    rows.reverse();
  }
  return rows.map(x => x.category);
}

function normalizeProbabilities(values) {
  const clean = values.map(v => Number.isFinite(v) && v > 0 ? v : 0);
  const sum = clean.reduce((a, b) => a + b, 0);
  if (!sum) return CATEGORIES.map(() => 1 / CATEGORIES.length);
  return clean.map(v => v / sum);
}

// Correct Dirichlet smoothing: alpha is the total prior mass, not alpha per class.
function smoothCounts(counts, prior = null) {
  const total = counts.reduce((a, b) => a + b, 0);
  if (prior) {
    const p = normalizeProbabilities(prior);
    return counts.map((n, i) => (n + ALPHA * p[i]) / (total + ALPHA));
  }
  return counts.map(n => (n + ALPHA / CATEGORIES.length) / (total + ALPHA));
}

function predictWithMethod(history, method) {
  const counts = Array(CATEGORIES.length).fill(0);
  const allCounts = Array(CATEGORIES.length).fill(0);
  for (const category of history) allCounts[CATEGORIES.indexOf(category)]++;
  const prior = smoothCounts(allCounts);

  if (method === "frequency") return prior;

  if (method === "recency") {
    for (let i = 0; i < history.length; i++) {
      const age = history.length - 1 - i;
      counts[CATEGORIES.indexOf(history[i])] += Math.pow(0.5, age / RECENCY_HALF_LIFE);
    }
    return smoothCounts(counts, prior);
  }

  if (method === "markov1") {
    const last = history[history.length - 1];
    for (let i = 0; i < history.length - 1; i++) {
      if (history[i] === last) counts[CATEGORIES.indexOf(history[i + 1])]++;
    }
    return counts.reduce((a, b) => a + b, 0) >= 2
      ? smoothCounts(counts, prior) : prior;
  }

  if (method === "markov2") {
    if (history.length >= 2) {
      const a = history[history.length - 2];
      const b = history[history.length - 1];
      for (let i = 0; i < history.length - 2; i++) {
        if (history[i] === a && history[i + 1] === b) {
          counts[CATEGORIES.indexOf(history[i + 2])]++;
        }
      }
    }
    return counts.reduce((a, b) => a + b, 0) >= 3
      ? smoothCounts(counts, prior)
      : predictWithMethod(history, "markov1");
  }
  return prior;
}

function logLoss(probabilities, actual) {
  return -Math.log(Math.max(EPSILON, probabilities[CATEGORIES.indexOf(actual)]));
}

function brierScore(probabilities, actual) {
  const actualIndex = CATEGORIES.indexOf(actual);
  return probabilities.reduce((sum, p, i) => sum + Math.pow(p - (i === actualIndex ? 1 : 0), 2), 0);
}

function ensembleWeights(lossSums, counts) {
  // Exponential weighting from outcomes observed strictly before the forecast.
  // A small prior prevents one early lucky result from dominating.
  const means = METHODS.map((_, i) => counts[i]
    ? lossSums[i] / counts[i] : Math.log(CATEGORIES.length));
  const minLoss = Math.min(...means);
  const raw = means.map(loss => Math.exp(-2.0 * (loss - minLoss)));
  return normalizeProbabilities(raw);
}

function combineForecasts(forecasts, weights) {
  const combined = CATEGORIES.map((_, categoryIndex) =>
    forecasts.reduce((sum, forecast, methodIndex) =>
      sum + weights[methodIndex] * forecast[categoryIndex], 0));
  return normalizeProbabilities(combined);
}

function evaluateWalkForward(history) {
  const n = history.length;
  const start = Math.max(MIN_HISTORY, n - MAX_BACKTEST);
  const lossSums = METHODS.map(() => 0);
  const lossCounts = METHODS.map(() => 0);
  const modelStats = METHODS.map(method => ({ method, correct: 0, logLoss: 0, brier: 0 }));
  const baselineStats = { correct: 0, logLoss: 0, brier: 0 };
  const ensembleStats = { correct: 0, logLoss: 0, brier: 0 };
  let tested = 0;

  for (let i = MIN_HISTORY; i < n; i++) {
    const prefix = history.slice(0, i);
    const forecasts = METHODS.map(method => predictWithMethod(prefix, method));
    const weights = ensembleWeights(lossSums, lossCounts);
    const ensemble = combineForecasts(forecasts, weights);
    const actual = history[i];

    // Only the untouched latest window is reported as the honest test score.
    if (i >= start) {
      const ensemblePick = CATEGORIES[ensemble.indexOf(Math.max(...ensemble))];
      ensembleStats.correct += ensemblePick === actual ? 1 : 0;
      ensembleStats.logLoss += logLoss(ensemble, actual);
      ensembleStats.brier += brierScore(ensemble, actual);
      const baseline = forecasts[0];
      const baselinePick = CATEGORIES[baseline.indexOf(Math.max(...baseline))];
      baselineStats.correct += baselinePick === actual ? 1 : 0;
      baselineStats.logLoss += logLoss(baseline, actual);
      baselineStats.brier += brierScore(baseline, actual);
      for (let m = 0; m < METHODS.length; m++) {
        const pick = CATEGORIES[forecasts[m].indexOf(Math.max(...forecasts[m]))];
        modelStats[m].correct += pick === actual ? 1 : 0;
        modelStats[m].logLoss += logLoss(forecasts[m], actual);
        modelStats[m].brier += brierScore(forecasts[m], actual);
      }
      tested++;
    }

    // Update skill only after this round's actual result is known.
    for (let m = 0; m < METHODS.length; m++) {
      lossSums[m] += logLoss(forecasts[m], actual);
      lossCounts[m]++;
    }
  }

  const summarize = stats => ({
    correct: stats.correct,
    accuracy: tested ? Number((stats.correct / tested * 100).toFixed(2)) : null,
    logLoss: tested ? Number((stats.logLoss / tested).toFixed(4)) : null,
    brier: tested ? Number((stats.brier / tested).toFixed(4)) : null
  });

  return {
    tested,
    window: tested ? { fromIndex: start, toIndex: n - 1 } : null,
    ensemble: summarize(ensembleStats),
    frequencyBaseline: summarize(baselineStats),
    methods: modelStats.map(x => ({ method: x.method, ...summarize(x) }))
  };
}

function predict(input) {
  const history = normalizeHistory(input);
  const n = history.length;
  if (!n) {
    return {
      success: true, engine: "LAEEQ_AI_3.1", model: "prequential_logloss_weighted_ensemble",
      sampleSize: 0, trainingSamples: 0, latestCategory: null,
      probabilities: Object.fromEntries(CATEGORIES.map(c => [c, 20])),
      ranked: CATEGORIES.map(category => ({ category, probability: 20 })),
      confidence: 0, margin: 0, suggestion: null, signal: "insufficient_data",
      selectedMethod: "ensemble", backtest: evaluateWalkForward(history),
      note: "No valid history available; no prediction issued."
    };
  }

  const forecasts = METHODS.map(method => predictWithMethod(history, method));
  const lossSums = METHODS.map(() => 0);
  const lossCounts = METHODS.map(() => 0);
  // Reconstruct online method skill using only forecasts made before each known outcome.
  for (let i = MIN_HISTORY; i < n; i++) {
    const prefix = history.slice(0, i);
    const actual = history[i];
    for (let m = 0; m < METHODS.length; m++) {
      const priorForecast = predictWithMethod(prefix, METHODS[m]);
      lossSums[m] += logLoss(priorForecast, actual);
      lossCounts[m]++;
    }
  }
  const weights = ensembleWeights(lossSums, lossCounts);
  const probabilitiesRaw = combineForecasts(forecasts, weights);
  const ranked = CATEGORIES.map((category, i) => ({
    category, probability: Number((probabilitiesRaw[i] * 100).toFixed(2))
  })).sort((a, b) => b.probability - a.probability);
  const probabilities = Object.fromEntries(ranked.map(x => [x.category, x.probability]));
  const best = ranked[0];
  const second = ranked[1];
  const entropy = -probabilitiesRaw.reduce((sum, p) => sum + (p > 0 ? p * Math.log(p) : 0), 0);
  const confidence = Math.max(0, (1 - entropy / Math.log(CATEGORIES.length)) * 100);
  const backtest = evaluateWalkForward(history);

  return {
    success: true,
    engine: "LAEEQ_AI_3.1",
    model: "prequential_logloss_weighted_ensemble",
    sampleSize: n,
    trainingSamples: Math.max(0, n - 1),
    latestCategory: history[n - 1],
    probabilities,
    ranked,
    confidence: Number(confidence.toFixed(2)),
    margin: Number((best.probability - second.probability).toFixed(2)),
    suggestion: best.category,
    signal: n < MIN_HISTORY ? "building_history" :
      backtest.ensemble.accuracy > backtest.frequencyBaseline.accuracy ? "experimental" : "low_edge",
    selectedMethod: "ensemble",
    methodWeights: Object.fromEntries(METHODS.map((method, i) => [method, Number((weights[i] * 100).toFixed(2))])),
    backtest,
    note: "Methods are weighted by prior log-loss only. Latest-window walk-forward results are reported separately from training. Probabilities are estimates; random outcomes are not guaranteed."
  };
}

module.exports = { predict, CATEGORIES };
