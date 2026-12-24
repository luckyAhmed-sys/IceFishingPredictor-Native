/**
 * LAEEQ FIXER AI ENGINE 2.1
 * Adaptive multiclass softmax prediction engine.
 * Input contract: newest-first CasinoScores rows from index.js, or category strings.
 * Output contract: preserves the fields consumed by the server and Android APK.
 */

const CATEGORIES = [
  "WHITE_LEAF",
  "GRAY_LEAF",
  "LIL_BLUES",
  "BIG_ORANGES",
  "HUGE_REDS"
];

const N = CATEGORIES.length;
const CATEGORY_INDEX = Object.fromEntries(CATEGORIES.map((category, index) => [category, index]));
const CONFIG = Object.freeze({
  epochs: 140,
  learningRate: 0.03,
  regularization: 0.001,
  minimumSamples: 100,
  maxHistory: 1000,
  gradientLimit: 5
});

function softmax(logits) {
  const maxLogit = Math.max(...logits);
  const exponentials = logits.map(value => Math.exp(value - maxLogit));
  const total = exponentials.reduce((sum, value) => sum + value, 0);
  if (!Number.isFinite(total) || total <= 0) return Array(N).fill(1 / N);
  return exponentials.map(value => value / total);
}

function normalizeHistory(input) {
  if (!Array.isArray(input)) return [];

  const rows = input
    .map((row, originalIndex) => {
      const category = typeof row === "string" ? row : row && row.category;
      if (!CATEGORIES.includes(category)) return null;
      const timestamp = row && typeof row === "object"
        ? Date.parse(row.settled_at || row.settledAt || "")
        : NaN;
      return { category, timestamp, originalIndex };
    })
    .filter(Boolean);

  // Database rows include settled_at. Sort those chronologically so model
  // training always sees oldest -> newest, regardless of query direction.
  const hasTimestamps = rows.length > 1 && rows.every(row => Number.isFinite(row.timestamp));
  if (hasTimestamps) {
    rows.sort((a, b) => a.timestamp - b.timestamp || a.originalIndex - b.originalIndex);
  } else {
    // The server supplies newest-first rows; reverse them for chronological training.
    rows.reverse();
  }

  return rows.slice(-CONFIG.maxHistory).map(row => row.category);
}

function extractFeatures(history, index) {
  const features = [1]; // Bias

  // Last five outcomes as one-hot features.
  for (let lag = 1; lag <= 5; lag++) {
    const categoryIndex = CATEGORY_INDEX[history[index - lag]];
    for (let category = 0; category < N; category++) {
      features.push(categoryIndex === category ? 1 : 0);
    }
  }

  // Rolling frequencies over three time windows.
  for (const windowSize of [20, 50, 100]) {
    const start = Math.max(0, index - windowSize);
    const counts = Array(N).fill(0);
    for (let i = start; i < index; i++) {
      const categoryIndex = CATEGORY_INDEX[history[i]];
      if (categoryIndex !== undefined) counts[categoryIndex]++;
    }
    const denominator = Math.max(1, index - start);
    for (const count of counts) features.push(count / denominator);
  }

  // Normalized distance since each category last appeared.
  for (const category of CATEGORIES) {
    let distance = 100;
    for (let i = index - 1; i >= 0; i--) {
      if (history[i] === category) {
        distance = index - i;
        break;
      }
    }
    features.push(Math.min(distance, 100) / 100);
  }

  return features;
}

function trainModel(history) {
  const featureSize = extractFeatures(history, 5).length;
  const weights = Array.from({ length: N }, () => Array(featureSize).fill(0));
  const trainingData = [];

  for (let index = 5; index < history.length; index++) {
    const target = CATEGORY_INDEX[history[index]];
    if (target === undefined) continue;
    trainingData.push({ x: extractFeatures(history, index), y: target });
  }

  for (let epoch = 0; epoch < CONFIG.epochs; epoch++) {
    const rate = CONFIG.learningRate / (1 + epoch * 0.02);
    for (const sample of trainingData) {
      const logits = weights.map(row => row.reduce((sum, weight, i) => sum + weight * sample.x[i], 0));
      const probabilities = softmax(logits);

      for (let category = 0; category < N; category++) {
        const error = probabilities[category] - (category === sample.y ? 1 : 0);
        for (let feature = 0; feature < featureSize; feature++) {
          const gradient = error * sample.x[feature] + CONFIG.regularization * weights[category][feature];
          const clippedGradient = Math.max(-CONFIG.gradientLimit, Math.min(CONFIG.gradientLimit, gradient));
          weights[category][feature] -= rate * clippedGradient;
        }
      }
    }
  }

  return { weights, trainingSamples: trainingData.length };
}

function insufficientResult(sampleSize) {
  return {
    success: true,
    engine: "LAEEQ_AI_2.1",
    model: "multiclass_softmax_machine_learning",
    sampleSize,
    trainingSamples: 0,
    latestCategory: null,
    probabilities: {},
    ranked: [],
    confidence: null,
    margin: null,
    suggestion: null,
    signal: "insufficient_data",
    note: `At least ${CONFIG.minimumSamples} valid historical rounds are required.`
  };
}

function predict(input) {
  const history = normalizeHistory(input);
  if (history.length < CONFIG.minimumSamples) return insufficientResult(history.length);

  const model = trainModel(history);
  const features = extractFeatures(history, history.length);
  const logits = model.weights.map(row => row.reduce((sum, weight, i) => sum + weight * features[i], 0));
  const probabilities = softmax(logits);

  const ranked = CATEGORIES.map((category, index) => ({
    category,
    probability: probabilities[index] * 100
  })).sort((a, b) => b.probability - a.probability);

  const best = ranked[0];
  const second = ranked[1];
  const margin = best.probability - second.probability;
  const entropy = -probabilities.reduce((sum, probability) =>
    sum + (probability > 0 ? probability * Math.log(probability) : 0), 0);
  const confidence = Math.max(0, (1 - entropy / Math.log(N)) * 100);

  // These are experimental display thresholds, not a guarantee of accuracy.
  const signal = confidence >= 12 && margin >= 2.5 ? "experimental" : "low_confidence";

  return {
    success: true,
    engine: "LAEEQ_AI_2.1",
    model: "multiclass_softmax_machine_learning",
    sampleSize: history.length,
    trainingSamples: model.trainingSamples,
    latestCategory: history[history.length - 1],
    probabilities: Object.fromEntries(ranked.map(item => [item.category, Number(item.probability.toFixed(2))])),
    ranked: ranked.map(item => ({ category: item.category, probability: Number(item.probability.toFixed(2)) })),
    confidence: Number(confidence.toFixed(2)),
    margin: Number(margin.toFixed(2)),
    suggestion: signal === "experimental" ? best.category : null,
    signal,
    note: "Experimental machine-learning estimates based on CasinoScores history. No future outcome is guaranteed."
  };
}

module.exports = { predict, CATEGORIES };
