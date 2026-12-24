/**
 * LAEEQ FIXER AI ENGINE 2.0
 * Adaptive Machine Learning Prediction Engine
 */

const CATEGORIES = [
  "WHITE_LEAF",
  "GRAY_LEAF",
  "LIL_BLUES",
  "BIG_ORANGES",
  "HUGE_REDS"
];

const N = CATEGORIES.length;
const CATEGORY_INDEX = Object.fromEntries(
  CATEGORIES.map((c, i) => [c, i])
);

const CONFIG = {
  epochs: 160,
  learningRate: 0.035,
  regularization: 0.0008,
  minimumSamples: 100,
  maxHistory: 1000
};

function softmax(logits) {
  const max = Math.max(...logits);
  const exps = logits.map(v => Math.exp(v - max));
  const sum = exps.reduce((a, b) => a + b, 0);

  return exps.map(v => v / sum);
}

function extractFeatures(history, index) {
  const features = [];

  // Bias
  features.push(1);

  // Recent category sequence
  for (let lag = 1; lag <= 5; lag++) {
    const category = history[index - lag];
    const categoryIndex = CATEGORY_INDEX[category];

    for (let j = 0; j < N; j++) {
      features.push(
        categoryIndex === j ? 1 : 0
      );
    }
  }

  // Short-term frequency
  for (const window of [20, 50, 100]) {
    const start = Math.max(0, index - window);
    const counts = Array(N).fill(0);

    for (let i = start; i < index; i++) {
      const id = CATEGORY_INDEX[history[i]];
      if (id !== undefined) counts[id]++;
    }

    const total = Math.max(1, index - start);

    counts.forEach(count => {
      features.push(count / total);
    });
  }

  // Recency: distance from last occurrence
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

  const weights = Array.from(
    { length: N },
    () => Array(featureSize).fill(0)
  );

  const trainingData = [];

  for (let i = 5; i < history.length; i++) {
    const target = CATEGORY_INDEX[history[i]];

    if (target === undefined) continue;

    trainingData.push({
      x: extractFeatures(history, i),
      y: target
    });
  }

  // Chronological training
  for (let epoch = 0; epoch < CONFIG.epochs; epoch++) {
    const rate =
      CONFIG.learningRate / (1 + epoch * 0.015);

    for (const sample of trainingData) {
      const logits = weights.map(row =>
        row.reduce(
          (sum, weight, i) =>
            sum + weight * sample.x[i],
          0
        )
      );

      const probabilities = softmax(logits);

      for (let c = 0; c < N; c++) {
        const error =
          probabilities[c] -
          (c === sample.y ? 1 : 0);

        for (let j = 0; j < featureSize; j++) {
          weights[c][j] -= rate * (
            error * sample.x[j] +
            CONFIG.regularization * weights[c][j]
          );
        }
      }
    }
  }

  return {
    weights,
    trainingSamples: trainingData.length
  };
}

function predict(history) {
  const cleanHistory = history
    .map(row => typeof row === "string" ? row : row.category)
    .filter(category => CATEGORIES.includes(category))
    .slice(0, CONFIG.maxHistory)
    .reverse();

  if (cleanHistory.length < CONFIG.minimumSamples) {
    return {
      success: true,
      engine: "LAEEQ_AI_2.0",
      signal: "insufficient_data",
      suggestion: null,
      sampleSize: cleanHistory.length,
      note: "More historical data required."
    };
  }

  const model = trainModel(cleanHistory);

  const latestIndex = cleanHistory.length;
  const features = extractFeatures(
    cleanHistory,
    latestIndex
  );

  const logits = model.weights.map(row =>
    row.reduce(
      (sum, weight, i) =>
        sum + weight * features[i],
      0
    )
  );

  const probabilities = softmax(logits);

  const ranked = CATEGORIES.map((category, index) => ({
    category,
    probability: probabilities[index] * 100
  })).sort((a, b) =>
    b.probability - a.probability
  );

  const best = ranked[0];
  const second = ranked[1];

  const margin = best.probability -
    second.probability;

  const entropy = -probabilities.reduce(
    (sum, p) =>
      sum + (p > 0 ? p * Math.log(p) : 0),
    0
  );

  const confidence =
    (1 - entropy / Math.log(N)) * 100;

  const signal =
    confidence >= 12 && margin >= 2.5
      ? "experimental"
      : "low_confidence";

  return {
    success: true,
    engine: "LAEEQ_AI_2.0",
    model: "multiclass_softmax_machine_learning",
    sampleSize: cleanHistory.length,
    trainingSamples: model.trainingSamples,
    latestCategory: cleanHistory.at(-1),

    suggestion:
      signal === "experimental"
        ? best.category
        : null,

    probabilities: Object.fromEntries(
      ranked.map(item => [
        item.category,
        Number(item.probability.toFixed(2))
      ])
    ),

    ranked: ranked.map(item => ({
      category: item.category,
      probability: Number(
        item.probability.toFixed(2)
      )
    })),

    confidence: Number(confidence.toFixed(2)),
    margin: Number(margin.toFixed(2)),
    signal,

    note:
      "Experimental machine-learning estimates. " +
      "No future outcome is guaranteed."
  };
}

module.exports = {
  predict,
  CATEGORIES
};
