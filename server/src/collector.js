const PAGE_URL = "https://gamblingcounting.com/ice-fishing";

async function inspectWebsite() {
console.log("==================================");
console.log(" ICE FISHING WEBSITE COLLECTOR");
console.log("==================================");

try {
const response = await fetch(PAGE_URL, {
headers: {
"User-Agent": "Mozilla/5.0",
"Accept": "text/html"
},
signal: AbortSignal.timeout(20000)
});

if (!response.ok) {
  throw new Error(`Website returned HTTP ${response.status}`);
}

const html = await response.text();

console.log("Website connection: OK");
console.log("Page size:", html.length, "characters");

const scripts = [
  ...html.matchAll(/<script[^>]+src=["']([^"']+)["']/gi)
].map(match => new URL(match[1], PAGE_URL).href);

console.log("\nJavaScript files found:", scripts.length);

scripts.forEach((url, index) => {
  console.log(`${index + 1}. ${url}`);
});

const keywords = [
  "round",
  "history",
  "result",
  "ice",
  "api",
  "graphql"
];

console.log("\nEmbedded data indicators:");

for (const keyword of keywords) {
  const count = html.toLowerCase().split(keyword).length - 1;
  console.log(`${keyword}: ${count}`);
}

const jsonBlocks = [
  ...html.matchAll(
    /<script[^>]*type=["']application\/json["'][^>]*>([\s\S]*?)<\/script>/gi
  )
];

console.log("\nEmbedded JSON blocks:", jsonBlocks.length);

console.log("\nInspection completed.");

} catch (error) {
console.error("Collector error:", error.message);
process.exitCode = 1;
}
}

inspectWebsite();
