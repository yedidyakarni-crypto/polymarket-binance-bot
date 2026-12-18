require("dotenv").config();
const http = require("http");
const axios = require("axios");
const WebSocket = require("ws");
const { ethers } = require("ethers");
const { ClobClient, Side, OrderType } = require("@polymarket/clob-client");

const HOST = "https://clob.polymarket.com";
const GAMMA_API = "https://gamma-api.polymarket.com";
const HOUR_SERIES_ID = "10114";
const BINANCE_REST = "https://data-api.binance.vision/api/v3";
const BINANCE_WS_URLS = [
  "wss://data-stream.binance.vision/ws/btcusdt@trade",
  "wss://stream.binance.com:9443/ws/btcusdt@trade",
];
const CHAIN_ID = 137;
const BUCKET_SECONDS = 3600;

const TG_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const GEMINI_KEY = process.env.GEMINI_API_KEY;
const GEMINI_MODELS = ["gemini-2.5-flash-lite", "gemini-2.5-flash"];

let DRY_RUN = process.env.DRY_RUN !== "false";
let INITIAL_BALANCE = parseFloat(process.env.BET_SIZE_USDC || "50");

let MIN_CHEAP_PRICE = parseFloat(process.env.MIN_CHEAP_PRICE || "0.12");
let MAX_CHEAP_PRICE = parseFloat(process.env.MAX_CHEAP_PRICE || "0.18");
let MAX_BTC_DISTANCE = parseFloat(process.env.MAX_BTC_DISTANCE || "350");
let ENTRY_MIN_SECONDS = parseInt(process.env.ENTRY_MIN_SECONDS || "900", 10);
let ENTRY_MAX_SECONDS = parseInt(process.env.ENTRY_MAX_SECONDS || "2880", 10);
let FIXED_BET_USDC = parseFloat(process.env.FIXED_BET_USDC || "2.0");
let TAKE_PROFIT_BID = parseFloat(process.env.TAKE_PROFIT_BID || "0.65");

const SIM_LATENCY_MS = 600;
const TAKER_FEE_RATE = 0.015;

let isPaused = false;
let isScanning = false;
let isPollingTelegram = false;

let liveBtcPrice = null;
let lastBtcUpdateMs = 0;
let wsIndex = 0;
let wsConnected = false;
let lastResearchPollMs = 0;

let lastMarketDiag = {
  status: "INIT",
  source: "-",
  slug: "-",
  endDate: "-",
  error: "-",
};
let lastBookError = "-";

const strikeCache = new Map();

let chatId = process.env.TELEGRAM_CHAT_ID || null;
let lastUpdateId = 0;
let clobClient = null;

let stats = {
  virtualBalance: INITIAL_BALANCE,
  wins: 0,
  losses: 0,
  missedFills: 0,
  recentTrades: [],
  recentSkips: [],
  recordedTrades: [],
  hourlyResearch: [],
};

let activePosition = null;
let currentHourTracker = null;
let pendingPostExitTrackers = [];

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function formatTimeIL() {
  return new Date().toLocaleTimeString("he-IL", {
    timeZone: "Asia/Jerusalem",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function getDateTagIL() {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Jerusalem",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(new Date());
  const y = parts.find((p) => p.type === "year")?.value || "2026";
  const m = parts.find((p) => p.type === "month")?.value || "01";
  const d = parts.find((p) => p.type === "day")?.value || "01";
  return `${y}-${m}-${d}`;
}

function getHourWindowLabel(bucketStartSec) {
  const startDate = new Date(bucketStartSec * 1000);
  const endDate = new Date((bucketStartSec + BUCKET_SECONDS) * 1000);
  const opts = { timeZone: "America/New_York", hour: "numeric", minute: "2-digit", hour12: true };
  const s = startDate.toLocaleTimeString("en-US", opts).replace(" ", "");
  const e = endDate.toLocaleTimeString("en-US", opts).replace(" ", "");
  return `${s}-${e} ET`;
}

function buildHourlySlug(bucketStartSec) {
  const d = new Date(bucketStartSec * 1000);
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: "America/New_York",
    month: "long",
    day: "numeric",
    hour: "numeric",
    hour12: true,
  }).formatToParts(d);

  const month = parts.find((p) => p.type === "month")?.value.toLowerCase();
  const day = parts.find((p) => p.type === "day")?.value;
  const hour = parts.find((p) => p.type === "hour")?.value;
  const dayPeriod = parts.find((p) => p.type === "dayPeriod")?.value.toLowerCase();

  return `bitcoin-up-or-down-${month}-${day}-${hour}${dayPeriod}-et`;
}

function addRecentTrade(text) {
  stats.recentTrades.unshift(`[${formatTimeIL()}] ${text}`);
  if (stats.recentTrades.length > 6) stats.recentTrades.pop();
}

function addRecentSkip(text) {
  const short = `[${formatTimeIL()}] ${text}`;
  if (stats.recentSkips[0] === short) return;
  stats.recentSkips.unshift(short);
  if (stats.recentSkips.length > 4) stats.recentSkips.pop();
}

function saveRecordedTrade(record) {
  stats.recordedTrades.push(record);
  if (stats.recordedTrades.length > 150) {
    stats.recordedTrades.shift();
  }
}

const PORT = process.env.PORT || 3000;
http
  .createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Polymarket Strict Realistic Cheap-Edge Bot (BTC 1h + Research) is running.\n");
  })
  .listen(PORT, () => console.log(`HTTP server listening on port ${PORT}`));

async function sendTelegram(text) {
  if (!TG_TOKEN || !chatId) return;
  const MAX_LEN = 3600;
  const chunks = [];
  for (let i = 0; i < text.length; i += MAX_LEN) {
    chunks.push(text.slice(i, i + MAX_LEN));
  }
  for (const chunk of chunks) {
    try {
      await axios.post(
        `https://api.telegram.org/bot${TG_TOKEN}/sendMessage`,
        { chat_id: chatId, text: chunk },
        { timeout: 6000 }
      );
    } catch (e) {
      console.error("Telegram send error:", e.message);
    }
  }
}

async function sendTelegramDocument(filename, contentStr, mimeType, caption = "") {
  if (!TG_TOKEN || !chatId) return;
  try {
    const boundary = `----PolymarketExport${Date.now()}`;
    const chunks = [];
    const pushField = (name, value) => {
      chunks.push(
        Buffer.from(
          `--${boundary}\r\nContent-Disposition: form-data; name="${name}"\r\n\r\n${value}\r\n`,
          "utf8"
        )
      );
    };
    pushField("chat_id", String(chatId));
    if (caption) pushField("caption", caption);
    chunks.push(
      Buffer.from(
        `--${boundary}\r\nContent-Disposition: form-data; name="document"; filename="${filename}"\r\nContent-Type: ${mimeType}\r\n\r\n`,
        "utf8"
      )
    );
    chunks.push(Buffer.from(contentStr, "utf8"));
    chunks.push(Buffer.from(`\r\n--${boundary}--\r\n`, "utf8"));

    const body = Buffer.concat(chunks);
    await axios.post(`https://api.telegram.org/bot${TG_TOKEN}/sendDocument`, body, {
      headers: {
        "Content-Type": `multipart/form-data; boundary=${boundary}`,
        "Content-Length": body.length,
      },
      timeout: 15000,
    });
  } catch (e) {
    console.error("Telegram sendDocument error:", e.message);
    await sendTelegram(`⚠️ שגיאה בשליחת הקובץ ${filename}: ${e.message}`);
  }
}

function csvEscape(val) {
  if (val === null || val === undefined) return "";
  const s = String(val);
  if (s.includes(",") || s.includes('"') || s.includes("\n")) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

function buildSummaryCsv(trades) {
  const headers = [
    "id",
    "window",
    "side",
    "limitPrice",
    "shares",
    "cost",
    "entryMin",
    "btcDiffAtEntry",
    "absBtcDiffAtEntry",
    "filledMin",
    "absBtcDiffAtFill",
    "peakBid",
    "postExitPeakBid",
    "postExitLowBid",
    "exitedEarlyAt65",
    "exitElapsedSec",
    "touched80After65",
    "won",
    "finalWonIfHeld",
    "passiveComplete",
    "netPnlActual",
  ];

  const rows = [headers.join(",")];
  for (const t of trades) {
    const row = [
      t.id ?? "",
      t.window ?? "",
      t.side ?? "",
      t.limitPrice ?? "",
      t.shares ?? "",
      t.cost ?? "",
      t.entryMin ?? "",
      t.btcDiffAtEntry ?? "",
      t.absBtcDiffAtEntry ?? "",
      t.filledMin ?? "",
      t.absBtcDiffAtFill ?? "",
      t.peakBid ?? "",
      t.postExitPeakBid ?? "",
      t.postExitLowBid ?? "",
      t.exitedEarlyAt65 ?? false,
      t.exitElapsedSec ?? "",
      t.touched80After65 ?? false,
      t.won ?? false,
      t.finalWonIfHeld ?? "",
      t.passiveComplete ?? true,
      t.netPnlActual ?? "",
    ];
    rows.push(row.map(csvEscape).join(","));
  }
  return rows.join("\n");
}

async function sendExportFiles() {
  const dateTag = getDateTagIL();
  const trades = stats.recordedTrades;
  if (trades.length === 0) {
    await sendTelegram("📁 עדיין אין עסקאות מתועדות לייצוא. ברגע שייסגרו עסקאות, שלח שוב 'ייצוא'.");
    return;
  }

  const totalTrades = stats.wins + stats.losses;
  const winRate = totalTrades > 0 ? Number(((stats.wins / totalTrades) * 100).toFixed(1)) : 0;
  const lockedCost = activePosition ? activePosition.cost : 0;
  const netPnl = Number((stats.virtualBalance + lockedCost - INITIAL_BALANCE).toFixed(2));

  const csvContent = buildSummaryCsv(trades);
  const fullPayload = {
    exportedAt: new Date().toISOString(),
    strategy: {
      timeframe: "BTC 1h",
      minCheapPrice: MIN_CHEAP_PRICE,
      maxCheapPrice: MAX_CHEAP_PRICE,
      maxBtcDistance: MAX_BTC_DISTANCE,
      entryMinSeconds: ENTRY_MIN_SECONDS,
      entryMaxSeconds: ENTRY_MAX_SECONDS,
      fixedBetUsdc: FIXED_BET_USDC,
      takeProfitBid: TAKE_PROFIT_BID,
    },
    summary: {
      initialBalance: INITIAL_BALANCE,
      virtualBalance: Number(stats.virtualBalance.toFixed(2)),
      lockedCost: Number(lockedCost.toFixed(2)),
      netPnl,
      wins: stats.wins,
      losses: stats.losses,
      winRatePct: winRate,
      missedFills: stats.missedFills,
      recordedTradesCount: trades.length,
      hourlyResearchCount: stats.hourlyResearch.length,
    },
    trades,
    hourlyResearch: stats.hourlyResearch,
  };

  const jsonContent = JSON.stringify(fullPayload, null, 2);
  await sendTelegramDocument(
    `polymarket_1h_summary_${dateTag}.csv`,
    csvContent,
    "text/csv",
    `📊 סיכום BTC 1h (${trades.length} עסקאות) | יתרה: $${stats.virtualBalance.toFixed(2)}`
  );
  await sendTelegramDocument(
    `polymarket_1h_full_${dateTag}.json`,
    jsonContent,
    "application/json",
    `🗂️ נתונים מלאים BTC 1h (${trades.length} עסקאות, ${stats.hourlyResearch.length} שעות במחקר)`
  );
}

function connectBinanceWS() {
  const url = BINANCE_WS_URLS[wsIndex % BINANCE_WS_URLS.length];
  const ws = new WebSocket(url);

  ws.on("open", () => {
    wsConnected = true;
    console.log("Connected to Binance WS:", url);
  });

  ws.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw);
      if (msg && msg.p) {
        liveBtcPrice = parseFloat(msg.p);
        lastBtcUpdateMs = Date.now();
      }
    } catch (_) {}
  });

  ws.on("close", () => {
    wsConnected = false;
    wsIndex++;
    setTimeout(connectBinanceWS, 2000);
  });

  ws.on("error", () => {
    wsConnected = false;
    try {
      ws.close();
    } catch (_) {}
  });
}

async function getLiveBtcPrice() {
  if (liveBtcPrice && Date.now() - lastBtcUpdateMs < 5000) {
    return liveBtcPrice;
  }
  try {
    const res = await axios.get(`${BINANCE_REST}/ticker/price?symbol=BTCUSDT`, { timeout: 3000 });
    if (res.data && res.data.price) {
      liveBtcPrice = parseFloat(res.data.price);
      lastBtcUpdateMs = Date.now();
      return liveBtcPrice;
    }
  } catch (_) {}
  return liveBtcPrice;
}

async function getBucketOpenPrice(bucketStartSec) {
  if (strikeCache.has(bucketStartSec)) {
    return strikeCache.get(bucketStartSec);
  }
  try {
    const startMs = bucketStartSec * 1000;
    const res = await axios.get(
      `${BINANCE_REST}/klines?symbol=BTCUSDT&interval=1h&startTime=${startMs}&limit=1`,
      { timeout: 3500 }
    );
    if (Array.isArray(res.data) && res.data.length > 0) {
      const openPrice = parseFloat(res.data[0][1]);
      strikeCache.set(bucketStartSec, openPrice);
      return openPrice;
    }
  } catch (_) {}
  return null;
}

function isHourlyBtcCandidate(event) {
  if (!event) return false;
  const slug = String(event.slug || "").toLowerCase();
  const title = String(event.title || "").toLowerCase();
  const hasBtc = slug.includes("bitcoin") || slug.includes("btc") || title.includes("bitcoin") || title.includes("btc");
  if (!hasBtc) return false;

  if (Array.isArray(event.series)) {
    const matchesSeries = event.series.some(
      (s) =>
        String(s.id) === HOUR_SERIES_ID ||
        String(s.slug || "").toLowerCase() === "btc-up-or-down-hourly" ||
        String(s.recurrence || "").toLowerCase() === "hourly"
    );
    if (matchesSeries) return true;
  }

  const isUpDown = slug.includes("up-or-down") || title.includes("up or down");
  if (!isUpDown) return false;

  const isWrongDuration =
    slug.includes("15m") ||
    slug.includes("5m") ||
    slug.includes("30m") ||
    slug.includes("4h") ||
    slug.includes("15-min") ||
    slug.includes("5-min") ||
    /\d{1,2}:\d{2}/.test(title);
  return !isWrongDuration;
}

function parseEventMarket(event, bucketStartSec) {
  if (!event || event.closed === true || !Array.isArray(event.markets) || event.markets.length === 0) {
    return null;
  }
  const market = event.markets[0];
  if (!market || market.closed === true) return null;
  if (String(market.umaResolutionStatus || "").toLowerCase() === "resolved") return null;

  const endIso = market.endDate || event.endDate;
  const endMs = Date.parse(endIso);
  const expectedEndMs = (bucketStartSec + BUCKET_SECONDS) * 1000;
  if (!Number.isFinite(endMs) || Math.abs(endMs - expectedEndMs) > 10 * 60 * 1000) {
    return null;
  }

  let outcomes = market.outcomes;
  let tokenIds = market.clobTokenIds;
  try {
    if (typeof outcomes === "string") outcomes = JSON.parse(outcomes);
    if (typeof tokenIds === "string") tokenIds = JSON.parse(tokenIds);
  } catch (_) {
    return null;
  }
  if (!Array.isArray(outcomes) || !Array.isArray(tokenIds) || tokenIds.length < 2) return null;

  let upToken = null;
  let downToken = null;
  for (let i = 0; i < outcomes.length; i++) {
    const label = String(outcomes[i]).toLowerCase();
    if (label === "up" || label === "yes") upToken = tokenIds[i];
    if (label === "down" || label === "no") downToken = tokenIds[i];
  }
  if (!upToken || !downToken) return null;

  return {
    slug: event.slug,
    endDate: endIso,
    upToken,
    downToken,
    bucketStartSec,
    bucketEndSec: bucketStartSec + BUCKET_SECONDS,
  };
}

async function fetchActiveHourlyMarket(bucketStartSec) {
  const slug = buildHourlySlug(bucketStartSec);
  const expectedEndMs = (bucketStartSec + BUCKET_SECONDS) * 1000;
  const errors = [];

  try {
    const res = await axios.get(`${GAMMA_API}/events?slug=${encodeURIComponent(slug)}&closed=false`, {
      timeout: 4500,
    });
    const events = Array.isArray(res.data) ? res.data : [];
    for (const ev of events) {
      const parsed = parseEventMarket(ev, bucketStartSec);
      if (parsed) {
        lastMarketDiag = { status: "OK", source: "slug+closed=false", slug: parsed.slug, endDate: parsed.endDate, error: "-" };
        return parsed;
      }
    }
    if (events.length > 0) {
      errors.push(`slug מצא ${events.length} שוק סגור/לא תואם (${events[0].endDate || "?"})`);
    } else {
      errors.push("slug ריק עם closed=false");
    }
  } catch (e) {
    errors.push(`slug שגיאה: ${e.message}`);
  }

  try {
    const res = await axios.get(
      `${GAMMA_API}/events?series_id=${HOUR_SERIES_ID}&active=true&closed=false&limit=100`,
      { timeout: 5000 }
    );
    const events = Array.isArray(res.data) ? res.data : [];
    for (const ev of events) {
      const parsed = parseEventMarket(ev, bucketStartSec);
      if (parsed) {
        lastMarketDiag = { status: "OK", source: "series_10114", slug: parsed.slug, endDate: parsed.endDate, error: "-" };
        return parsed;
      }
    }
    errors.push(`series_10114 החזיר ${events.length} אירועים ללא התאמה לשעה`);
  } catch (e) {
    errors.push(`series_10114 שגיאה: ${e.message}`);
  }

  try {
    const minIso = new Date(expectedEndMs - 15 * 60 * 1000).toISOString();
    const maxIso = new Date(expectedEndMs + 15 * 60 * 1000).toISOString();
    const res = await axios.get(
      `${GAMMA_API}/events?active=true&closed=false&end_date_min=${encodeURIComponent(minIso)}&end_date_max=${encodeURIComponent(maxIso)}&limit=100`,
      { timeout: 5000 }
    );
    const events = Array.isArray(res.data) ? res.data : [];
    for (const ev of events) {
      if (!isHourlyBtcCandidate(ev)) continue;
      const parsed = parseEventMarket(ev, bucketStartSec);
      if (parsed) {
        lastMarketDiag = { status: "OK", source: "end_date_window", slug: parsed.slug, endDate: parsed.endDate, error: "-" };
        return parsed;
      }
    }
    errors.push(`end_date_window החזיר ${events.length} אירועים ללא התאמה`);
  } catch (e) {
    errors.push(`end_date_window שגיאה: ${e.message}`);
  }

  const errSummary = errors.join(" | ").slice(0, 220);
  lastMarketDiag = {
    status: "NOT_FOUND",
    source: "all_3_methods",
    slug,
    endDate: new Date(expectedEndMs).toISOString(),
    error: errSummary,
  };
  console.error("fetchActiveHourlyMarket failed:", errSummary);
  return null;
}

async function getFullOrderBook(tokenId) {
  try {
    const res = await axios.get(`${HOST}/book?token_id=${tokenId}`, { timeout: 3000 });
    const rawBids = (res.data?.bids || [])
      .map((b) => ({ price: parseFloat(b.price), size: parseFloat(b.size) }))
      .filter((b) => b.size > 0)
      .sort((a, b) => b.price - a.price);

    const rawAsks = (res.data?.asks || [])
      .map((a) => ({ price: parseFloat(a.price), size: parseFloat(a.size) }))
      .filter((a) => a.size > 0)
      .sort((a, b) => a.price - b.price);

    const bestBid = rawBids.length > 0 ? rawBids[0].price : 0;
    const bestBidSize = rawBids.length > 0 ? rawBids[0].size : 0;
    const bestAsk = rawAsks.length > 0 ? rawAsks[0].price : 1;
    const bestAskSize = rawAsks.length > 0 ? rawAsks[0].size : 0;

    lastBookError = "-";
    return {
      bestBid,
      bestBidSize,
      bestAsk,
      bestAskSize,
      bids: rawBids,
      asks: rawAsks,
    };
  } catch (e) {
    const detail = e.response
      ? `HTTP ${e.response.status} ${JSON.stringify(e.response.data || "").slice(0, 80)}`
      : e.message;
    lastBookError = detail;
    console.error("getFullOrderBook error:", detail);
    return null;
  }
}

function simulateMarketSellSweep(bids, sharesToSell) {
  let remaining = sharesToSell;
  let grossProceeds = 0;

  for (const level of bids) {
    if (remaining <= 0) break;
    const fillQty = Math.min(remaining, level.size);
    grossProceeds += fillQty * level.price;
    remaining -= fillQty;
  }

  if (remaining > 0) {
    const fallbackPrice = bids.length > 0 ? Math.max(0.01, bids[bids.length - 1].price * 0.85) : 0.01;
    grossProceeds += remaining * fallbackPrice;
  }

  const netProceeds = grossProceeds * (1 - TAKER_FEE_RATE);
  const effectivePrice = netProceeds / sharesToSell;
  return { netProceeds, effectivePrice };
}

async function initPolymarket() {
  if (DRY_RUN) {
    console.log("Running BTC 1h bot in STRICT REALISTIC DRY_RUN + RESEARCH mode.");
    return;
  }
  const pk = process.env.POLYMARKET_PRIVATE_KEY;
  const funder = process.env.POLYMARKET_FUNDER_ADDRESS;
  const sigType = parseInt(process.env.POLYMARKET_SIGNATURE_TYPE || "1", 10);
  if (!pk || !funder) {
    console.error("Missing POLYMARKET_PRIVATE_KEY or POLYMARKET_FUNDER_ADDRESS!");
    return;
  }
  try {
    const wallet = new ethers.Wallet(pk);
    const tempClient = new ClobClient(HOST, CHAIN_ID, wallet);
    const creds = await tempClient.createOrDeriveApiKey();
    clobClient = new ClobClient(HOST, CHAIN_ID, wallet, creds, sigType, funder);
    console.log("Polymarket CLOB client initialized for LIVE trading.");
  } catch (e) {
    console.error("Failed to initialize Polymarket client:", e.message);
  }
}

async function placeLimitBuy(tokenId, price, size) {
  if (DRY_RUN) {
    await sleep(SIM_LATENCY_MS);
    return { orderID: `sim1h_${Date.now()}_${Math.random().toString(36).slice(2, 6)}` };
  }
  if (!clobClient) return null;
  try {
    return await clobClient.createAndPostOrder(
      {
        tokenID: tokenId,
        price,
        side: Side.BUY,
        size,
      },
      { tickSize: "0.01", negRisk: false },
      OrderType.GTC
    );
  } catch (e) {
    console.error("placeLimitBuy error:", e.message);
    return null;
  }
}

async function cancelOrderSafe(orderId) {
  if (DRY_RUN) {
    await sleep(SIM_LATENCY_MS);
    return true;
  }
  if (!orderId || !clobClient) return false;
  try {
    await clobClient.cancelOrder({ orderID: orderId });
    return true;
  } catch (e) {
    console.error("cancelOrder error:", e.message);
    return false;
  }
}

async function sellMarketExit(tokenId, size, minPrice) {
  if (DRY_RUN) {
    await sleep(SIM_LATENCY_MS);
    return true;
  }
  if (!clobClient) return false;
  try {
    await clobClient.createAndPostOrder(
      {
        tokenID: tokenId,
        price: Math.max(0.01, Number(minPrice.toFixed(2))),
        side: Side.SELL,
        size,
      },
      { tickSize: "0.01", negRisk: false },
      OrderType.FAK
    );
    return true;
  } catch (e) {
    console.error("sellMarketExit error:", e.message);
    return false;
  }
}

function ensureHourTracker(bucketStartSec) {
  if (!currentHourTracker || currentHourTracker.bucketStartSec !== bucketStartSec) {
    currentHourTracker = {
      bucketStartSec,
      bucketEndSec: bucketStartSec + BUCKET_SECONDS,
      window: getHourWindowLabel(bucketStartSec),
      btcOpen: null,
      btcClose: null,
      maxBtcMove: 0,
      minUpAsk: 1,
      minDownAsk: 1,
      booksReadCount: 0,
      firstSignal: null,
      postSignalPeakBid: null,
      postSignalLowBid: null,
      actionStatus: "NO_SIGNAL",
    };
  }
  return currentHourTracker;
}

function updateHourTrackerBooks(tracker, nowSec, btcNow, btcOpen, upBook, downBook) {
  if (!tracker) return;
  tracker.booksReadCount = (tracker.booksReadCount || 0) + 1;

  if (btcOpen && !tracker.btcOpen) tracker.btcOpen = btcOpen;
  if (btcNow && tracker.btcOpen) {
    const move = Math.abs(btcNow - tracker.btcOpen);
    if (move > tracker.maxBtcMove) tracker.maxBtcMove = move;
  }

  if (upBook.bestAsk > 0 && upBook.bestAsk < tracker.minUpAsk) {
    tracker.minUpAsk = upBook.bestAsk;
  }
  if (downBook.bestAsk > 0 && downBook.bestAsk < tracker.minDownAsk) {
    tracker.minDownAsk = downBook.bestAsk;
  }

  const elapsedMin = Math.floor((nowSec - tracker.bucketStartSec) / 60);
  const btcDiff = btcNow && tracker.btcOpen ? btcNow - tracker.btcOpen : 0;

  if (!tracker.firstSignal) {
    let sigSide = null;
    let sigAsk = 0;
    let sigBid = 0;
    if (upBook.bestAsk >= MIN_CHEAP_PRICE && upBook.bestAsk <= MAX_CHEAP_PRICE) {
      sigSide = "UP";
      sigAsk = upBook.bestAsk;
      sigBid = upBook.bestBid;
    } else if (downBook.bestAsk >= MIN_CHEAP_PRICE && downBook.bestAsk <= MAX_CHEAP_PRICE) {
      sigSide = "DOWN";
      sigAsk = downBook.bestAsk;
      sigBid = downBook.bestBid;
    }

    if (sigSide) {
      tracker.firstSignal = {
        elapsedMin,
        side: sigSide,
        ask: sigAsk,
        btcDiff,
      };
      tracker.postSignalPeakBid = sigBid;
      tracker.postSignalLowBid = sigBid;
    }
  } else {
    const trackedBook = tracker.firstSignal.side === "UP" ? upBook : downBook;
    if (trackedBook.bestBid > (tracker.postSignalPeakBid || 0)) {
      tracker.postSignalPeakBid = trackedBook.bestBid;
    }
    if (trackedBook.bestBid > 0 && (tracker.postSignalLowBid === null || trackedBook.bestBid < tracker.postSignalLowBid)) {
      tracker.postSignalLowBid = trackedBook.bestBid;
    }
  }
}

async function finalizePreviousHourTracker(tracker) {
  if (!tracker) return;
  const openPrice = tracker.btcOpen || (await getBucketOpenPrice(tracker.bucketStartSec));
  const closePrice = await getLiveBtcPrice();
  const winnerSide = closePrice !== null && openPrice !== null ? (closePrice >= openPrice ? "UP" : "DOWN") : "UNKNOWN";

  let cheapSideWon = null;
  if (tracker.firstSignal && winnerSide !== "UNKNOWN") {
    cheapSideWon = tracker.firstSignal.side === winnerSide;
  }

  stats.hourlyResearch.push({
    window: tracker.window,
    btcOpen: openPrice,
    btcClose: closePrice,
    maxBtcMove: tracker.maxBtcMove,
    winnerSide,
    minUpAsk: tracker.minUpAsk,
    minDownAsk: tracker.minDownAsk,
    booksReadCount: tracker.booksReadCount || 0,
    firstSignal: tracker.firstSignal,
    postSignalPeakBid: tracker.postSignalPeakBid,
    postSignalLowBid: tracker.postSignalLowBid,
    actionStatus: tracker.actionStatus,
    cheapSideWon,
  });

  if (stats.hourlyResearch.length > 48) {
    stats.hourlyResearch.shift();
  }
}

async function settleExpiredPosition(pos) {
  if (!pos.filled) {
    await cancelOrderSafe(pos.orderId);
    stats.virtualBalance += pos.cost;
    stats.missedFills++;
    if (currentHourTracker && currentHourTracker.bucketStartSec === pos.bucketStartSec) {
      currentHourTracker.actionStatus = "ENTERED_MISSED";
    }
    addRecentSkip(`פספוס מילוי [${pos.window}]: התור ב-$${pos.limitPrice.toFixed(2)} לא התמלא`);
    return;
  }

  const openPrice = await getBucketOpenPrice(pos.bucketStartSec);
  const closePrice = await getLiveBtcPrice();
  const isUpWinner = closePrice !== null && openPrice !== null ? closePrice >= openPrice : true;
  const winLabel = isUpWinner ? "עלייה ⬆️" : "ירידה ⬇️";
  const sideLabel = pos.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️";
  const won = (pos.side === "UP" && isUpWinner) || (pos.side === "DOWN" && !isUpWinner);
  const peakVal = pos.peakBid || pos.limitPrice;
  const lowVal = pos.lowBid || pos.limitPrice;

  const netPnlActual = won ? Number((pos.shares - pos.cost).toFixed(2)) : Number((-pos.cost).toFixed(2));
  saveRecordedTrade({
    id: pos.id || `t_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
    window: pos.window,
    side: pos.side,
    limitPrice: pos.limitPrice,
    shares: pos.shares,
    cost: pos.cost,
    entryMin: pos.entryMin ?? null,
    btcDiffAtEntry: pos.btcDiffAtEntry ?? null,
    absBtcDiffAtEntry: pos.absBtcDiffAtEntry ?? null,
    filledMin: pos.filledMin ?? null,
    absBtcDiffAtFill: pos.absBtcDiffAtFill ?? null,
    won,
    finalWonIfHeld: won,
    exitedEarlyAt65: false,
    exitElapsedSec: null,
    actualNetProceeds65: 0,
    peakBid: Number(peakVal.toFixed(3)),
    lowBid: Number(lowVal.toFixed(3)),
    postExitPeakBid: null,
    postExitLowBid: null,
    touched80After65: false,
    passiveComplete: true,
    netPnlActual,
    bidSeries: pos.bidSeries && pos.bidSeries.length > 0 ? pos.bidSeries : [{ elapsedSec: 1800, bid: pos.limitPrice }],
  });

  if (won) {
    const payout = pos.shares;
    const netProfit = payout - pos.cost;
    stats.virtualBalance += payout;
    stats.wins++;
    addRecentTrade(`זכייה שעתי [${pos.window}]: +$${netProfit.toFixed(2)} | יתרה: $${stats.virtualBalance.toFixed(2)}`);
    await sendTelegram(
      `🚀 בינגו שעתי! היפוך קצה זול הצליח [${pos.window}]!\n` +
        `• קנית ${sideLabel} ב-$${pos.limitPrice.toFixed(2)} (${pos.shares} מניות)\n` +
        `• תוצאת שעה: ${winLabel} (סגירה $${closePrice?.toFixed(2) || "?"} מול פתיחה $${openPrice?.toFixed(2) || "?"})\n` +
        `• עלות: $${pos.cost.toFixed(2)} | פדיון: $${payout.toFixed(2)}\n` +
        `• רווח נקי: +$${netProfit.toFixed(2)} | יתרה: $${stats.virtualBalance.toFixed(2)}`
    );
  } else {
    stats.losses++;
    const peakNote =
      peakVal >= 0.25
        ? `\n• שיא באמצע השעה: הגיע ל-$${peakVal.toFixed(2)} (שפל $${lowVal.toFixed(2)}) לפני שנסגר`
        : `\n• טווח מחיר בשעה: שיא $${peakVal.toFixed(2)} | שפל $${lowVal.toFixed(2)}`;
    addRecentTrade(`הפסד שעתי [${pos.window}]: -$${pos.cost.toFixed(2)} (שיא $${peakVal.toFixed(2)}) | יתרה: $${stats.virtualBalance.toFixed(2)}`);
    await sendTelegram(
      `❌ הפסד מבוקר שעתי [${pos.window}]:\n` +
        `• החזקת ${sideLabel} ב-$${pos.limitPrice.toFixed(2)} — השוק נשאר ב-${winLabel}${peakNote}\n` +
        `• הפסד נקי: -$${pos.cost.toFixed(2)} | יתרה: $${stats.virtualBalance.toFixed(2)}`
    );
  }
}

async function runBotLoop() {
  if (isPaused || isScanning) return;
  isScanning = true;

  try {
    const nowSec = Math.floor(Date.now() / 1000);
    const currentBucketStart = Math.floor(nowSec / BUCKET_SECONDS) * BUCKET_SECONDS;
    const bucketEndSec = currentBucketStart + BUCKET_SECONDS;
    const secondsLeft = bucketEndSec - nowSec;
    const elapsedSec = nowSec - currentBucketStart;

    if (pendingPostExitTrackers.length > 0) {
      const stillPending = [];
      for (const tr of pendingPostExitTrackers) {
        if (nowSec >= tr.bucketEndSec) {
          const openPrice = await getBucketOpenPrice(tr.bucketStartSec);
          const closePrice = await getLiveBtcPrice();
          const isUpWinner = closePrice !== null && openPrice !== null ? closePrice >= openPrice : true;
          const finalWon = (tr.side === "UP" && isUpWinner) || (tr.side === "DOWN" && !isUpWinner);
          tr.record.postExitPeakBid = tr.postExitPeakBid !== null ? Number(tr.postExitPeakBid.toFixed(3)) : null;
          tr.record.postExitLowBid = tr.postExitLowBid !== null ? Number(tr.postExitLowBid.toFixed(3)) : null;
          tr.record.touched80After65 = tr.touched80After65;
          tr.record.finalWonIfHeld = finalWon;
          tr.record.passiveComplete = true;
        } else {
          if (Date.now() - tr.lastPollMs >= 15000) {
            tr.lastPollMs = Date.now();
            const postBook = await getFullOrderBook(tr.tokenId);
            if (postBook && postBook.bestBid > 0) {
              if (tr.postExitPeakBid === null || postBook.bestBid > tr.postExitPeakBid) {
                tr.postExitPeakBid = postBook.bestBid;
              }
              if (tr.postExitLowBid === null || postBook.bestBid < tr.postExitLowBid) {
                tr.postExitLowBid = postBook.bestBid;
              }
              if (postBook.bestBid >= 0.80) {
                tr.touched80After65 = true;
              }
            }
          }
          stillPending.push(tr);
        }
      }
      pendingPostExitTrackers = stillPending;
    }

    if (currentHourTracker && currentHourTracker.bucketStartSec !== currentBucketStart) {
      const finishedTracker = currentHourTracker;
      currentHourTracker = null;
      await finalizePreviousHourTracker(finishedTracker);
    }
    const tracker = ensureHourTracker(currentBucketStart);

    if (activePosition && nowSec >= activePosition.bucketEndSec) {
      const finishedPos = activePosition;
      activePosition = null;
      await settleExpiredPosition(finishedPos);
    }

    const btcNow = await getLiveBtcPrice();
    const btcOpen = await getBucketOpenPrice(currentBucketStart);
    if (btcOpen && !tracker.btcOpen) tracker.btcOpen = btcOpen;
    if (btcNow && tracker.btcOpen) {
      const move = Math.abs(btcNow - tracker.btcOpen);
      if (move > tracker.maxBtcMove) tracker.maxBtcMove = move;
    }

    if (activePosition && activePosition.bucketStartSec === currentBucketStart) {
      const book = await getFullOrderBook(activePosition.tokenId);
      if (!book) return;

      if (!activePosition.filled) {
        const priceCrossedBelow = book.bestAsk < activePosition.limitPrice;
        const touchedAtPrice =
          book.bestAsk === activePosition.limitPrice && book.bestAskSize >= activePosition.shares;

        if (touchedAtPrice) {
          activePosition.touchTicks = (activePosition.touchTicks || 0) + 1;
        } else {
          activePosition.touchTicks = 0;
        }

        if (priceCrossedBelow || activePosition.touchTicks >= 2) {
          activePosition.filled = true;
          activePosition.orderId = null;
          activePosition.peakBid = Math.max(book.bestBid, activePosition.limitPrice);
          activePosition.lowBid = Math.min(book.bestBid > 0 ? book.bestBid : activePosition.limitPrice, activePosition.limitPrice);
          activePosition.bidSeries = [{ elapsedSec, bid: Number(book.bestBid.toFixed(3)) }];
          activePosition.filledMin = Number((elapsedSec / 60).toFixed(2));
          activePosition.absBtcDiffAtFill =
            btcNow && btcOpen ? Number(Math.abs(btcNow - btcOpen).toFixed(2)) : null;
          tracker.actionStatus = "ENTERED_FILLED";

          const sideLabel = activePosition.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️";
          const potentialProfit = activePosition.shares - activePosition.cost;
          const minsLeft = Math.floor(secondsLeft / 60);
          await sendTelegram(
            `🎯 פקודת קצה זול (1h) התמלאה [${activePosition.window}]!\n` +
              `• צד שנרכש: ${sideLabel} ב-$${activePosition.limitPrice.toFixed(2)} (${activePosition.shares} מניות)\n` +
              `• אימות ספר: ${priceCrossedBelow ? "חציית מחיר מלאה" : "אישור נזילות כפול"}\n` +
              `• סיכון: $${activePosition.cost.toFixed(2)} | רווח פוטנציאלי בהיפוך: +$${potentialProfit.toFixed(2)}\n` +
              `• נותרו ${minsLeft} דקות לסיום השעה.`
          );
        } else if (secondsLeft <= 300) {
          await cancelOrderSafe(activePosition.orderId);
          stats.virtualBalance += activePosition.cost;
          stats.missedFills++;
          tracker.actionStatus = "ENTERED_MISSED";
          addRecentSkip(`בוטל [${activePosition.window}]: פקודה ב-$${activePosition.limitPrice.toFixed(2)} לא עברה תור בזמן`);
          activePosition = null;
        }
        return;
      }

      if (!activePosition.bidSeries) activePosition.bidSeries = [];
      if (activePosition.bidSeries.length < 1300) {
        activePosition.bidSeries.push({ elapsedSec, bid: Number(book.bestBid.toFixed(3)) });
      }
      if (book.bestBid > (activePosition.peakBid || 0)) {
        activePosition.peakBid = book.bestBid;
      }
      if (book.bestBid > 0 && book.bestBid < (activePosition.lowBid || 1)) {
        activePosition.lowBid = book.bestBid;
      }
      if (book.bestBid > (tracker.postSignalPeakBid || 0)) {
        tracker.postSignalPeakBid = book.bestBid;
      }

      if (activePosition.filled && TAKE_PROFIT_BID > 0 && book.bestBid >= TAKE_PROFIT_BID) {
        await sellMarketExit(activePosition.tokenId, activePosition.shares, book.bestBid * 0.95);
        const postLatencyBook = DRY_RUN ? (await getFullOrderBook(activePosition.tokenId)) || book : book;
        const { netProceeds, effectivePrice } = simulateMarketSellSweep(
          postLatencyBook.bids,
          activePosition.shares
        );

        const netProfit = netProceeds - activePosition.cost;
        stats.virtualBalance += netProceeds;
        if (netProfit >= 0) stats.wins++;
        else stats.losses++;

        const exitedRecord = {
          id: activePosition.id || `t_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
          window: activePosition.window,
          side: activePosition.side,
          limitPrice: activePosition.limitPrice,
          shares: activePosition.shares,
          cost: activePosition.cost,
          entryMin: activePosition.entryMin ?? null,
          btcDiffAtEntry: activePosition.btcDiffAtEntry ?? null,
          absBtcDiffAtEntry: activePosition.absBtcDiffAtEntry ?? null,
          filledMin: activePosition.filledMin ?? null,
          absBtcDiffAtFill: activePosition.absBtcDiffAtFill ?? null,
          won: true,
          finalWonIfHeld: null,
          exitedEarlyAt65: true,
          exitElapsedSec: elapsedSec,
          actualNetProceeds65: netProceeds,
          peakBid: Number(Math.max(activePosition.peakBid || 0, book.bestBid).toFixed(3)),
          lowBid: Number((activePosition.lowBid || activePosition.limitPrice).toFixed(3)),
          postExitPeakBid: Number(book.bestBid.toFixed(3)),
          postExitLowBid: Number(book.bestBid.toFixed(3)),
          touched80After65: book.bestBid >= 0.80,
          passiveComplete: false,
          netPnlActual: Number(netProfit.toFixed(2)),
          bidSeries: activePosition.bidSeries,
        };
        saveRecordedTrade(exitedRecord);
        pendingPostExitTrackers.push({
          record: exitedRecord,
          tokenId: activePosition.tokenId,
          side: activePosition.side,
          bucketStartSec: activePosition.bucketStartSec,
          bucketEndSec: activePosition.bucketEndSec,
          postExitPeakBid: book.bestBid,
          postExitLowBid: book.bestBid,
          touched80After65: book.bestBid >= 0.80,
          lastPollMs: Date.now(),
        });

        const sideLabel = activePosition.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️";
        addRecentTrade(
          `מימוש מוקדם שעתי [${activePosition.window}]: ${netProfit >= 0 ? "+" : ""}$${netProfit.toFixed(2)} (ממוצע $${effectivePrice.toFixed(2)}) | יתרה: $${stats.virtualBalance.toFixed(2)}`
        );
        await sendTelegram(
          `💰 מימוש רווח מוקדם שעתי (אחרי Slippage ועמלות) [${activePosition.window}]!\n` +
            `• ${sideLabel} נמכר במחיר ממוצע אמיתי בספר: $${effectivePrice.toFixed(2)} (נקנה ב-$${activePosition.limitPrice.toFixed(2)})\n` +
            `• רווח נקי אמיתי: ${netProfit >= 0 ? "+" : ""}$${netProfit.toFixed(2)} | יתרה: $${stats.virtualBalance.toFixed(2)}`
        );
        activePosition = null;
      }
      return;
    }

    const inEntryWindow = secondsLeft >= ENTRY_MIN_SECONDS && secondsLeft <= ENTRY_MAX_SECONDS;
    const shouldPollForResearch = Date.now() - lastResearchPollMs >= 15000;
    const marketRetryOk = lastMarketDiag.status !== "NOT_FOUND" || shouldPollForResearch;

    if (!activePosition && ((inEntryWindow && marketRetryOk) || shouldPollForResearch)) {
      lastResearchPollMs = Date.now();
      const market = await fetchActiveHourlyMarket(currentBucketStart);
      if (!market) return;

      const upBook = await getFullOrderBook(market.upToken);
      const downBook = await getFullOrderBook(market.downToken);
      if (!upBook || !downBook) return;

      updateHourTrackerBooks(tracker, nowSec, btcNow, btcOpen, upBook, downBook);

      if (!btcNow || !btcOpen) return;

      let candidate = null;
      if (upBook.bestAsk >= MIN_CHEAP_PRICE && upBook.bestAsk <= MAX_CHEAP_PRICE) {
        candidate = { side: "UP", tokenId: market.upToken, ask: upBook.bestAsk };
      } else if (downBook.bestAsk >= MIN_CHEAP_PRICE && downBook.bestAsk <= MAX_CHEAP_PRICE) {
        candidate = { side: "DOWN", tokenId: market.downToken, ask: downBook.bestAsk };
      }

      if (!candidate) return;

      if (!inEntryWindow) {
        if (tracker.actionStatus === "NO_SIGNAL") {
          tracker.actionStatus = "OUTSIDE_WINDOW";
        }
        return;
      }

      const btcDiff = Math.abs(btcNow - btcOpen);
      if (btcDiff > MAX_BTC_DISTANCE) {
        if (tracker.actionStatus === "NO_SIGNAL" || tracker.actionStatus === "OUTSIDE_WINDOW") {
          tracker.actionStatus = "SKIPPED_BTC";
        }
        addRecentSkip(
          `דילוג [${getHourWindowLabel(currentBucketStart)}]: תנועת BTC חדה מדי ($${btcDiff.toFixed(0)} > $${MAX_BTC_DISTANCE})`
        );
        return;
      }

      const limitPrice = Number(Math.max(MIN_CHEAP_PRICE, candidate.ask - 0.01).toFixed(2));
      const betAmount = Math.min(FIXED_BET_USDC, stats.virtualBalance);
      const shares = Number((betAmount / limitPrice).toFixed(2));
      const totalCost = Number((shares * limitPrice).toFixed(2));

      if (shares < 2 || stats.virtualBalance < totalCost) return;

      const order = await placeLimitBuy(candidate.tokenId, limitPrice, shares);
      if (!order) return;

      stats.virtualBalance -= totalCost;
      const windowLabel = getHourWindowLabel(currentBucketStart);
      const sideLabel = candidate.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️";
      const potentialProfit = Number((shares - totalCost).toFixed(2));

      activePosition = {
        id: `t_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
        bucketStartSec: currentBucketStart,
        bucketEndSec,
        window: windowLabel,
        side: candidate.side,
        tokenId: candidate.tokenId,
        limitPrice,
        shares,
        cost: totalCost,
        entryMin: Number((elapsedSec / 60).toFixed(2)),
        btcDiffAtEntry: Number((btcNow - btcOpen).toFixed(2)),
        absBtcDiffAtEntry: Number(Math.abs(btcNow - btcOpen).toFixed(2)),
        filledMin: null,
        absBtcDiffAtFill: null,
        orderId: order.orderID,
        filled: false,
        touchTicks: 0,
        peakBid: limitPrice,
        lowBid: limitPrice,
        bidSeries: [],
      };

      await sendTelegram(
        `🎣 הוצבה פקודת Limit שעתי (1h) [${windowLabel}]:\n` +
          `• צד מבוקש: ${sideLabel} ב-$${limitPrice.toFixed(2)} (${shares} מניות)\n` +
          `• פער BTC מפתיחת השעה: $${(btcNow - btcOpen).toFixed(2)} (מתוך מקסימום ±$${MAX_BTC_DISTANCE})\n` +
          `• עלות נעולה: $${totalCost.toFixed(2)} | רווח צפוי בהיפוך: +$${potentialProfit.toFixed(2)}`
      );
    }
  } catch (e) {
    console.error("runBotLoop error:", e.message);
  } finally {
    isScanning = false;
  }
}

function evalFixedTarget(trades, tpBid) {
  let pnl = 0;
  let positiveCount = 0;
  for (const t of trades) {
    if (tpBid === 0.65) {
      if (t.exitedEarlyAt65) {
        pnl += t.actualNetProceeds65 - t.cost;
        positiveCount++;
      } else {
        pnl += t.won ? t.shares - t.cost : -t.cost;
        if (t.won) positiveCount++;
      }
      continue;
    }

    if (tpBid && t.peakBid >= tpBid) {
      const netSellPrice = Math.max(0.01, tpBid - 0.01) * (1 - TAKER_FEE_RATE);
      const tradePnl = t.shares * netSellPrice - t.cost;
      pnl += tradePnl;
      if (tradePnl > 0) positiveCount++;
    } else if (t.exitedEarlyAt65) {
      pnl += t.actualNetProceeds65 - t.cost;
      positiveCount++;
    } else {
      pnl += t.won ? t.shares - t.cost : -t.cost;
      if (t.won) positiveCount++;
    }
  }
  const winPct = ((positiveCount / trades.length) * 100).toFixed(1);
  return { pnl, winPct };
}

function evalTrailingTarget(trades, armBid, trailDrop) {
  let pnl = 0;
  let positiveCount = 0;
  for (const t of trades) {
    let runningPeak = t.limitPrice;
    let exitedEarly = false;

    for (const pt of t.bidSeries) {
      const p = pt.bid;
      if (p > runningPeak) runningPeak = p;
      if (runningPeak >= armBid && p <= Number((runningPeak - trailDrop).toFixed(3))) {
        const netSellPrice = Math.max(0.01, p - 0.01) * (1 - TAKER_FEE_RATE);
        const tradePnl = t.shares * netSellPrice - t.cost;
        pnl += tradePnl;
        if (tradePnl > 0) positiveCount++;
        exitedEarly = true;
        break;
      }
    }

    if (!exitedEarly) {
      if (t.exitedEarlyAt65) {
        pnl += t.actualNetProceeds65 - t.cost;
        positiveCount++;
      } else {
        pnl += t.won ? t.shares - t.cost : -t.cost;
        if (t.won) positiveCount++;
      }
    }
  }
  const winPct = ((positiveCount / trades.length) * 100).toFixed(1);
  return { pnl, winPct };
}

function evalLateHourDynamicTP(trades) {
  let pnl = 0;
  let positiveCount = 0;
  for (const t of trades) {
    let exitedEarly = false;
    for (const pt of t.bidSeries) {
      const target = pt.elapsedSec >= 3000 ? 0.80 : 0.65;
      if (pt.bid >= target) {
        const netSellPrice = Math.max(0.01, pt.bid - 0.01) * (1 - TAKER_FEE_RATE);
        const tradePnl = t.shares * netSellPrice - t.cost;
        pnl += tradePnl;
        if (tradePnl > 0) positiveCount++;
        exitedEarly = true;
        break;
      }
    }
    if (!exitedEarly) {
      pnl += t.won ? t.shares - t.cost : -t.cost;
      if (t.won) positiveCount++;
    }
  }
  const winPct = ((positiveCount / trades.length) * 100).toFixed(1);
  return { pnl, winPct };
}

async function sendInternalHistoryReport() {
  const trades = stats.recordedTrades;
  if (trades.length === 0) {
    await sendTelegram(
      "📊 מקליט המסלול הפנימי (1h) פעיל ומוכן!\n" +
        "• כרגע עדיין לא הושלמו עסקאות מאז העדכון האחרון.\n" +
        `• מצב חיבור שוק שעתי: ${lastMarketDiag.status === "OK" ? `מחובר (${lastMarketDiag.source})` : `לא נמצא (${lastMarketDiag.error})`}\n` +
        "• שלח 'מחקר שעות' כדי לראות את הנתונים שנאספו על השעות העגולות."
    );
    return;
  }

  const totalOrders = trades.length + stats.missedFills;
  const fillRate = ((trades.length / totalOrders) * 100).toFixed(1);
  const winsCount = trades.filter((t) => t.won).length;
  const losers = trades.filter((t) => !t.won);
  const lLen = Math.max(1, losers.length);

  const p25 = losers.filter((t) => t.peakBid >= 0.25).length;
  const p30 = losers.filter((t) => t.peakBid >= 0.30).length;
  const p34 = losers.filter((t) => t.peakBid >= 0.34).length;
  const p40 = losers.filter((t) => t.peakBid >= 0.40).length;

  const stratCurrent = evalFixedTarget(trades, 0.65);
  const stratTp28 = evalFixedTarget(trades, 0.28);
  const stratTp32 = evalFixedTarget(trades, 0.32);
  const stratTp36 = evalFixedTarget(trades, 0.36);
  const stratTrail30 = evalTrailingTarget(trades, 0.30, 0.05);
  const stratTrail34 = evalTrailingTarget(trades, 0.34, 0.06);
  const stratDynamic80 = evalLateHourDynamicTP(trades);

  const fmtPnl = (val) => `${val >= 0 ? "+" : ""}$${val.toFixed(2)}`;

  const recentSample = trades
    .slice(-5)
    .reverse()
    .map((t) => {
      const sideHeb = t.side === "UP" ? "עלייה" : "ירידה";
      const endHeb = t.won ? "ניצחון ✅" : "הפסד ❌";
      return `  ◦ [${t.window}] ${sideHeb} ב-$${t.limitPrice.toFixed(2)} | שפל: $${(t.lowBid || t.limitPrice).toFixed(2)} | שיא: $${t.peakBid.toFixed(2)} | ${endHeb}`;
    })
    .join("\n");

  const report =
    `📊 דוח מסלול מחירים שעתי (${trades.length} עסקאות מתועדות):\n\n` +
    `1️⃣ סיכום ביצועים עד כה:\n` +
    `• פקודות: ${totalOrders} הוצבו | ${trades.length} התמלאו (${fillRate}%) | ${stats.missedFills} פספוסי תור\n` +
    `• תוצאות בפועל: ${winsCount} ניצחונות (${((winsCount / trades.length) * 100).toFixed(1)}%) מול ${losers.length} הפסדים\n\n` +
    `2️⃣ לאיזה שיא הגיעו ההפסדים באמצע השעה? (מתוך ${losers.length} הפסדים):\n` +
    `• קפצו לפחות ל-$0.25 בדרך: ${p25} (${((p25 / lLen) * 100).toFixed(1)}%)\n` +
    `• קפצו לפחות ל-$0.30 בדרך: ${p30} (${((p30 / lLen) * 100).toFixed(1)}%)\n` +
    `• קפצו לפחות ל-$0.34 בדרך: ${p34} (${((p34 / lLen) * 100).toFixed(1)}%)\n` +
    `• קפצו לפחות ל-$0.40 בדרך: ${p40} (${((p40 / lLen) * 100).toFixed(1)}%)\n\n` +
    `3️⃣ השוואת רווח/הפסד נקי על אותן עסקאות (אחרי עמלות והחלקה):\n` +
    `• נוכחי (יעד $0.65): ${fmtPnl(stratCurrent.pnl)} (${stratCurrent.winPct}% רווחיות)\n` +
    `• יעד קבוע $0.28: ${fmtPnl(stratTp28.pnl)} (${stratTp28.winPct}% רווחיות)\n` +
    `• יעד קבוע $0.32: ${fmtPnl(stratTp32.pnl)} (${stratTp32.winPct}% רווחיות)\n` +
    `• יעד קבוע $0.36: ${fmtPnl(stratTp36.pnl)} (${stratTp36.winPct}% רווחיות)\n` +
    `• נגרר ($0.30 / ירידה $0.05): ${fmtPnl(stratTrail30.pnl)} (${stratTrail30.winPct}% רווחיות)\n` +
    `• נגרר ($0.34 / ירידה $0.06): ${fmtPnl(stratTrail34.pnl)} (${stratTrail34.winPct}% רווחיות)\n` +
    `• דינמי ($0.65 עד דקה 50 ואז $0.80): ${fmtPnl(stratDynamic80.pnl)} (${stratDynamic80.winPct}% רווחיות)\n\n` +
    `4️⃣ מסלול 5 העסקאות האחרונות:\n${recentSample}`;

  await sendTelegram(report);
}

async function sendHourlyResearchReport() {
  const closedHours = stats.hourlyResearch;
  const activeHour = currentHourTracker;

  const diagLine =
    `🔌 חיבור שוק נוכחי: ${lastMarketDiag.status}` +
    (lastMarketDiag.source !== "-" ? ` (${lastMarketDiag.source})` : "") +
    (lastMarketDiag.slug !== "-" ? ` | ${lastMarketDiag.slug}` : "") +
    (lastMarketDiag.status !== "OK" && lastMarketDiag.error !== "-" ? `\n  ◦ פירוט: ${lastMarketDiag.error}` : "") +
    (lastBookError !== "-" ? `\n  ◦ שגיאת ספר אחרונה: ${lastBookError}` : "");

  if (closedHours.length === 0 && !activeHour) {
    await sendTelegram(`🔬 מחקר השעות העגולות עדיין אוסף נתונים ראשוניים.\n${diagLine}`);
    return;
  }

  let liveBlock = "";
  if (activeHour) {
    let sigStr;
    if (!activeHour.booksReadCount) {
      sigStr = `לא נקרא ספר פקודות עדיין (ממתין לשוק חי)`;
    } else if (activeHour.firstSignal) {
      sigStr = `צד ${activeHour.firstSignal.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️"} ב-$${activeHour.firstSignal.ask.toFixed(2)} (דקה ${activeHour.firstSignal.elapsedMin}, פער BTC $${activeHour.firstSignal.btcDiff.toFixed(0)}) | שיא מאז: $${(activeHour.postSignalPeakBid || 0).toFixed(2)}`;
    } else {
      sigStr = `עדיין לא ירד לטווח $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)} (שפל שנראה: עלייה $${activeHour.minUpAsk.toFixed(2)} / ירידה $${activeHour.minDownAsk.toFixed(2)} | ${activeHour.booksReadCount} קריאות ספר)`;
    }

    liveBlock =
      `⏱️ השעה הפעילה כרגע [${activeHour.window}]:\n` +
      `• פתיחת BTC: $${activeHour.btcOpen ? activeHour.btcOpen.toFixed(2) : "?"} | תנועה מקס': $${activeHour.maxBtcMove.toFixed(0)}\n` +
      `• קצה זול: ${sigStr}\n\n`;
  }

  if (closedHours.length === 0) {
    await sendTelegram(
      `🔬 מחקר שעות עגולות (BTC 1h):\n${diagLine}\n\n${liveBlock}` +
        `• עדיין לא הסתיימה שעה עגולה מלאה מאז העדכון. בסיום כל שעה יתווסף לכאן ניתוח מלא.`
    );
    return;
  }

  const withSignal = closedHours.filter((h) => h.firstSignal !== null);
  const reversedAndWon = withSignal.filter((h) => h.cheapSideWon === true).length;
  const reached32 = withSignal.filter((h) => (h.postSignalPeakBid || 0) >= 0.32).length;
  const reached65 = withSignal.filter((h) => (h.postSignalPeakBid || 0) >= 0.65).length;

  const statusMap = {
    ENTERED_FILLED: "נכנס והתמלא ✅",
    ENTERED_MISSED: "פספוס תור ⏳",
    SKIPPED_BTC: "דולג (BTC חד מדי) ⛔",
    OUTSIDE_WINDOW: "מחוץ לחלון הזמן 🕒",
    NO_SIGNAL: "לא הגיע למחיר זול ➖",
  };

  const lines = closedHours
    .slice(-10)
    .reverse()
    .map((h) => {
      const btcDiffEnd = h.btcClose && h.btcOpen ? (h.btcClose - h.btcOpen).toFixed(0) : "?";
      const winHeb = h.winnerSide === "UP" ? "עלייה ⬆️" : h.winnerSide === "DOWN" ? "ירידה ⬇️" : "?";
      if (!h.booksReadCount) {
        return `• [${h.window}] תוצאה: ${winHeb} (${btcDiffEnd}$) | לא נקרא ספר פקודות בשעה זו`;
      }
      if (!h.firstSignal) {
        return `• [${h.window}] תוצאה: ${winHeb} (${btcDiffEnd}$) | לא הופיע קצה זול (שפל: ⬆️$${h.minUpAsk.toFixed(2)} / ⬇️$${h.minDownAsk.toFixed(2)})`;
      }
      const sHeb = h.firstSignal.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️";
      const endOutcome = h.cheapSideWon ? "התהפך וניצח 🚀" : "נשאר בהפסד ❌";
      return (
        `• [${h.window}] קצה זול: ${sHeb} ב-$${h.firstSignal.ask.toFixed(2)} (דקה ${h.firstSignal.elapsedMin}, פער BTC $${h.firstSignal.btcDiff.toFixed(0)})\n` +
        `  ◦ סטטוס: ${statusMap[h.actionStatus] || h.actionStatus} | שיא בהמשך השעה: $${(h.postSignalPeakBid || 0).toFixed(2)} | סיום: ${endOutcome}`
      );
    })
    .join("\n");

  const summaryBlock =
    `📈 סיכום ${closedHours.length} שעות עגולות שהסתיימו:\n` +
    `• שעות שבהן הופיע קצה זול ($${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)}): ${withSignal.length} מתוך ${closedHours.length}\n` +
    `• מתוכן קפצו לפחות ל-$0.32 בהמשך השעה: ${reached32} (${withSignal.length ? ((reached32 / withSignal.length) * 100).toFixed(1) : "0.0"}%)\n` +
    `• מתוכן הגיעו ל-$0.65+ בהמשך השעה: ${reached65} (${withSignal.length ? ((reached65 / withSignal.length) * 100).toFixed(1) : "0.0"}%)\n` +
    `• מתוכן התהפכו וניצחו בסוף השעה: ${reversedAndWon} (${withSignal.length ? ((reversedAndWon / withSignal.length) * 100).toFixed(1) : "0.0"}%)\n\n`;

  await sendTelegram(`🔬 מחקר מקיף על השעות העגולות (BTC 1h):\n${diagLine}\n\n${liveBlock}${summaryBlock}📋 פירוט שעה-אחר-שעה:\n${lines}`);
}

async function buildDirectStatus() {
  const btcNow = await getLiveBtcPrice();
  const nowSec = Math.floor(Date.now() / 1000);
  const currentBucketStart = Math.floor(nowSec / BUCKET_SECONDS) * BUCKET_SECONDS;
  const btcOpen = await getBucketOpenPrice(currentBucketStart);
  const diff = btcNow && btcOpen ? btcNow - btcOpen : null;
  const diffStr = diff !== null ? `${diff >= 0 ? "+" : ""}$${diff.toFixed(2)}` : "לא זמין";

  const modeStr = DRY_RUN ? "סימולציה מחמירה + מחקר שעות" : "מסחר אמיתי (LIVE)";
  const stateStr = isPaused ? "מושהה ⏸️" : "פעיל 🟢";
  const totalTrades = stats.wins + stats.losses;
  const totalOrders = totalTrades + stats.missedFills;
  const fillPct = totalOrders > 0 ? ((totalTrades / totalOrders) * 100).toFixed(1) : "0.0";
  const winRate = totalTrades > 0 ? ((stats.wins / totalTrades) * 100).toFixed(1) : "0.0";
  const minsLeftHour = Math.floor((currentBucketStart + BUCKET_SECONDS - nowSec) / 60);

  const lockedCost = activePosition ? activePosition.cost : 0;
  const totalEquity = stats.virtualBalance + lockedCost;
  const netPnl = totalEquity - INITIAL_BALANCE;
  const netPnlPct = ((netPnl / INITIAL_BALANCE) * 100).toFixed(1);

  const marketLine =
    lastMarketDiag.status === "OK"
      ? `מחובר (${lastMarketDiag.source})`
      : lastMarketDiag.status === "INIT"
      ? "בודק חיבור..."
      : `לא נמצא (${lastMarketDiag.error})`;
  const bookDiagSuffix = lastBookError !== "-" ? ` | ספר: ${lastBookError}` : "";

  let activeStr = `• אין פקודה פתוחה כרגע (נותרו ${minsLeftHour} דק' לשעה | טווח $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)}).`;
  if (activePosition) {
    const minsLeft = Math.max(0, Math.floor((activePosition.bucketEndSec - nowSec) / 60));
    const sideLabel = activePosition.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️";
    const statusLabel = activePosition.filled ? "מולא ומוחזק ✅" : "ממתין בתור בספר ⏳";
    const potProfit = (activePosition.shares - activePosition.cost).toFixed(2);
    activeStr =
      `• פוזיציה פעילה [${activePosition.window}] (נותרו ${minsLeft} דק'):\n` +
      `  ◦ ${sideLabel} ב-$${activePosition.limitPrice.toFixed(2)} (${activePosition.shares} מניות) — ${statusLabel}\n` +
      `  ◦ סיכון: $${activePosition.cost.toFixed(2)} | רווח פוטנציאלי: +$${potProfit}`;
  }

  const skipsBlock =
    stats.recentSkips.length > 0 ? `\n• סינונים/פספוסים אחרונים:\n${stats.recentSkips.join("\n")}` : "";
  const tradesBlock =
    stats.recentTrades.length > 0 ? `\n• היסטוריה אחרונה:\n${stats.recentTrades.join("\n")}` : "";

  return (
    `📊 מצב בוט קצוות זולים — שעתי (BTC 1h):\n` +
    `• מצב: ${modeStr} | ${stateStr}\n` +
    `• שוק שעתי חי: ${marketLine}${bookDiagSuffix}\n` +
    `• ביטקוין חי: $${btcNow ? btcNow.toFixed(2) : "?"} (פתיחת שעה: $${btcOpen ? btcOpen.toFixed(2) : "?"} | פער: ${diffStr})\n` +
    `• אסטרטגיה: קצה זול $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)} (פער BTC מקס' ±$${MAX_BTC_DISTANCE})\n` +
    `• פקודות ומילוי: ${totalOrders} הוצבו | ${totalTrades} התמלאו (${fillPct}%) | ${stats.missedFills} פספוסי תור\n` +
    `• מאזן עסקאות: ${stats.wins} ניצחונות 🚀 | ${stats.losses} הפסדים (${winRate}% הצלחה)\n` +
    `• יתרה זמינה: $${stats.virtualBalance.toFixed(2)} | רווח/הפסד נקי: ${netPnl >= 0 ? "+" : ""}$${netPnl.toFixed(2)} (${netPnl >= 0 ? "+" : ""}${netPnlPct}%)\n` +
    `• מחקר פנימי: ${stats.recordedTrades.length} עסקאות מתועדות | ${stats.hourlyResearch.length} שעות עגולות נחקרו\n` +
    `${activeStr}${skipsBlock}${tradesBlock}`
  );
}

function isQuickStatusQuery(text) {
  const clean = text.trim().toLowerCase();
  const statusWords = ["מה המצב", "סטטוס", "דוח", "status"];
  return statusWords.some((w) => clean === w || clean === w + "?");
}

function isBacktestQuery(text) {
  const clean = text.trim().toLowerCase();
  return (
    clean.includes("בדוק היסטוריה") ||
    clean.includes("בדיקת היסטוריה") ||
    clean.includes("היסטוריה") ||
    clean === "backtest"
  );
}

function isResearchQuery(text) {
  const clean = text.trim().toLowerCase();
  return clean.includes("מחקר") || clean.includes("דוח שעות") || clean === "research";
}

function isWinRateQuery(text) {
  const clean = text.trim().toLowerCase();
  return clean.includes("אחוז") && (clean.includes("הצלחה") || clean.includes("ניצחון") || clean.includes("זכייה"));
}

function isExportQuery(text) {
  const clean = text.trim().toLowerCase();
  return (
    clean === "ייצוא" ||
    clean === "ייצא" ||
    clean === "export" ||
    clean === "/export" ||
    clean === "csv" ||
    clean.includes("ייצוא נתונים") ||
    clean.includes("תוציא קובץ") ||
    clean.includes("דוח csv")
  );
}

async function askGemini(userQuestion) {
  if (!GEMINI_KEY) {
    return "⚠️ לא מוגדר GEMINI_API_KEY ב-Railway. לשליפת נתונים שלח 'מה המצב', 'בדיקת היסטוריה', 'מחקר שעות' או 'ייצוא'.";
  }

  const totalTrades = stats.wins + stats.losses;
  const winRate = totalTrades > 0 ? ((stats.wins / totalTrades) * 100).toFixed(1) : "0.0";
  const lockedCost = activePosition ? activePosition.cost.toFixed(2) : "0.00";
  const potentialPayout = activePosition ? activePosition.shares.toFixed(2) : "0.00";

  const context = `
אתה העוזר האישי של בוט מסחר באסטרטגיית "קצוות זולים" במצב סימולציה מחמירה על שוקי BTC שעתיים (1h) ב-Polymarket.
נתוני אמת נוכחיים:
- מצב: ${DRY_RUN ? "סימולציה מחמירה" : "מסחר אמיתי"} (${isPaused ? "מושהה" : "פעיל"})
- שוק שעתי חי: ${lastMarketDiag.status} (${lastMarketDiag.source})
- רף פער BTC מקסימלי: ±$${MAX_BTC_DISTANCE}
- יתרת מזומן זמינה: $${stats.virtualBalance.toFixed(2)}
- סכום נעול בעסקה כרגע: $${lockedCost} | פדיון צפוי בהיפוך: $${potentialPayout}
- מאזן: ${stats.wins} ניצחונות, ${stats.losses} הפסדים (${winRate}% הצלחה), ${stats.missedFills} פספוסי תור בספר.
- שעות עגולות שנחקרו: ${stats.hourlyResearch.length}.
ענה בעברית קצרה, ברורה ומדויקת לשאלת המשתמש: "${userQuestion}"
`;

  let lastErr = "שגיאה לא ידועה";
  for (const model of GEMINI_MODELS) {
    try {
      const res = await axios.post(
        `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${GEMINI_KEY}`,
        { contents: [{ parts: [{ text: context }] }] },
        { timeout: 8000 }
      );
      const reply = res.data?.candidates?.[0]?.content?.parts?.[0]?.text;
      if (reply) return reply.trim();
    } catch (e) {
      lastErr = e.response ? `HTTP ${e.response.status}` : e.message;
      console.error(`Gemini error (${model}):`, lastErr);
    }
  }
  return `⚠️ הקריאה ל-Gemini נכשלה (${lastErr}). שלח 'מה המצב' לדוח מלא או בדוק לוגים ב-Railway.`;
}

async function pollTelegram() {
  if (!TG_TOKEN || isPollingTelegram) return;
  isPollingTelegram = true;
  try {
    const { data } = await axios.get(`https://api.telegram.org/bot${TG_TOKEN}/getUpdates`, {
      params: { offset: lastUpdateId + 1, timeout: 1 },
      timeout: 5000,
    });

    for (const upd of data?.result || []) {
      lastUpdateId = upd.update_id;
      const msg = upd.message;
      if (!msg?.text) continue;

      const isFirstConnect = !chatId;
      chatId = msg.chat.id;

      if (msg.text === "/start" || isFirstConnect) {
        await sendTelegram(
          "🎣 בוט Polymarket קצוות זולים — שעתי (BTC 1h + מחקר שעות) מחובר!\n" +
            `• טווח קנייה: $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)} | פער BTC מקס': ±$${MAX_BTC_DISTANCE}\n` +
            `• סיכון קבוע: $${FIXED_BET_USDC.toFixed(2)} לעסקה.\n` +
            "• פקודות: 'מה המצב' לדוח מלא, 'בדיקת היסטוריה' למסלול עסקאות, 'מחקר שעות' לניתוח כל שעה עגולה, 'ייצוא' לקבצי CSV/JSON."
        );
        if (msg.text === "/start") continue;
      }

      const txt = msg.text.trim();

      if (txt === "עצור" || txt.toLowerCase() === "pause") {
        isPaused = true;
        await sendTelegram("⏸️ הבוט השעתי הושהה. לא ייפתחו עסקאות חדשות עד שתשלח 'המשך'.");
        continue;
      }

      if (txt === "המשך" || txt.toLowerCase() === "resume") {
        isPaused = false;
        await sendTelegram("▶️ הבוט השעתי חזר לסרוק קצוות זולים במצב מחמיר.");
        continue;
      }

      if (isExportQuery(txt)) {
        await sendExportFiles();
        continue;
      }

      if (isResearchQuery(txt)) {
        await sendHourlyResearchReport();
        continue;
      }

      if (isBacktestQuery(txt)) {
        await sendInternalHistoryReport();
        continue;
      }

      if (isWinRateQuery(txt)) {
        const total = stats.wins + stats.losses;
        const pct = total > 0 ? ((stats.wins / total) * 100).toFixed(1) : "0.0";
        await sendTelegram(`אחוז ההצלחה כרגע הוא ${pct}% (${stats.wins} ניצחונות מתוך ${total} עסקאות).`);
        continue;
      }

      if (isQuickStatusQuery(txt)) {
        const report = await buildDirectStatus();
        await sendTelegram(report);
      } else {
        const answer = await askGemini(txt);
        await sendTelegram(answer);
      }
    }
  } catch (e) {
    if (!e.message.includes("timeout")) {
      console.error("Telegram poll error:", e.message);
    }
  } finally {
    isPollingTelegram = false;
  }
}

async function start() {
  connectBinanceWS();
  await initPolymarket();
  await sendTelegram(
    `🚀 בוט קצוות זולים — שעתי (BTC 1h) עלה בגרסה המעודכנת!\n` +
      `• טווח יעד: $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)} | פער BTC מקס': ±$${MAX_BTC_DISTANCE}\n` +
      `• פקודות זמינות: 'מה המצב', 'בדיקת היסטוריה', 'מחקר שעות', 'ייצוא'.`
  );

  setInterval(runBotLoop, 3000);
  setInterval(pollTelegram, 2000);
}

start();
