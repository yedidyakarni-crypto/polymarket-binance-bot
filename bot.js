require("dotenv").config();
const http = require("http");
const axios = require("axios");
const WebSocket = require("ws");
const { ethers } = require("ethers");
const { ClobClient, Side, OrderType } = require("@polymarket/clob-client");

const HOST = "https://clob.polymarket.com";
const GAMMA_API = "https://gamma-api.polymarket.com";
const BINANCE_REST = "https://data-api.binance.vision/api/v3";
const BINANCE_WS_URLS = [
  "wss://data-stream.binance.vision/ws/btcusdt@trade",
  "wss://stream.binance.com:9443/ws/btcusdt@trade",
];
const CHAIN_ID = 137;
const BUCKET_SECONDS = 3600; // שוק שעתי (3600 שניות)

const TG_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const GEMINI_KEY = process.env.GEMINI_API_KEY;
const GEMINI_MODELS = ["gemini-2.5-flash-lite", "gemini-2.5-flash"];

let DRY_RUN = process.env.DRY_RUN !== "false"; // סימולציה מחמירה ומציאותית
let INITIAL_BALANCE = parseFloat(process.env.BET_SIZE_USDC || "50");

// פרמטרים מותאמים לשוק BTC שעתי (1h) באסטרטגיית קצוות זולים
let MIN_CHEAP_PRICE = parseFloat(process.env.MIN_CHEAP_PRICE || "0.12");
let MAX_CHEAP_PRICE = parseFloat(process.env.MAX_CHEAP_PRICE || "0.18");
let MAX_BTC_DISTANCE = parseFloat(process.env.MAX_BTC_DISTANCE || "250");     // מותאם לתנודתיות של שעה (±$250)
let ENTRY_MIN_SECONDS = parseInt(process.env.ENTRY_MIN_SECONDS || "900", 10); // לא נכנסים ב-15 הדקות האחרונות
let ENTRY_MAX_SECONDS = parseInt(process.env.ENTRY_MAX_SECONDS || "2880", 10); // מחכים 12 דקות מתחילת השעה
let FIXED_BET_USDC = parseFloat(process.env.FIXED_BET_USDC || "2.0");
let TAKE_PROFIT_BID = parseFloat(process.env.TAKE_PROFIT_BID || "0.65");

// הגדרות ריאליזם מחמיר לסימולציה
const SIM_LATENCY_MS = 600;
const TAKER_FEE_RATE = 0.015;

let isPaused = false;
let isScanning = false;

let liveBtcPrice = null;
let lastBtcUpdateMs = 0;
let wsIndex = 0;
let wsConnected = false;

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
};

let activePosition = null;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function formatTimeIL() {
  return new Date().toLocaleTimeString("he-IL", {
    timeZone: "Asia/Jerusalem",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function getHourWindowLabel(bucketStartSec) {
  const startDate = new Date(bucketStartSec * 1000);
  const endDate = new Date((bucketStartSec + BUCKET_SECONDS) * 1000);
  const opts = { timeZone: "America/New_York", hour: "numeric", minute: "2-digit", hour12: true };
  const s = startDate.toLocaleTimeString("en-US", opts).replace(" ", "");
  const e = endDate.toLocaleTimeString("en-US", opts).replace(" ", "");
  return `${s}-${e} ET`;
}

// בניית ה-Slug הרשמי של Polymarket לשוקי BTC 1h לפי שעון ניו-יורק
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

const PORT = process.env.PORT || 3000;
http
  .createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Polymarket Strict Realistic Cheap-Edge Bot (BTC 1h) is running.\n");
  })
  .listen(PORT, () => console.log(`HTTP server listening on port ${PORT}`));

async function sendTelegram(text) {
  if (!TG_TOKEN || !chatId) return;
  try {
    await axios.post(
      `https://api.telegram.org/bot${TG_TOKEN}/sendMessage`,
      { chat_id: chatId, text },
      { timeout: 5000 }
    );
  } catch (e) {
    console.error("Telegram send error:", e.message);
  }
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

function parseEventMarket(event, bucketStartSec) {
  if (!event || !Array.isArray(event.markets) || event.markets.length === 0) return null;
  const market = event.markets[0];
  let outcomes = market.outcomes;
  let tokenIds = market.clobTokenIds;

  if (typeof outcomes === "string") outcomes = JSON.parse(outcomes);
  if (typeof tokenIds === "string") tokenIds = JSON.parse(tokenIds);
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
    upToken,
    downToken,
    bucketStartSec,
    bucketEndSec: bucketStartSec + BUCKET_SECONDS,
  };
}

async function fetchActiveHourlyMarket(bucketStartSec) {
  const slug = buildHourlySlug(bucketStartSec);
  try {
    const res = await axios.get(`${GAMMA_API}/events?slug=${slug}`, { timeout: 4000 });
    const event = Array.isArray(res.data) ? res.data[0] : null;
    const parsed = parseEventMarket(event, bucketStartSec);
    if (parsed) return parsed;
  } catch (_) {}

  // גיבוי: חיפוש בין אירועי Bitcoin Up or Down הפעילים שמסתיימים בסוף השעה הנוכחית
  try {
    const targetEndIso = new Date((bucketStartSec + BUCKET_SECONDS) * 1000).toISOString();
    const res = await axios.get(`${GAMMA_API}/events?active=true&closed=false&limit=50`, { timeout: 4500 });
    const events = Array.isArray(res.data) ? res.data : [];
    for (const ev of events) {
      if (
        ev.slug &&
        ev.slug.startsWith("bitcoin-up-or-down-") &&
        ev.slug.endsWith("-et") &&
        ev.endDate &&
        ev.endDate.startsWith(targetEndIso.slice(0, 16))
      ) {
        const parsed = parseEventMarket(ev, bucketStartSec);
        if (parsed) return parsed;
      }
    }
  } catch (_) {}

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

    return {
      bestBid,
      bestBidSize,
      bestAsk,
      bestAskSize,
      bids: rawBids,
      asks: rawAsks,
    };
  } catch (_) {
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
    console.log("Running BTC 1h bot in STRICT REALISTIC DRY_RUN simulation mode.");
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

async function settleExpiredPosition(pos) {
  if (!pos.filled) {
    await cancelOrderSafe(pos.orderId);
    stats.virtualBalance += pos.cost;
    stats.missedFills++;
    addRecentSkip(`פספוס מילוי [${pos.window}]: התור ב-$${pos.limitPrice.toFixed(2)} לא התמלא`);
    return;
  }

  const openPrice = await getBucketOpenPrice(pos.bucketStartSec);
  const closePrice = await getLiveBtcPrice();
  const isUpWinner = closePrice !== null && openPrice !== null ? closePrice >= openPrice : true;
  const winLabel = isUpWinner ? "עלייה ⬆️" : "ירידה ⬇️";
  const sideLabel = pos.side === "UP" ? "עלייה ⬆️" : "ירידה ⬇️";
  const won = (pos.side === "UP" && isUpWinner) || (pos.side === "DOWN" && !isUpWinner);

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
    addRecentTrade(`הפסד שעתי [${pos.window}]: -$${pos.cost.toFixed(2)} | יתרה: $${stats.virtualBalance.toFixed(2)}`);
    await sendTelegram(
      `❌ הפסד מבוקר שעתי [${pos.window}]:\n` +
        `• החזקת ${sideLabel} ב-$${pos.limitPrice.toFixed(2)} — השוק נשאר ב-${winLabel}\n` +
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

    // 1. סגירת פוזיציה משעה שהסתיימה
    if (activePosition && nowSec >= activePosition.bucketEndSec) {
      const finishedPos = activePosition;
      activePosition = null;
      await settleExpiredPosition(finishedPos);
    }

    // 2. ניהול פקודה או פוזיציה פתוחה בתוך השעה הנוכחית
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
          // מבטלים פקודה שלא התמלאה 5 דקות לסיום השעה
          await cancelOrderSafe(activePosition.orderId);
          stats.virtualBalance += activePosition.cost;
          stats.missedFills++;
          addRecentSkip(`בוטל [${activePosition.window}]: פקודה ב-$${activePosition.limitPrice.toFixed(2)} לא עברה תור בזמן`);
          activePosition = null;
        }
        return;
      }

      // מימוש רווח מוקדם (Take-Profit) עם חישוב Slippage אמיתי בספר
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

    // 3. סריקת הזדמנות לקניית קצה זול בשעה הנוכחית
    if (!activePosition && secondsLeft >= ENTRY_MIN_SECONDS && secondsLeft <= ENTRY_MAX_SECONDS) {
      const btcNow = await getLiveBtcPrice();
      const btcOpen = await getBucketOpenPrice(currentBucketStart);
      if (!btcNow || !btcOpen) return;

      const btcDiff = Math.abs(btcNow - btcOpen);
      if (btcDiff > MAX_BTC_DISTANCE) {
        addRecentSkip(
          `דילוג [${getHourWindowLabel(currentBucketStart)}]: תנועת BTC חדה מדי ($${btcDiff.toFixed(0)} > $${MAX_BTC_DISTANCE})`
        );
        return;
      }

      const market = await fetchActiveHourlyMarket(currentBucketStart);
      if (!market) return;

      const upBook = await getFullOrderBook(market.upToken);
      const downBook = await getFullOrderBook(market.downToken);
      if (!upBook || !downBook) return;

      let candidate = null;
      if (upBook.bestAsk >= MIN_CHEAP_PRICE && upBook.bestAsk <= MAX_CHEAP_PRICE) {
        candidate = { side: "UP", tokenId: market.upToken, ask: upBook.bestAsk };
      } else if (downBook.bestAsk >= MIN_CHEAP_PRICE && downBook.bestAsk <= MAX_CHEAP_PRICE) {
        candidate = { side: "DOWN", tokenId: market.downToken, ask: downBook.bestAsk };
      }

      if (!candidate) return;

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
        bucketStartSec: currentBucketStart,
        bucketEndSec,
        window: windowLabel,
        side: candidate.side,
        tokenId: candidate.tokenId,
        limitPrice,
        shares,
        cost: totalCost,
        orderId: order.orderID,
        filled: false,
        touchTicks: 0,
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

async function buildDirectStatus() {
  const btcNow = await getLiveBtcPrice();
  const nowSec = Math.floor(Date.now() / 1000);
  const currentBucketStart = Math.floor(nowSec / BUCKET_SECONDS) * BUCKET_SECONDS;
  const btcOpen = await getBucketOpenPrice(currentBucketStart);
  const diff = btcNow && btcOpen ? btcNow - btcOpen : null;
  const diffStr = diff !== null ? `${diff >= 0 ? "+" : ""}$${diff.toFixed(2)}` : "לא זמין";

  const modeStr = DRY_RUN ? "סימולציה מחמירה (Latency + Slippage + Queue)" : "מסחר אמיתי (LIVE)";
  const stateStr = isPaused ? "מושהה ⏸️" : "פעיל 🟢";
  const totalTrades = stats.wins + stats.losses;
  const winRate = totalTrades > 0 ? ((stats.wins / totalTrades) * 100).toFixed(1) : "0.0";
  const minsLeftHour = Math.floor((currentBucketStart + BUCKET_SECONDS - nowSec) / 60);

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
    `• ביטקוין חי: $${btcNow ? btcNow.toFixed(2) : "?"} (פתיחת שעה: $${btcOpen ? btcOpen.toFixed(2) : "?"} | פער: ${diffStr})\n` +
    `• אסטרטגיה: קניית קצה זול $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)} (פער BTC מקס' ±$${MAX_BTC_DISTANCE})\n` +
    `• גודל הימור קבוע: $${FIXED_BET_USDC.toFixed(2)} | יתרה זמינה: $${stats.virtualBalance.toFixed(2)}\n` +
    `• מאזן: ${stats.wins} ניצחונות 🚀 | ${stats.losses} הפסדים (${winRate}% הצלחה) | ${stats.missedFills} פספוסי תור\n` +
    `${activeStr}${skipsBlock}${tradesBlock}`
  );
}

function isQuickStatusQuery(text) {
  const clean = text.trim().toLowerCase();
  const statusWords = ["מה המצב", "סטטוס", "דוח", "status"];
  return statusWords.some((w) => clean === w || clean === w + "?");
}

async function askGemini(userQuestion) {
  if (!GEMINI_KEY) return buildDirectStatus();

  const lockedCost = activePosition ? activePosition.cost.toFixed(2) : "0.00";
  const potentialPayout = activePosition ? activePosition.shares.toFixed(2) : "0.00";

  const context = `
אתה העוזר האישי של בוט מסחר באסטרטגיית "קצוות זולים" במצב סימולציה מחמירה על שוקי BTC שעתיים (1h) ב-Polymarket.
נתוני אמת נוכחיים:
- מצב: ${DRY_RUN ? "סימולציה מחמירה" : "מסחר אמיתי"} (${isPaused ? "מושהה" : "פעיל"})
- יתרת מזומן זמינה: $${stats.virtualBalance.toFixed(2)}
- סכום נעול בעסקה כרגע: $${lockedCost} | פדיון צפוי בהיפוך: $${potentialPayout}
- מאזן: ${stats.wins} ניצחונות, ${stats.losses} הפסדים, ${stats.missedFills} פספוסי תור בספר.
ענה בעברית קצרה, ברורה ומדויקת לשאלת המשתמש: "${userQuestion}"
`;

  for (const model of GEMINI_MODELS) {
    try {
      const res = await axios.post(
        `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${GEMINI_KEY}`,
        { contents: [{ parts: [{ text: context }] }] },
        { timeout: 8000 }
      );
      const reply = res.data?.candidates?.[0]?.content?.parts?.[0]?.text;
      if (reply) return reply.trim();
    } catch (_) {}
  }
  return buildDirectStatus();
}

async function pollTelegram() {
  if (!TG_TOKEN) return;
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
          "🎣 בוט Polymarket קצוות זולים — שעתי (BTC 1h) מחובר!\n" +
            `• טווח קנייה: $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)} | פער BTC מקס': ±$${MAX_BTC_DISTANCE}\n` +
            `• סיכון קבוע: $${FIXED_BET_USDC.toFixed(2)} לעסקה (סימולציה מחמירה).\n` +
            "• שלח 'מה המצב' לדוח מלא, 'עצור' להשהיה או 'המשך' להפעלה."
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
  }
}

async function start() {
  connectBinanceWS();
  await initPolymarket();
  await sendTelegram(
    `🚀 בוט קצוות זולים — שעתי (BTC 1h) עלה במצב סימולציה מחמירה!\n` +
      `• טווח יעד: $${MIN_CHEAP_PRICE.toFixed(2)}–$${MAX_CHEAP_PRICE.toFixed(2)} | פער BTC מקס': ±$${MAX_BTC_DISTANCE}\n` +
      `• גודל הימור: $${FIXED_BET_USDC.toFixed(2)} | יתרת התחלה: $${stats.virtualBalance.toFixed(2)}`
  );

  setInterval(runBotLoop, 3000);
  setInterval(pollTelegram, 2000);
}

start();
