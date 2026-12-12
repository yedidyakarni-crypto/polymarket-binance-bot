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

const TG_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const GEMINI_KEY = process.env.GEMINI_API_KEY;
const GEMINI_MODELS = ["gemini-3.5-flash-lite", "gemini-2.5-flash-lite", "gemini-2.5-flash"];

let DRY_RUN = process.env.DRY_RUN !== "false"; // ברירת מחדל: סימולציה מציאותית
let INITIAL_BALANCE = parseFloat(process.env.BET_SIZE_USDC || "50");
let MIN_DIFF_USD = parseFloat(process.env.MIN_DIFF_USD || "55");       // מרחק מינימלי מהפתיחה (בדקת סיום)
let MIN_ENTRY_PRICE = parseFloat(process.env.MIN_ENTRY_PRICE || "0.56"); // מחיר קנייה מינימלי
let MAX_ENTRY_PRICE = parseFloat(process.env.MAX_ENTRY_PRICE || "0.84"); // מחיר קנייה מקסימלי
let MAX_SECONDS_LEFT = 130; // כניסה ב-2 דקות ו-10 שניות האחרונות של הנר
let MIN_SECONDS_LEFT = 20;  // לא נכנסים ב-20 השניות האחרונות
let RISK_PCT = parseFloat(process.env.RISK_PCT || "0.20");               // 20% מהיתרה לעסקה
let MAX_BET_USDC = parseFloat(process.env.MAX_BET_USDC || "30");

let isPaused = false;
let isScanning = false;

let liveBtcPrice = null;
let lastBtcUpdateMs = 0;
let wsIndex = 0;
let wsConnected = false;

const strikeCache = new Map();
const processedMarkets = new Set();
const skipLogByMarket = new Map();
const tradeHistory = [];

let activePosition = null;
let virtualBalance = INITIAL_BALANCE;
let wins = 0;
let losses = 0;
let chatId = process.env.TELEGRAM_CHAT_ID || null;
let lastUpdateId = 0;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function logTrade(text) {
  const time = new Date().toLocaleTimeString("he-IL", { hour: "2-digit", minute: "2-digit" });
  tradeHistory.push(`[${time}] ${text}`);
  if (tradeHistory.length > 50) tradeHistory.shift();
}

function recordSkip(marketId, windowStr, reasonText) {
  const time = new Date().toLocaleTimeString("he-IL", { hour: "2-digit", minute: "2-digit" });
  skipLogByMarket.set(marketId, `[${time}] דילוג [${windowStr}]: ${reasonText}`);
  if (skipLogByMarket.size > 30) {
    const firstKey = skipLogByMarket.keys().next().value;
    skipLogByMarket.delete(firstKey);
  }
}

async function sendTelegram(text, retries = 4) {
  if (!TG_TOKEN || !chatId) return false;
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      await axios.post(
        `https://api.telegram.org/bot${TG_TOKEN}/sendMessage`,
        { chat_id: chatId, text },
        { timeout: 8000 }
      );
      return true;
    } catch (err) {
      if (attempt < retries) await sleep(1500 * attempt);
    }
  }
  return false;
}

function connectBinanceWs() {
  const url = BINANCE_WS_URLS[wsIndex % BINANCE_WS_URLS.length];
  wsIndex++;
  const ws = new WebSocket(url);

  ws.on("open", () => {
    wsConnected = true;
    console.log("Connected to Binance live stream:", url);
  });

  ws.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw);
      if (msg.p) {
        liveBtcPrice = parseFloat(msg.p);
        lastBtcUpdateMs = Date.now();
      }
    } catch (_) {}
  });

  ws.on("close", () => {
    wsConnected = false;
    setTimeout(connectBinanceWs, 2000);
  });

  ws.on("error", () => {
    wsConnected = false;
    try { ws.close(); } catch (_) {}
  });
}

async function ensureFreshBtcPrice() {
  if (liveBtcPrice && Date.now() - lastBtcUpdateMs < 3000) {
    return liveBtcPrice;
  }
  try {
    const { data } = await axios.get(`${BINANCE_REST}/ticker/price`, {
      params: { symbol: "BTCUSDT" },
      timeout: 3000,
    });
    if (data?.price) {
      liveBtcPrice = parseFloat(data.price);
      lastBtcUpdateMs = Date.now();
    }
  } catch (_) {}
  return liveBtcPrice;
}

async function getCandleStrikePrice(bucketSec) {
  if (strikeCache.has(bucketSec)) return strikeCache.get(bucketSec);
  try {
    const { data } = await axios.get(`${BINANCE_REST}/klines`, {
      params: {
        symbol: "BTCUSDT",
        interval: "5m",
        startTime: bucketSec * 1000,
        limit: 1,
      },
      timeout: 3500,
    });
    if (Array.isArray(data) && data.length > 0 && data[0][1]) {
      const openPrice = parseFloat(data[0][1]);
      strikeCache.set(bucketSec, openPrice);
      if (strikeCache.size > 30) {
        const oldest = strikeCache.keys().next().value;
        strikeCache.delete(oldest);
      }
      return openPrice;
    }
  } catch (_) {}
  return null;
}

function extractWindow(question) {
  const timeMatch = question.match(/(\d{1,2}:\d{2}[AP]M-\d{1,2}:\d{2}[AP]M)/i);
  return timeMatch ? timeMatch[1] : "";
}

function sideToHeb(outcome) {
  return outcome === "Up" ? "עלייה ⬆️" : outcome === "Down" ? "ירידה ⬇️" : outcome;
}

function getBetBudget() {
  const raw = +(virtualBalance * RISK_PCT).toFixed(2);
  return Math.min(MAX_BET_USDC, Math.max(2, raw));
}

function buildDirectStatus() {
  const nowSec = Math.floor(Date.now() / 1000);
  const currentBucket = Math.floor(nowSec / 300) * 300;
  const strike = strikeCache.get(currentBucket);

  let btcLine = "ממתין לנתוני Binance...";
  if (liveBtcPrice) {
    if (strike) {
      const diff = liveBtcPrice - strike;
      const sign = diff >= 0 ? "+" : "";
      btcLine = `$${liveBtcPrice.toLocaleString("en-US", { minimumFractionDigits: 2 })} (פתיחת נר: $${strike.toLocaleString("en-US", { minimumFractionDigits: 2 })} | פער: ${sign}$${diff.toFixed(2)})`;
    } else {
      btcLine = `$${liveBtcPrice.toLocaleString("en-US", { minimumFractionDigits: 2 })} (${wsConnected ? "מחובר חי" : "גיבוי REST"})`;
    }
  }

  let posLine = "אין עסקה פתוחה כרגע.";
  if (activePosition) {
    posLine = `עסקה פתוחה [${activePosition.windowStr}]: ${sideToHeb(activePosition.outcome)} ב-$${activePosition.avgPrice.toFixed(3)} ($${activePosition.totalSpent.toFixed(2)}, ${activePosition.shares} מניות)`;
  }

  const recentSkips = Array.from(skipLogByMarket.values()).slice(-3).join("\n") || "אין דילוגים אחרונים.";
  const recentTrades = tradeHistory.slice(-4).join("\n") || "טרם הסתיימו עסקאות בהפעלה הנוכחית.";

  return (
    `📊 מצב בוט מומנטום Binance -> Polymarket (BTC 5m):\n` +
    `• מצב: ${DRY_RUN ? "סימולציה מציאותית (כולל עמלת Taker)" : "כסף אמיתי"} | ${isPaused ? "מושהה ⏸️" : "פעיל 🟢"}\n` +
    `• ביטקוין חי (Binance): ${btcLine}\n` +
    `• סינון כניסה: מרחק מינימלי ±$${MIN_DIFF_USD} (בדקת סיום) | טווח מחיר $${MIN_ENTRY_PRICE}-$${MAX_ENTRY_PRICE}\n` +
    `• גודל עסקה: $${getBetBudget().toFixed(2)} (${Math.round(RISK_PCT * 100)}% מהיתרה) | יתרה: $${virtualBalance.toFixed(2)}\n` +
    `• מאזן: ${wins} ניצחונות / ${losses} הפסדים\n` +
    `• ${posLine}\n` +
    `• 3 דילוגים אחרונים:\n${recentSkips}\n` +
    `• עסקאות אחרונות:\n${recentTrades}`
  );
}

function isQuickStatusQuery(text) {
  const clean = text.trim();
  const statusWords = ["מה המצב", "סטטוס", "יתרה", "מאזן", "היסטוריה", "מה קורה", "עדכון", "דוח"];
  const actionWords = ["שנה", "תשנה", "הגדר", "עצור", "השהה", "המשך", "הפעל", "תעצור", "תמשיך"];
  return statusWords.some((w) => clean.includes(w)) && !actionWords.some((w) => clean.includes(w));
}

async function askGemini(userQuestion) {
  if (isQuickStatusQuery(userQuestion) || !GEMINI_KEY) {
    return buildDirectStatus();
  }

  const recentSkips = Array.from(skipLogByMarket.values()).slice(-8).join("\n") || "אין.";
  const systemContext = `אתה העוזר של בוט המומנטום החי (Binance -> Polymarket BTC 5m) של ידידיה. ענה בעברית קצרה וברורה לפי הנתונים:
- מצב: ${DRY_RUN ? "סימולציה מציאותית" : "כסף אמיתי"} | ${isPaused ? "מושהה" : "פעיל"}
- מחיר BTC חי: ${liveBtcPrice ? `$${liveBtcPrice}` : "לא זמין"}
- מרחק מינימלי מהפתיחה (בדקת סיום): ±$${MIN_DIFF_USD}
- טווח מחירי קנייה: $${MIN_ENTRY_PRICE}-$${MAX_ENTRY_PRICE} | סיכון לעסקה: ${Math.round(RISK_PCT * 100)}%
- יתרה: $${virtualBalance.toFixed(2)} | מאזן: ${wins} ניצחונות / ${losses} הפסדים
- דילוגים אחרונים:
${recentSkips}
- עסקאות אחרונות:
${tradeHistory.slice(-15).join("\n") || "אין עדיין."}

אם המשתמש מבקש לשנות הגדרה, הוסף בסוף:
ACTION:DIFF=65 (שינוי מרחק מינימלי בדולרים מהפתיחה)
ACTION:MAXPRICE=0.82 (שינוי מחיר קנייה מקסימלי)
ACTION:MINPRICE=0.58 (שינוי מחיר קנייה מינימלי)
ACTION:RISK=25 (שינוי אחוז סיכון לעסקה)
ACTION:PAUSE=true או ACTION:PAUSE=false`;

  for (const model of GEMINI_MODELS) {
    try {
      const { data } = await axios.post(
        `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${GEMINI_KEY}`,
        { contents: [{ role: "user", parts: [{ text: `${systemContext}\n\nשאלת המשתמש: ${userQuestion}` }] }] },
        { timeout: 6000 }
      );

      let reply = data?.candidates?.[0]?.content?.parts?.[0]?.text;
      if (!reply) continue;

      const diffMatch = reply.match(/ACTION:DIFF=(\d+(\.\d+)?)/);
      if (diffMatch) {
        MIN_DIFF_USD = Math.min(300, Math.max(20, parseFloat(diffMatch[1])));
        reply = reply.replace(diffMatch[0], "").trim();
      }
      const maxPMatch = reply.match(/ACTION:MAXPRICE=(0\.\d+)/);
      if (maxPMatch) {
        MAX_ENTRY_PRICE = Math.min(0.95, Math.max(0.60, parseFloat(maxPMatch[1])));
        reply = reply.replace(maxPMatch[0], "").trim();
      }
      const minPMatch = reply.match(/ACTION:MINPRICE=(0\.\d+)/);
      if (minPMatch) {
        MIN_ENTRY_PRICE = Math.min(0.80, Math.max(0.51, parseFloat(minPMatch[1])));
        reply = reply.replace(minPMatch[0], "").trim();
      }
      const riskMatch = reply.match(/ACTION:RISK=(\d+(\.\d+)?)/);
      if (riskMatch) {
        RISK_PCT = Math.min(0.50, Math.max(0.05, parseFloat(riskMatch[1]) / 100));
        reply = reply.replace(riskMatch[0], "").trim();
      }
      const pauseMatch = reply.match(/ACTION:PAUSE=(true|false)/);
      if (pauseMatch) {
        isPaused = pauseMatch[1] === "true";
        reply = reply.replace(pauseMatch[0], "").trim();
      }

      return reply;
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
          `🚀 בוט המומנטום החי (Binance -> Polymarket) עלה לאוויר!\n` +
          `• מקור נתונים: מחיר BTC/USDT חי מ-Binance מול מחיר פתיחת הנר\n` +
          `• תנאי כניסה: תנועה ברורה של ±$${MIN_DIFF_USD}+ ומחיר שוק $${MIN_ENTRY_PRICE}-$${MAX_ENTRY_PRICE}\n` +
          `• שלח "מה המצב" בכל רגע לבדיקת מחיר ה-BTC החי, היתרה והעסקאות.`
        );
        if (msg.text === "/start") continue;
      }

      const answer = await askGemini(msg.text);
      await sendTelegram(answer);
    }
  } catch (_) {}
}

async function initClient() {
  const wallet = new ethers.Wallet(process.env.PRIVATE_KEY);
  const tempClient = new ClobClient(HOST, CHAIN_ID, wallet);
  const apiCreds = await tempClient.createOrDeriveApiKey();
  return new ClobClient(HOST, CHAIN_ID, wallet, apiCreds, 1, process.env.FUNDER_ADDRESS);
}

async function getActiveBtc5MinMarket(bucketSec) {
  const slug = `btc-updown-5m-${bucketSec}`;
  try {
    const { data } = await axios.get(`${GAMMA_API}/events`, { params: { slug }, timeout: 4000 });
    if (Array.isArray(data) && data.length > 0 && data[0].markets?.length > 0) {
      return data[0].markets[0];
    }
  } catch (_) {}
  return null;
}

async function getUnifiedBookAsks(tokenID, oppositeTokenID) {
  const [bookRes, oppRes] = await Promise.all([
    axios.get(`${HOST}/book`, { params: { token_id: tokenID }, timeout: 4000 }).catch(() => ({ data: {} })),
    axios.get(`${HOST}/book`, { params: { token_id: oppositeTokenID }, timeout: 4000 }).catch(() => ({ data: {} })),
  ]);

  const directAsks = (bookRes.data?.asks || []).map((a) => ({
    price: parseFloat(a.price),
    size: parseFloat(a.size),
  }));

  const mirroredAsks = (oppRes.data?.bids || []).map((b) => ({
    price: +(1 - parseFloat(b.price)).toFixed(3),
    size: parseFloat(b.size),
  }));

  return [...directAsks, ...mirroredAsks]
    .filter((a) => a.price > 0 && a.price < 1 && a.size > 0)
    .sort((a, b) => a.price - b.price);
}

async function manageActivePosition() {
  if (!activePosition) return;
  const pos = activePosition;

  if (Date.now() < pos.endMs + 8000) return;

  try {
    const { data } = await axios.get(`${GAMMA_API}/events`, { params: { slug: pos.slug }, timeout: 4000 });
    const market = data?.[0]?.markets?.[0];
    if (!market) return;

    const prices = JSON.parse(market.outcomePrices || "[]").map(Number);
    if (market.closed || prices[0] >= 0.99 || prices[0] <= 0.01) {
      const won = prices[pos.outcomeIndex] >= 0.99;
      activePosition = null;

      if (won) {
        const payout = +(pos.shares * 1.0).toFixed(2);
        const netProfit = +(payout - pos.totalSpent).toFixed(2);
        virtualBalance = +(virtualBalance + payout).toFixed(2);
        wins++;
        const msg =
          `🏆 ניצחון [${pos.windowStr}]: ${sideToHeb(pos.outcome)}\n` +
          `• השקעה: $${pos.totalSpent.toFixed(2)} | פדיון: $${payout.toFixed(2)} | רווח נקי: +$${netProfit.toFixed(2)}\n` +
          `• מאזן: ${wins} ניצחונות / ${losses} הפסדים | יתרה: $${virtualBalance.toFixed(2)}`;
        console.log("\n" + msg);
        logTrade(`ניצחון [${pos.windowStr}] (${sideToHeb(pos.outcome)}): +$${netProfit.toFixed(2)} | יתרה: $${virtualBalance.toFixed(2)}`);
        await sendTelegram(msg);
      } else {
        losses++;
        const msg =
          `❌ הפסד [${pos.windowStr}]: ${sideToHeb(pos.outcome)} (השוק התהפך בסיום)\n` +
          `• הפסד נקי: -$${pos.totalSpent.toFixed(2)}\n` +
          `• מאזן: ${wins} ניצחונות / ${losses} הפסדים | יתרה: $${virtualBalance.toFixed(2)}`;
        console.log("\n" + msg);
        logTrade(`הפסד [${pos.windowStr}] (${sideToHeb(pos.outcome)}): -$${pos.totalSpent.toFixed(2)} | יתרה: $${virtualBalance.toFixed(2)}`);
        await sendTelegram(msg);
      }
    }
  } catch (_) {}
}

async function scanAndTrade(client) {
  if (isScanning) return;
  isScanning = true;

  try {
    await manageActivePosition();
    if (isPaused || activePosition) return;

    const btcPrice = await ensureFreshBtcPrice();
    if (!btcPrice) return;

    const nowSec = Math.floor(Date.now() / 1000);
    const currentBucket = Math.floor(nowSec / 300) * 300;
    const strikePrice = await getCandleStrikePrice(currentBucket);
    if (!strikePrice) return;

    const market = await getActiveBtc5MinMarket(currentBucket);
    if (!market || !market.active || market.closed || processedMarkets.has(market.id)) return;

    const endMs = new Date(market.endDate).getTime();
    const secondsLeft = (endMs - Date.now()) / 1000;
    if (secondsLeft > MAX_SECONDS_LEFT || secondsLeft < MIN_SECONDS_LEFT) return;

    const windowStr = extractWindow(market.question);
    const diff = +(btcPrice - strikePrice).toFixed(2);
    const absDiff = Math.abs(diff);

    // דרישת מרחק מותאמת לזמן שנותר: ככל שנותר יותר זמן, נדרשת תנועה גדולה יותר
    const requiredDiff = +(MIN_DIFF_USD * Math.sqrt(Math.max(20, secondsLeft) / 60)).toFixed(2);

    if (absDiff < requiredDiff) {
      recordSkip(
        market.id,
        windowStr,
        `תנועת BTC קטנה מדי (${diff >= 0 ? "+" : ""}$${diff.toFixed(0)} מול יעד ±$${requiredDiff.toFixed(0)})`
      );
      return;
    }

    const tokenIds = JSON.parse(market.clobTokenIds || "[]");
    const outcomes = JSON.parse(market.outcomes || "[]");
    if (tokenIds.length < 2) return;

    const targetSideName = diff > 0 ? "Up" : "Down";
    const targetIndex = outcomes.findIndex((o) => o.toLowerCase() === targetSideName.toLowerCase());
    if (targetIndex === -1) return;
    const oppIndex = targetIndex === 0 ? 1 : 0;

    const asks = await getUnifiedBookAsks(tokenIds[targetIndex], tokenIds[oppIndex]);
    const bestAsk = asks[0]?.price || 1;

    if (bestAsk > MAX_ENTRY_PRICE) {
      recordSkip(
        market.id,
        windowStr,
        `${sideToHeb(outcomes[targetIndex])} יקר מדי ($${bestAsk.toFixed(2)} > $${MAX_ENTRY_PRICE}) — Polymarket כבר עדכן מחיר`
      );
      return;
    }

    if (bestAsk < MIN_ENTRY_PRICE) {
      recordSkip(
        market.id,
        windowStr,
        `${sideToHeb(outcomes[targetIndex])} זול מדי ($${bestAsk.toFixed(2)} < $${MIN_ENTRY_PRICE}) — חוסר התאמה מול הפתיחה`
      );
      return;
    }

    const budgetUSDC = getBetBudget();
    if (DRY_RUN && virtualBalance < budgetUSDC) {
      recordSkip(market.id, windowStr, `יתרה נמוכה מדי ($${virtualBalance.toFixed(2)})`);
      return;
    }

    // הדמיית השהיית רשת מציאותית (600ms) ואימות מחיר חוזר
    if (DRY_RUN) {
      await sleep(600);
      const reBtc = await ensureFreshBtcPrice();
      const reDiff = reBtc - strikePrice;
      if ((diff > 0 && reDiff < requiredDiff) || (diff < 0 && -reDiff < requiredDiff)) {
        recordSkip(market.id, windowStr, `הביטקוין חזר אחורה בזמן ההשהיה`);
        return;
      }
    }

    const finalAsks = await getUnifiedBookAsks(tokenIds[targetIndex], tokenIds[oppIndex]);
    const validAsks = finalAsks.filter((a) => a.price <= MAX_ENTRY_PRICE);
    if (validAsks.length === 0) {
      recordSkip(market.id, windowStr, `המחיר ברח מעל $${MAX_ENTRY_PRICE} בזמן הביצוע`);
      return;
    }

    let remainingUSDC = budgetUSDC;
    let totalShares = 0;
    let grossSpent = 0;

    for (const level of validAsks) {
      if (remainingUSDC <= 0.05) break;
      const maxShares = remainingUSDC / level.price;
      const takeShares = Math.min(level.size, maxShares);
      const cost = takeShares * level.price;
      totalShares += takeShares;
      grossSpent += cost;
      remainingUSDC -= cost;
    }

    if (grossSpent < 1.0) return;

    const avgPrice = +(grossSpent / totalShares).toFixed(4);
    const takerFee = +(grossSpent * 0.25 * Math.pow(avgPrice * (1 - avgPrice), 2)).toFixed(4);
    const totalSpent = +(grossSpent + takerFee).toFixed(2);
    const sharesRounded = +totalShares.toFixed(2);

    if (sharesRounded - totalSpent < 0.10) {
      recordSkip(market.id, windowStr, `רווח צפוי אפסי אחרי עמלת Taker`);
      return;
    }

    processedMarkets.add(market.id);
    skipLogByMarket.delete(market.id);

    if (DRY_RUN) {
      virtualBalance = +(virtualBalance - totalSpent).toFixed(2);
    }

    activePosition = {
      marketId: market.id,
      slug: market.slug,
      windowStr,
      endMs,
      outcome: outcomes[targetIndex],
      outcomeIndex: targetIndex,
      shares: sharesRounded,
      avgPrice,
      totalSpent,
    };

    const msg =
      `⚡ זיהיתי תנועה ב-Binance ונכנסתי [${windowStr}]:\n` +
      `• BTC חי: $${btcPrice.toFixed(2)} (פתיחה: $${strikePrice.toFixed(2)} | פער: ${diff >= 0 ? "+" : ""}$${diff.toFixed(2)})\n` +
      `• פעולה: קניית ${sideToHeb(outcomes[targetIndex])} ב-$${avgPrice.toFixed(3)} (כולל עמלה: $${totalSpent.toFixed(2)}, ${sharesRounded} מניות)\n` +
      `• נותרו לסגירה: ${Math.round(secondsLeft)} שניות | רווח צפוי בניצחון: +$${(sharesRounded - totalSpent).toFixed(2)}`;
    console.log("\n" + msg);
    await sendTelegram(msg);
  } finally {
    isScanning = false;
  }
}

http.createServer((_, res) => res.end("Polymarket Binance Edge Bot OK")).listen(process.env.PORT || 3000);

(async () => {
  console.log("Starting Binance -> Polymarket Momentum Edge Bot...");
  connectBinanceWs();

  (async function tgLoop() {
    await pollTelegram();
    setTimeout(tgLoop, 1500);
  })();

  let client = null;
  if (!DRY_RUN) {
    client = await initClient().catch((e) => {
      console.error("CLOB init error:", e.message);
      return null;
    });
  }

  setInterval(() => {
    scanAndTrade(client).catch((e) => console.error("Scan error:", e.message));
  }, 1500);
})();
