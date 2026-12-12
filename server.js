const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');
const pino = require('pino');
const QRCode = require('qrcode');
const jsQR = require('jsqr');
const sharp = require('sharp');
const { PDFDocument, StandardFonts, rgb } = require('pdf-lib');
const ffmpeg = require('fluent-ffmpeg');
const ffmpegPath = require('@ffmpeg-installer/ffmpeg').path;
const { Boom } = require('@hapi/boom');
const baileys = require('@whiskeysockets/baileys');

ffmpeg.setFfmpegPath(ffmpegPath);

let StickerFormatter = null;
try {
  const wsf = require('wa-sticker-formatter');
  StickerFormatter = wsf.Sticker || wsf.default?.Sticker || null;
} catch (_) {
  StickerFormatter = null;
}

const makeWASocket = baileys.default || baileys.makeWASocket;
const {
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion,
  downloadContentFromMessage,
  delay
} = baileys;

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
const SESSION_DIR = path.join(__dirname, 'sessions');
const SONG_API_URL = process.env.SONG_API_URL || '';
const TRANSLATE_API_URL =
  process.env.TRANSLATE_API_URL ||
  'https://api.mymemory.translated.net/get?q=Hello World!&langpair=en|it';
const BOT_STARTED_AT = Date.now();
const BOT_VERSION = '1.7.0';
const PREFIX = '.';
const MAX_CACHE_SIZE = 250;
const MAX_SENT_IDS = 600;
const MAX_LOG_LINES = 40;

// In-memory ring buffer for .logs
const recentLogs = [];
function pushLog(level, args) {
  const line = `[${new Date().toISOString()}] [${level}] ${args
    .map((a) => (typeof a === 'string' ? a : a?.stack || a?.message || JSON.stringify(a)))
    .join(' ')}`;
  recentLogs.push(line);
  if (recentLogs.length > MAX_LOG_LINES) {
    recentLogs.shift();
  }
}

const origLog = console.log.bind(console);
const origErr = console.error.bind(console);
console.log = (...args) => {
  pushLog('INFO', args);
  origLog(...args);
};
console.error = (...args) => {
  pushLog('ERROR', args);
  origErr(...args);
};

app.use(express.json());

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.get('/health', (req, res) => {
  res.status(200).json({
    ok: true,
    version: BOT_VERSION,
    botStatus,
    botMode,
    uptimeSec: Math.floor((Date.now() - BOT_STARTED_AT) / 1000),
    cachedMessages: messageCache.size
  });
});

let sock = null;
let botStatus = 'disconnected';
let latestQrDataUrl = null;
let startPromise = null;
let reconnectTimer = null;

let botMode = 'public';

let stickerMeta = {
  pack: 'Hexa Bot',
  author: 'Hexa Web Solutions'
};

const featureFlags = {
  commands: true,
  antidelete: true,
  autostatus: false,
  welcome: true,
  sticker: true,
  toimg: true,
  tovideo: true,
  videonote: true,
  viewonce: true,
  calc: true,
  song: true,
  mp3: true,
  bigtext: true,
  count: true,
  uuid: true,
  hash: true,
  crop: true,
  img2pdf: true,
  invoice: true,
  weather: true,
  worldclock: true,
  wiki: true,
  ytinfo: true,
  pomodoro: true,
  stats: true,
  clearcache: true,
  unit: true,
  fancy: true,
  translate: true,
  qr: true,
  qrread: true,
  tagall: true,
  groupcontrol: true
};

// Keyed by `${chatId}:${msgId}` so DMs and groups never collide (in-memory; resets on restart)
const messageCache = new Map();

// Tracks outgoing bot message IDs so fromMe commands do not trigger reply loops
const sentBotIds = new Set();

// Active Pomodoro timers keyed by `${chatId}:${senderJid}`
const activePomodoros = new Map();

function getCacheKey(chatId, msgId) {
  return `${chatId || 'unknown'}:${msgId || ''}`;
}

function setFeatureFlag(name, mode) {
  const key = String(name || '').toLowerCase();
  if (!(key in featureFlags)) return null;
  if (mode === 'on') {
    featureFlags[key] = true;
    return true;
  }
  if (mode === 'off') {
    featureFlags[key] = false;
    return false;
  }
  return null;
}

function recordSentMessage(sent) {
  const id = sent?.key?.id;
  if (!id) return;
  sentBotIds.add(id);
  if (sentBotIds.size > MAX_SENT_IDS) {
    const oldest = sentBotIds.values().next().value;
    sentBotIds.delete(oldest);
  }
}

async function sendBotMessage(jid, content, options = {}) {
  if (!sock) return null;
  const sent = await sock.sendMessage(jid, content, options);
  recordSentMessage(sent);
  return sent;
}

function cacheMessage(msg) {
  const chatId = msg?.key?.remoteJid;
  const msgId = msg?.key?.id;
  if (!chatId || !msgId || !msg?.message) return;
  if (msg.message.protocolMessage) return;

  const cacheKey = getCacheKey(chatId, msgId);
  if (messageCache.has(cacheKey)) {
    messageCache.delete(cacheKey);
  }
  if (messageCache.size >= MAX_CACHE_SIZE) {
    const oldestKey = messageCache.keys().next().value;
    messageCache.delete(oldestKey);
  }
  messageCache.set(cacheKey, msg);
}

function setStatus(nextStatus, detail = '') {
  botStatus = nextStatus;
  io.emit('bot-status', {
    status: botStatus,
    detail,
    hasQr: Boolean(latestQrDataUrl)
  });
}

async function waitForSocketOpen(timeoutMs = 12000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (sock && sock.ws && sock.ws.readyState === 1) {
      return true;
    }
    await delay(250);
  }
  return false;
}

function scheduleReconnect(delayMs = 2500) {
  if (reconnectTimer) return;
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    startBot().catch((err) => console.error('Reconnect error:', err));
  }, delayMs);
}

async function requestPairingSafe(rawNumber, retries = 3) {
  const cleanNumber = String(rawNumber || '').replace(/\D/g, '');
  if (!cleanNumber) {
    throw new Error('Please enter a valid phone number with country code (e.g. 94774075773).');
  }

  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      if (!sock) {
        await startBot();
      }
      const ready = await waitForSocketOpen(12000);
      if (!ready || !sock || typeof sock.requestPairingCode !== 'function') {
        throw new Error('WhatsApp socket is not ready yet.');
      }

      await delay(1500);
      const code = await sock.requestPairingCode(cleanNumber);
      return code;
    } catch (err) {
      const statusCode = err?.output?.statusCode || err?.data?.statusCode;
      const msgText = String(err?.message || '').toLowerCase();
      const isClosed428 = statusCode === 428 || msgText.includes('connection closed');

      console.error(`Pairing attempt ${attempt}/${retries} failed:`, err?.message || err);

      if (attempt === retries) {
        throw err;
      }

      if (isClosed428) {
        setStatus('connecting', 'Connection closed during pairing (428). Retrying...');
        await delay(2000 * attempt);
      } else {
        await delay(1000);
      }
    }
  }
}

async function resetSession() {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  if (sock) {
    try {
      sock.ev.removeAllListeners();
      sock.end(undefined);
    } catch (_) {}
    sock = null;
  }
  latestQrDataUrl = null;
  sentBotIds.clear();
  messageCache.clear();
  if (fs.existsSync(SESSION_DIR)) {
    fs.rmSync(SESSION_DIR, { recursive: true, force: true });
  }
  setStatus('disconnected', 'Session cleared. Starting fresh connection...');
  await startBot();
}

function unwrapInnerMessage(message) {
  if (!message) return null;
  if (message.ephemeralMessage?.message) {
    return unwrapInnerMessage(message.ephemeralMessage.message);
  }
  if (message.viewOnceMessage?.message) {
    return unwrapInnerMessage(message.viewOnceMessage.message);
  }
  if (message.viewOnceMessageV2?.message) {
    return unwrapInnerMessage(message.viewOnceMessageV2.message);
  }
  if (message.viewOnceMessageV2Extension?.message) {
    return unwrapInnerMessage(message.viewOnceMessageV2Extension.message);
  }
  return message;
}

function extractText(message) {
  const inner = unwrapInnerMessage(message);
  if (!inner) return '';
  return (
    inner.conversation ||
    inner.extendedTextMessage?.text ||
    inner.imageMessage?.caption ||
    inner.videoMessage?.caption ||
    inner.ptvMessage?.caption ||
    ''
  ).trim();
}

async function mediaToBuffer(mediaObj, mediaType) {
  const stream = await downloadContentFromMessage(mediaObj, mediaType);
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

async function buildStickerBuffer(imgBuffer) {
  const normalizedWebp = await sharp(imgBuffer)
    .resize(512, 512, {
      fit: 'contain',
      background: { r: 0, g: 0, b: 0, alpha: 0 }
    })
    .webp({ quality: 85 })
    .toBuffer();

  if (StickerFormatter) {
    try {
      const sticker = new StickerFormatter(normalizedWebp, {
        pack: stickerMeta.pack,
        author: stickerMeta.author,
        type: 'full',
        quality: 85
      });
      return await sticker.toBuffer();
    } catch (err) {
      console.error('StickerFormatter metadata error, using sharp WebP:', err?.message || err);
    }
  }

  return normalizedWebp;
}

async function stickerToPngBuffer(stickerBuffer) {
  return await sharp(stickerBuffer, { animated: false }).png().toBuffer();
}

async function decodeQrFromImageBuffer(imgBuffer) {
  const { data, info } = await sharp(imgBuffer)
    .ensureAlpha()
    .raw()
    .toBuffer({ resolveWithObject: true });

  const clamped = new Uint8ClampedArray(data.buffer, data.byteOffset, data.byteLength);
  const decoded = jsQR(clamped, info.width, info.height);
  if (!decoded || !decoded.data) {
    throw new Error('No readable QR code found in that image.');
  }
  return decoded.data;
}

async function webpOrVideoToMp4Buffer(inputBuffer, ext = 'webp') {
  const stamp = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const inPath = path.join(os.tmpdir(), `hexa-vid-in-${stamp}.${ext}`);
  const outPath = path.join(os.tmpdir(), `hexa-vid-out-${stamp}.mp4`);

  await fs.promises.writeFile(inPath, inputBuffer);

  try {
    await new Promise((resolve, reject) => {
      ffmpeg(inPath)
        .outputOptions([
          '-movflags faststart',
          '-pix_fmt yuv420p',
          '-vf scale=trunc(iw/2)*2:trunc(ih/2)*2'
        ])
        .videoCodec('libx264')
        .format('mp4')
        .on('end', resolve)
        .on('error', reject)
        .save(outPath);
    });
    return await fs.promises.readFile(outPath);
  } finally {
    await fs.promises.unlink(inPath).catch(() => {});
    await fs.promises.unlink(outPath).catch(() => {});
  }
}

function parseAspectRatio(ratioStr) {
  const match = String(ratioStr || '')
    .trim()
    .match(/^(\d+(?:\.\d+)?)\s*[:/x]\s*(\d+(?:\.\d+)?)$/i);
  if (!match) return null;
  const w = Number(match[1]);
  const h = Number(match[2]);
  if (!Number.isFinite(w) || !Number.isFinite(h) || w <= 0 || h <= 0) return null;
  return w / h;
}

async function cropImageToRatio(imgBuffer, ratioStr) {
  const targetRatio = parseAspectRatio(ratioStr);
  if (!targetRatio) {
    throw new Error('Invalid ratio. Examples: 1:1, 4:5, 16:9, 9:16');
  }

  const meta = await sharp(imgBuffer).metadata();
  const srcW = meta.width || 1000;
  const srcH = meta.height || 1000;
  const srcRatio = srcW / srcH;

  let cropW = srcW;
  let cropH = srcH;
  if (srcRatio > targetRatio) {
    cropW = Math.max(1, Math.round(srcH * targetRatio));
  } else {
    cropH = Math.max(1, Math.round(srcW / targetRatio));
  }

  const left = Math.max(0, Math.floor((srcW - cropW) / 2));
  const top = Math.max(0, Math.floor((srcH - cropH) / 2));

  return await sharp(imgBuffer)
    .extract({ left, top, width: cropW, height: cropH })
    .jpeg({ quality: 90 })
    .toBuffer();
}

async function imageBufferToPdfBuffer(imgBuffer) {
  const jpegBuf = await sharp(imgBuffer).jpeg({ quality: 90 }).toBuffer();
  const pdfDoc = await PDFDocument.create();
  const embedded = await pdfDoc.embedJpg(jpegBuf);
  const { width, height } = embedded.scale(1);
  const page = pdfDoc.addPage([width, height]);
  page.drawImage(embedded, { x: 0, y: 0, width, height });
  const bytes = await pdfDoc.save();
  return Buffer.from(bytes);
}

async function buildInvoicePdfBuffer({ client, item, amount, invoiceNo }) {
  const pdfDoc = await PDFDocument.create();
  const page = pdfDoc.addPage([595, 842]); // A4
  const fontBold = await pdfDoc.embedFont(StandardFonts.HelveticaBold);
  const fontRegular = await pdfDoc.embedFont(StandardFonts.Helvetica);

  const dark = rgb(0.08, 0.12, 0.18);
  const muted = rgb(0.4, 0.45, 0.52);
  const accent = rgb(0.09, 0.64, 0.29);

  page.drawRectangle({ x: 0, y: 740, width: 595, height: 102, color: dark });
  page.drawText('INVOICE', { x: 48, y: 785, size: 28, font: fontBold, color: rgb(1, 1, 1) });
  page.drawText('Hexa Web Solutions', { x: 48, y: 762, size: 12, font: fontRegular, color: rgb(0.82, 0.87, 0.93) });

  const dateStr = new Date().toISOString().slice(0, 10);
  page.drawText(`Invoice #: ${invoiceNo}`, { x: 390, y: 790, size: 11, font: fontBold, color: rgb(1, 1, 1) });
  page.drawText(`Date: ${dateStr}`, { x: 390, y: 772, size: 11, font: fontRegular, color: rgb(0.82, 0.87, 0.93) });

  page.drawText('BILL TO', { x: 48, y: 695, size: 10, font: fontBold, color: muted });
  page.drawText(client, { x: 48, y: 675, size: 16, font: fontBold, color: dark });

  page.drawRectangle({ x: 48, y: 615, width: 499, height: 32, color: rgb(0.94, 0.96, 0.98) });
  page.drawText('DESCRIPTION', { x: 62, y: 627, size: 10, font: fontBold, color: dark });
  page.drawText('AMOUNT', { x: 455, y: 627, size: 10, font: fontBold, color: dark });

  page.drawText(item, { x: 62, y: 585, size: 12, font: fontRegular, color: dark });
  page.drawText(amount, { x: 455, y: 585, size: 12, font: fontBold, color: dark });

  page.drawLine({
    start: { x: 48, y: 555 },
    end: { x: 547, y: 555 },
    thickness: 1,
    color: rgb(0.85, 0.88, 0.92)
  });

  page.drawText('TOTAL DUE:', { x: 340, y: 525, size: 13, font: fontBold, color: dark });
  page.drawText(amount, { x: 455, y: 525, size: 15, font: fontBold, color: accent });

  page.drawText('Thank you for your business!', { x: 48, y: 110, size: 11, font: fontBold, color: dark });
  page.drawText('Generated by Hexa WhatsApp Bot • hexasolutions.online', {
    x: 48,
    y: 92,
    size: 9,
    font: fontRegular,
    color: muted
  });

  const bytes = await pdfDoc.save();
  return Buffer.from(bytes);
}

async function convertBufferToMp3(inputBuffer, ext = 'mp4') {
  const stamp = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const inPath = path.join(os.tmpdir(), `hexa-in-${stamp}.${ext}`);
  const outPath = path.join(os.tmpdir(), `hexa-out-${stamp}.mp3`);

  await fs.promises.writeFile(inPath, inputBuffer);

  try {
    await new Promise((resolve, reject) => {
      ffmpeg(inPath)
        .noVideo()
        .audioCodec('libmp3lame')
        .audioBitrate('128k')
        .format('mp3')
        .on('end', resolve)
        .on('error', reject)
        .save(outPath);
    });
    return await fs.promises.readFile(outPath);
  } finally {
    await fs.promises.unlink(inPath).catch(() => {});
    await fs.promises.unlink(outPath).catch(() => {});
  }
}

async function fetchSongAudio(query) {
  if (!SONG_API_URL) {
    throw new Error('SONG_API_URL is not configured in environment variables.');
  }

  const endpoint = `${SONG_API_URL}${SONG_API_URL.includes('?') ? '&' : '?'}q=${encodeURIComponent(query)}`;
  const res = await fetch(endpoint);
  if (!res.ok) {
    throw new Error(`Song API responded with status ${res.status}.`);
  }

  const contentType = res.headers.get('content-type') || '';
  if (contentType.includes('audio/') || contentType.includes('application/octet-stream')) {
    const arrBuf = await res.arrayBuffer();
    return { title: query, audioBuffer: Buffer.from(arrBuf) };
  }

  const data = await res.json();
  const audioUrl = data?.audioUrl || data?.downloadUrl || data?.url || data?.result?.url;
  const title = data?.title || data?.result?.title || query;

  if (!audioUrl) {
    throw new Error('Song API did not return a downloadable audio URL.');
  }

  const audioRes = await fetch(audioUrl);
  if (!audioRes.ok) {
    throw new Error(`Failed to download audio file (${audioRes.status}).`);
  }

  const arrBuf = await audioRes.arrayBuffer();
  return { title, audioBuffer: Buffer.from(arrBuf) };
}

async function fetchWeatherByCity(city) {
  const geoUrl = `https://geocoding-api.open-meteo.com/v1/search?name=${encodeURIComponent(city)}&count=1&language=en&format=json`;
  const geoRes = await fetch(geoUrl);
  if (!geoRes.ok) throw new Error('Geocoding service unavailable.');
  const geoData = await geoRes.json();
  const place = geoData?.results?.[0];
  if (!place) throw new Error(`City not found: "${city}".`);

  const wxUrl = `https://api.open-meteo.com/v1/forecast?latitude=${place.latitude}&longitude=${place.longitude}&current=temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code&timezone=auto`;
  const wxRes = await fetch(wxUrl);
  if (!wxRes.ok) throw new Error('Weather forecast service unavailable.');
  const wxData = await wxRes.json();
  const cur = wxData?.current;
  if (!cur) throw new Error('No current weather data returned.');

  return {
    name: [place.name, place.admin1, place.country].filter(Boolean).join(', '),
    temp: cur.temperature_2m,
    humidity: cur.relative_humidity_2m,
    wind: cur.wind_speed_10m,
    code: cur.weather_code
  };
}

async function fetchWorldClock(placeQuery) {
  const query = String(placeQuery || '').trim() || 'Colombo';
  let timeZone = query;
  let label = query;

  if (!query.includes('/') && query.toUpperCase() !== 'UTC' && query.toUpperCase() !== 'GMT') {
    const geoUrl = `https://geocoding-api.open-meteo.com/v1/search?name=${encodeURIComponent(query)}&count=1&language=en&format=json`;
    const geoRes = await fetch(geoUrl);
    if (!geoRes.ok) throw new Error('Location lookup failed.');
    const geoData = await geoRes.json();
    const place = geoData?.results?.[0];
    if (!place || !place.timezone) {
      throw new Error(`Location or timezone not found for "${query}".`);
    }
    timeZone = place.timezone;
    label = [place.name, place.country].filter(Boolean).join(', ');
  }

  const now = new Date();
  const formatted = new Intl.DateTimeFormat('en-GB', {
    timeZone,
    weekday: 'short',
    year: 'numeric',
    month: 'short',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: true
  }).format(now);

  return { label, timeZone, formatted };
}

async function fetchYoutubeInfo(ytUrl) {
  const cleanUrl = String(ytUrl || '').trim();
  if (!/^https?:\/\/(www\.)?(youtube\.com|youtu\.be)\//i.test(cleanUrl)) {
    throw new Error('Please provide a valid YouTube video URL.');
  }

  const endpoint = `https://www.youtube.com/oembed?url=${encodeURIComponent(cleanUrl)}&format=json`;
  const res = await fetch(endpoint);
  if (!res.ok) {
    throw new Error(`Could not fetch YouTube info (status ${res.status}).`);
  }

  const data = await res.json();
  return {
    title: data.title || 'Unknown Title',
    author: data.author_name || 'Unknown Channel',
    authorUrl: data.author_url || '',
    thumbnailUrl: data.thumbnail_url || '',
    videoUrl: cleanUrl
  };
}

async function fetchWikiSummary(topic) {
  const url = `https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(topic)}`;
  const res = await fetch(url, {
    headers: { 'User-Agent': 'HexaWhatsAppBot/1.7 (Hexa Web Solutions)' }
  });
  if (!res.ok) {
    throw new Error(`Wikipedia summary not found for "${topic}".`);
  }
  const data = await res.json();
  const extract = String(data?.extract || '').trim();
  if (!extract) {
    throw new Error(`No summary available for "${topic}".`);
  }
  return {
    title: data.title || topic,
    extract: extract.length > 750 ? `${extract.slice(0, 747)}...` : extract,
    pageUrl: data?.content_urls?.desktop?.page || ''
  };
}

async function translateText(targetLang, text) {
  const langPair = targetLang.includes('|') ? targetLang : `en|${targetLang}`;
  const url = `${TRANSLATE_API_URL}${TRANSLATE_API_URL.includes('?') ? '&' : '?'}q=${encodeURIComponent(text)}&langpair=${encodeURIComponent(langPair)}`;
  const res = await fetch(url);
  if (!res.ok) {
    throw new Error(`Translation request failed (${res.status}).`);
  }
  const data = await res.json();
  const translated =
    data?.responseData?.translatedText ||
    data?.translatedText ||
    data?.result?.translatedText ||
    '';
  if (!translated) {
    throw new Error('Translation API returned an empty result.');
  }
  return translated;
}

function convertUnit(rawInput) {
  const match = String(rawInput || '')
    .trim()
    .match(/^(-?\d+(?:\.\d+)?)\s*([a-zA-Z%]+)\s+(?:to|in)\s+([a-zA-Z%]+)$/i);
  if (!match) {
    throw new Error('Usage: .unit <value> <from> to <to> (e.g. .unit 10 km to mi)');
  }

  const val = Number(match[1]);
  const from = match[2].toLowerCase();
  const to = match[3].toLowerCase();
  if (!Number.isFinite(val)) throw new Error('Invalid numeric value.');
  if (from === to) return val;

  const tempUnits = new Set(['c', 'f', 'k']);
  if (tempUnits.has(from) && tempUnits.has(to)) {
    let celsius;
    if (from === 'c') celsius = val;
    else if (from === 'f') celsius = ((val - 32) * 5) / 9;
    else celsius = val - 273.15;

    if (to === 'c') return Number(celsius.toFixed(4));
    if (to === 'f') return Number(((celsius * 9) / 5 + 32).toFixed(4));
    return Number((celsius + 273.15).toFixed(4));
  }

  const lengthToMeters = {
    mm: 0.001,
    cm: 0.01,
    m: 1,
    km: 1000,
    in: 0.0254,
    ft: 0.3048,
    yd: 0.9144,
    mi: 1609.344
  };
  if (from in lengthToMeters && to in lengthToMeters) {
    const meters = val * lengthToMeters[from];
    return Number((meters / lengthToMeters[to]).toFixed(6));
  }

  const massToGrams = {
    mg: 0.001,
    g: 1,
    kg: 1000,
    oz: 28.349523125,
    lb: 453.59237
  };
  if (from in massToGrams && to in massToGrams) {
    const grams = val * massToGrams[from];
    return Number((grams / massToGrams[to]).toFixed(6));
  }

  const dataToBytes = {
    b: 1,
    kb: 1024,
    mb: 1024 ** 2,
    gb: 1024 ** 3,
    tb: 1024 ** 4
  };
  if (from in dataToBytes && to in dataToBytes) {
    const bytes = val * dataToBytes[from];
    return Number((bytes / dataToBytes[to]).toFixed(6));
  }

  throw new Error(`Unsupported unit conversion from "${from}" to "${to}".`);
}

function toFancyText(input) {
  const text = String(input || '').trim();
  const boldUpperStart = 0x1d400;
  const boldLowerStart = 0x1d41a;
  const boldDigitStart = 0x1d7ce;

  const mapChar = (ch) => {
    const code = ch.charCodeAt(0);
    if (code >= 65 && code <= 90) return String.fromCodePoint(boldUpperStart + (code - 65));
    if (code >= 97 && code <= 122) return String.fromCodePoint(boldLowerStart + (code - 97));
    if (code >= 48 && code <= 57) return String.fromCodePoint(boldDigitStart + (code - 48));
    return ch;
  };

  return Array.from(text).map(mapChar).join('');
}

function formatDuration(ms) {
  const totalSec = Math.floor(ms / 1000);
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  return `${h}h ${m}m ${s}s`;
}

// Safe recursive-descent math evaluator supporting +, -, *, /, %, ^, unary +/-, and parentheses
function evaluateMathExpression(expr) {
  const input = String(expr || '').replace(/\s+/g, '');
  if (!input || !/^[0-9+\-*/().%^]+$/.test(input)) {
    throw new Error('Use numbers and operators (+, -, *, /, %, ^, parentheses) only.');
  }

  let pos = 0;

  function peek() {
    return input[pos];
  }

  function consume() {
    return input[pos++];
  }

  function parseExpression() {
    let value = parseTerm();
    while (peek() === '+' || peek() === '-') {
      const op = consume();
      const rhs = parseTerm();
      value = op === '+' ? value + rhs : value - rhs;
    }
    return value;
  }

  function parseTerm() {
    let value = parsePower();
    while (peek() === '*' || peek() === '/' || peek() === '%') {
      const op = consume();
      const rhs = parsePower();
      if ((op === '/' || op === '%') && rhs === 0) {
        throw new Error('Division by zero is not allowed.');
      }
      if (op === '*') value *= rhs;
      else if (op === '/') value /= rhs;
      else value %= rhs;
    }
    return value;
  }

  function parsePower() {
    const base = parseUnary();
    if (peek() === '^') {
      consume();
      const exp = parsePower();
      return Math.pow(base, exp);
    }
    return base;
  }

  function parseUnary() {
    if (peek() === '+') {
      consume();
      return parseUnary();
    }
    if (peek() === '-') {
      consume();
      return -parseUnary();
    }
    return parsePrimary();
  }

  function parsePrimary() {
    if (peek() === '(') {
      consume();
      const val = parseExpression();
      if (peek() !== ')') {
        throw new Error('Missing closing parenthesis ")".');
      }
      consume();
      return val;
    }

    const start = pos;
    let dotCount = 0;
    while (pos < input.length && (/[0-9]/.test(input[pos]) || input[pos] === '.')) {
      if (input[pos] === '.') dotCount++;
      pos++;
    }
    if (dotCount > 1 || start === pos) {
      throw new Error(`Unexpected token near "${input.slice(pos)}".`);
    }
    const num = Number(input.slice(start, pos));
    if (!Number.isFinite(num)) {
      throw new Error('Invalid number.');
    }
    return num;
  }

  const result = parseExpression();
  if (pos !== input.length || !Number.isFinite(result)) {
    throw new Error('Invalid math expression.');
  }
  return result;
}

const BIG_FONT_5ROW = {
  A: [' ███ ', '█   █', '█████', '█   █', '█   █'],
  B: ['████ ', '█   █', '████ ', '█   █', '████ '],
  C: [' ███ ', '█   █', '█    ', '█   █', ' ███ '],
  D: ['████ ', '█   █', '█   █', '█   █', '████ '],
  E: ['█████', '█    ', '████ ', '█    ', '█████'],
  F: ['█████', '█    ', '████ ', '█    ', '█    '],
  G: [' ███ ', '█    ', '█  ██', '█   █', ' ███ '],
  H: ['█   █', '█   █', '█████', '█   █', '█   █'],
  I: ['███', ' █ ', ' █ ', ' █ ', '███'],
  J: ['  ███', '   █ ', '   █ ', '█  █ ', ' ██  '],
  K: ['█   █', '█  █ ', '███  ', '█  █ ', '█   █'],
  L: ['█    ', '█    ', '█    ', '█    ', '█████'],
  M: ['█   █', '██ ██', '█ █ █', '█   █', '█   █'],
  N: ['█   █', '██  █', '█ █ █', '█  ██', '█   █'],
  O: [' ███ ', '█   █', '█   █', '█   █', ' ███ '],
  P: ['████ ', '█   █', '████ ', '█    ', '█    '],
  Q: [' ███ ', '█   █', '█ █ █', '█  █ ', ' ██ █'],
  R: ['████ ', '█   █', '████ ', '█  █ ', '█   █'],
  S: [' ███ ', '█    ', ' ███ ', '    █', '████ '],
  T: ['█████', '  █  ', '  █  ', '  █  ', '  █  '],
  U: ['█   █', '█   █', '█   █', '█   █', ' ███ '],
  V: ['█   █', '█   █', '█   █', ' █ █ ', '  █  '],
  W: ['█   █', '█   █', '█ █ █', '██ ██', '█   █'],
  X: ['█   █', ' █ █ ', '  █  ', ' █ █ ', '█   █'],
  Y: ['█   █', ' █ █ ', '  █  ', '  █  ', '  █  '],
  Z: ['█████', '   █ ', '  █  ', ' █   ', '█████'],
  '0': [' ███ ', '█  ██', '█ █ █', '██  █', ' ███ '],
  '1': ['  █  ', ' ██  ', '  █  ', '  █  ', ' ███ '],
  '2': [' ███ ', '█   █', '  ██ ', ' █   ', '█████'],
  '3': ['████ ', '    █', ' ███ ', '    █', '████ '],
  '4': ['█   █', '█   █', '█████', '    █', '    █'],
  '5': ['█████', '█    ', '████ ', '    █', '████ '],
  '6': [' ███ ', '█    ', '████ ', '█   █', ' ███ '],
  '7': ['█████', '    █', '   █ ', '  █  ', '  █  '],
  '8': [' ███ ', '█   █', ' ███ ', '█   █', ' ███ '],
  '9': [' ███ ', '█   █', ' ████', '    █', ' ███ '],
  '!': [' █ ', ' █ ', ' █ ', '   ', ' █ '],
  '?': [' ███ ', '█   █', '  ██ ', '     ', '  █  '],
  '.': ['   ', '   ', '   ', '   ', ' █ '],
  ':': ['   ', ' █ ', '   ', ' █ ', '   '],
  '-': ['     ', '     ', ' ███ ', '     ', '     '],
  '+': ['     ', '  █  ', ' ███ ', '  █  ', '     '],
  '/': ['    █', '   █ ', '  █  ', ' █   ', '█    '],
  '@': [' ███ ', '█ █ █', '█ ██ ', '█    ', ' ███ '],
  ' ': ['  ', '  ', '  ', '  ', '  ']
};

function renderBigTextArt(rawInput) {
  const cleaned = String(rawInput || '')
    .toUpperCase()
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 14);

  if (!cleaned) {
    return null;
  }

  const rows = ['', '', '', '', ''];
  for (let i = 0; i < cleaned.length; i++) {
    const ch = cleaned[i];
    const glyph = BIG_FONT_5ROW[ch] || BIG_FONT_5ROW['?'];
    const sep = i < cleaned.length - 1 ? ' ' : '';
    for (let r = 0; r < 5; r++) {
      rows[r] += glyph[r] + sep;
    }
  }

  return ['```', ...rows.map((line) => line.trimEnd()), '```'].join('\n');
}

function buildMenuMessage() {
  const modeIcon = botMode === 'public' ? '🌐' : '🔒';
  return [
    '⚡ *HEXA WHATSAPP BOT* ⚡',
    `${modeIcon} *Access Mode:* ${botMode.toUpperCase()}`,
    `🛡️ *Anti-Delete:* ${featureFlags.antidelete ? 'ON (DM & Groups)' : 'OFF'}`,
    `👁️ *Auto-Status:* ${featureFlags.autostatus ? 'ON' : 'OFF'}`,
    `🏷️ *Sticker Pack:* ${stickerMeta.pack} | ${stickerMeta.author}`,
    '',
    '📌 *General, Study & Web Commands*',
    `• 📜 *${PREFIX}menu* — Display command menu`,
    `• ℹ️ *${PREFIX}about* — About Hexa WhatsApp Bot`,
    `• 🏓 *${PREFIX}ping* — Check bot speed & latency`,
    `• 📊 *${PREFIX}stats* — Bot runtime, cache & toggles`,
    `• ⏱️ *${PREFIX}pomodoro <min> [task]* — Focus timer (or *stop*)`,
    `• 🕒 *${PREFIX}time <city/tz>* — World clock lookup`,
    `• 🔢 *${PREFIX}count <text>* — Count chars, words & lines`,
    `• 🎲 *${PREFIX}uuid* — Generate a UUID`,
    `• 🔐 *${PREFIX}hash <text>* — Generate SHA-256 hash`,
    `• 🅰️ *${PREFIX}big <text>* — Render big text art`,
    `• ✨ *${PREFIX}fancy <text>* — Stylized Unicode text`,
    `• 🌐 *${PREFIX}translate <lang> <text>* — Translate text`,
    `• 📏 *${PREFIX}unit <val> <from> to <to>* — Convert units`,
    `• 🧮 *${PREFIX}calc <expr>* — Calculate math expression`,
    `• 🌤️ *${PREFIX}weather <city>* — Current city weather`,
    `• 📚 *${PREFIX}wiki <topic>* — Wikipedia summary`,
    `• ▶️ *${PREFIX}ytinfo <youtube-url>* — YouTube video info`,
    `• 🔳 *${PREFIX}qr <text/url>* — Generate a QR code`,
    `• 🔍 *${PREFIX}qrread* — Decode QR from replied image`,
    '',
    '🎨 *Media, Status & PDF Commands*',
    `• 🖼️ *${PREFIX}s* — Convert image to sticker`,
    `• 📸 *${PREFIX}toimg* — Convert replied sticker to image`,
    `• 🎞️ *${PREFIX}gif* / *${PREFIX}tovideo* — Sticker/video to MP4`,
    `• ⭕ *${PREFIX}tovid* — Video note (round) to MP4 video`,
    `• 👁️‍🗨️ *${PREFIX}vv* / *${PREFIX}viewonce* — Save replied view-once`,
    `• 📥 *${PREFIX}readstatus* — Save replied status media`,
    `• ✂️ *${PREFIX}crop <ratio>* — Crop image (e.g. 1:1, 16:9)`,
    `• 📄 *${PREFIX}img2pdf* — Convert image to PDF file`,
    `• 🧾 *${PREFIX}invoice <client>|<item>|<amount>* — PDF invoice`,
    `• 🎵 *${PREFIX}mp3* — Convert replied video/audio to MP3`,
    `• 🎶 *${PREFIX}song <query>* — Download song audio`,
    '',
    '👥 *Group Management*',
    `• 📣 *${PREFIX}tagall [msg]* — Mention all members`,
    `• 🔇 *${PREFIX}mute* — Admins-only chat`,
    `• 🔊 *${PREFIX}unmute* — All-members chat`,
    '',
    '⚙️ *Owner Controls*',
    `• 🔄 *${PREFIX}mode public|private* — Switch bot mode`,
    `• 👁️ *${PREFIX}autostatus on|off* — Auto-view statuses`,
    `• 🎛️ *${PREFIX}feature [name on|off]* — Toggle features`,
    `• 🏷️ *${PREFIX}stickerpack <pack>|<author>* — Set sticker pack info`,
    `• 🧹 *${PREFIX}clearcache* — Clear message & ID cache`,
    `• 📋 *${PREFIX}logs* — View recent runtime logs`,
    `• 🔁 *${PREFIX}restart* — Restart bot process`,
    '',
    '━━━━━━━━━━━━━━━━━━━━',
    '*👨‍💻 Developed by Dilakshana Rathnayake*',
    '_— HEXA WEB SOLUTIONS 🇱🇰_',
    'hexasolutions.online'
  ].join('\n');
}

async function handleModeCommand(msg, chatId, argText) {
  if (!msg.key?.fromMe) {
    await sendBotMessage(
      chatId,
      { text: '🔒 Only the bot owner can change *public* or *private* mode.' },
      { quoted: msg }
    );
    return;
  }

  const nextMode = argText.toLowerCase();
  if (!nextMode) {
    await sendBotMessage(
      chatId,
      {
        text: `🌐 Current mode: *${botMode.toUpperCase()}*\nUsage: *${PREFIX}mode public* or *${PREFIX}mode private*`
      },
      { quoted: msg }
    );
    return;
  }

  if (nextMode !== 'public' && nextMode !== 'private') {
    await sendBotMessage(
      chatId,
      { text: `⚠️ Invalid mode. Use *${PREFIX}mode public* or *${PREFIX}mode private*.` },
      { quoted: msg }
    );
    return;
  }

  botMode = nextMode;
  const icon = botMode === 'public' ? '🌐' : '🔒';
  await sendBotMessage(
    chatId,
    { text: `${icon} Bot mode switched to *${botMode.toUpperCase()}*.` },
    { quoted: msg }
  );
}

async function handleFeatureCommand(msg, chatId, argText) {
  if (!msg.key?.fromMe) {
    await sendBotMessage(
      chatId,
      { text: '🔒 Only the bot owner can change feature toggles.' },
      { quoted: msg }
    );
    return;
  }

  const parts = argText.split(/\s+/).filter(Boolean);
  const targetName = (parts[0] || '').toLowerCase();
  const targetMode = (parts[1] || '').toLowerCase();

  if (!targetName) {
    const lines = Object.entries(featureFlags).map(
      ([name, enabled]) => `• ${enabled ? '✅' : '⛔'} *${name}*: *${enabled ? 'ON' : 'OFF'}*`
    );
    await sendBotMessage(
      chatId,
      {
        text: [
          '🎛️ *HEXA BOT — FEATURE TOGGLES*',
          '',
          ...lines,
          '',
          `Usage: *${PREFIX}feature <name> on|off*`,
          '',
          '✨ *Hexa Web Solutions*'
        ].join('\n')
      },
      { quoted: msg }
    );
    return;
  }

  const result = setFeatureFlag(targetName, targetMode);
  if (result === null) {
    await sendBotMessage(
      chatId,
      {
        text: `⚠️ Invalid feature or mode. Features: *${Object.keys(featureFlags).join(', ')}*.\nUsage: *${PREFIX}feature <name> on|off*`
      },
      { quoted: msg }
    );
    return;
  }

  await sendBotMessage(
    chatId,
    { text: `${result ? '✅' : '⛔'} Feature *${targetName}* is now *${result ? 'ON' : 'OFF'}*.` },
    { quoted: msg }
  );
}

async function handleStickerPackCommand(msg, chatId, argText) {
  if (!msg.key?.fromMe) {
    await sendBotMessage(
      chatId,
      { text: '🔒 Only the bot owner can update sticker pack metadata.' },
      { quoted: msg }
    );
    return;
  }

  if (!argText) {
    await sendBotMessage(
      chatId,
      {
        text: `🏷️ Current pack: *${stickerMeta.pack}* | Author: *${stickerMeta.author}*\nUsage: *${PREFIX}stickerpack <pack>|<author>*`
      },
      { quoted: msg }
    );
    return;
  }

  const [rawPack, rawAuthor] = argText.split('|');
  const nextPack = (rawPack || '').trim() || stickerMeta.pack;
  const nextAuthor = (rawAuthor || '').trim() || stickerMeta.author;

  stickerMeta = { pack: nextPack, author: nextAuthor };
  await sendBotMessage(
    chatId,
    { text: `✅ Sticker pack updated:\n• *Pack:* ${stickerMeta.pack}\n• *Author:* ${stickerMeta.author}` },
    { quoted: msg }
  );
}

function getQuotedMessage(msg) {
  const rawQuoted = msg.message?.extendedTextMessage?.contextInfo?.quotedMessage;
  return unwrapInnerMessage(rawQuoted);
}

function getTargetImageMessage(msg) {
  const quoted = getQuotedMessage(msg);
  const direct = unwrapInnerMessage(msg.message);
  return quoted?.imageMessage || direct?.imageMessage || null;
}

async function handleCommand(msg, text) {
  const chatId = msg.key.remoteJid;
  const senderJid = msg.key.participant || chatId;
  const isGroup = chatId.endsWith('@g.us');
  const isOwner = Boolean(msg.key?.fromMe);
  const rawArgs = text.slice(PREFIX.length).trim().split(/\s+/);
  const cmd = (rawArgs.shift() || '').toLowerCase();
  const argText = rawArgs.join(' ').trim();

  if (cmd === 'mode') {
    await handleModeCommand(msg, chatId, argText);
    return;
  }

  if (cmd === 'feature' || cmd === 'toggle') {
    await handleFeatureCommand(msg, chatId, argText);
    return;
  }

  if (cmd === 'stickerpack' || cmd === 'pack') {
    await handleStickerPackCommand(msg, chatId, argText);
    return;
  }

  if (cmd === 'autostatus') {
    if (!isOwner) {
      await sendBotMessage(chatId, { text: '🔒 Only the bot owner can toggle *autostatus*.' }, { quoted: msg });
      return;
    }
    const mode = argText.toLowerCase();
    if (mode !== 'on' && mode !== 'off') {
      await sendBotMessage(
        chatId,
        {
          text: `👁️ Auto-Status View is currently *${featureFlags.autostatus ? 'ON' : 'OFF'}*.\nUsage: *${PREFIX}autostatus on* or *${PREFIX}autostatus off*`
        },
        { quoted: msg }
      );
      return;
    }
    featureFlags.autostatus = mode === 'on';
    await sendBotMessage(
      chatId,
      { text: `${featureFlags.autostatus ? '✅' : '⛔'} Auto-Status View is now *${featureFlags.autostatus ? 'ON' : 'OFF'}*.` },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'logs') {
    if (!isOwner) {
      await sendBotMessage(chatId, { text: '🔒 Only the bot owner can view runtime logs.' }, { quoted: msg });
      return;
    }
    const dump = recentLogs.slice(-20).join('\n') || 'No logs recorded yet.';
    await sendBotMessage(
      chatId,
      { text: `📋 *RECENT BOT LOGS*\n\n\`\`\`\n${dump.slice(-3200)}\n\`\`\`` },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'restart') {
    if (!isOwner) {
      await sendBotMessage(chatId, { text: '🔒 Only the bot owner can restart the bot.' }, { quoted: msg });
      return;
    }
    await sendBotMessage(chatId, { text: '🔁 Restarting Hexa WhatsApp Bot...' }, { quoted: msg });
    setTimeout(() => {
      process.exit(0);
    }, 1000);
    return;
  }

  if (cmd === 'clearcache') {
    if (!featureFlags.clearcache) {
      await sendBotMessage(chatId, { text: '⛔ Clearcache is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!isOwner) {
      await sendBotMessage(chatId, { text: '🔒 Only the bot owner can clear cache.' }, { quoted: msg });
      return;
    }
    const cachedCount = messageCache.size;
    messageCache.clear();
    sentBotIds.clear();
    await sendBotMessage(
      chatId,
      { text: `🧹 Cleared *${cachedCount}* cached messages and bot IDs.` },
      { quoted: msg }
    );
    return;
  }

  if (botMode === 'private' && !isOwner) {
    return;
  }

  if (!featureFlags.commands && !isOwner) {
    return;
  }

  if (cmd === 'menu' || cmd === 'help') {
    await sendBotMessage(chatId, { text: buildMenuMessage() }, { quoted: msg });
    return;
  }

  if (cmd === 'about') {
    const rssMb = (process.memoryUsage().rss / 1024 / 1024).toFixed(1);
    await sendBotMessage(
      chatId,
      {
        text: [
          '⚡ *ABOUT HEXA WHATSAPP BOT* ⚡',
          '',
          `• *Version:* v${BOT_VERSION}`,
          `• *Mode:* ${botMode.toUpperCase()}`,
          `• *Uptime:* ${formatDuration(Date.now() - BOT_STARTED_AT)}`,
          `• *Memory Usage:* ${rssMb} MB`,
          '• *Engine:* Node.js + Express + Socket.IO + Baileys',
          '',
          '*👨‍💻 Developer:* Dilakshana Rathnayake',
          '*🏢 Organization:* Hexa Web Solutions 🇱🇰',
          '*🌐 Website:* https://hexasolutions.online'
        ].join('\n')
      },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'ping') {
    const start = Date.now();
    await sendBotMessage(chatId, { text: '🏓 *Pong!*' }, { quoted: msg });
    const latency = Date.now() - start;
    await sendBotMessage(chatId, { text: `⚡ Latency: *${latency} ms*` });
    return;
  }

  if (cmd === 'stats') {
    if (!featureFlags.stats) {
      await sendBotMessage(chatId, { text: '⛔ Stats command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const rssMb = (process.memoryUsage().rss / 1024 / 1024).toFixed(1);
    const activeFlags = Object.entries(featureFlags)
      .filter(([, v]) => v)
      .map(([k]) => k)
      .join(', ');
    await sendBotMessage(
      chatId,
      {
        text: [
          '📊 *HEXA BOT STATS*',
          `• *Version:* v${BOT_VERSION}`,
          `• *Mode:* ${botMode.toUpperCase()}`,
          `• *Uptime:* ${formatDuration(Date.now() - BOT_STARTED_AT)}`,
          `• *Memory (RSS):* ${rssMb} MB`,
          `• *Cached Messages:* ${messageCache.size}`,
          `• *Enabled Features:* ${activeFlags || 'none'}`,
          '',
          '✨ *Hexa Web Solutions*'
        ].join('\n')
      },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'pomodoro') {
    if (!featureFlags.pomodoro) {
      await sendBotMessage(chatId, { text: '⛔ Pomodoro timer is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const timerKey = `${chatId}:${senderJid}`;
    if (argText.toLowerCase() === 'stop' || argText.toLowerCase() === 'cancel') {
      const existing = activePomodoros.get(timerKey);
      if (!existing) {
        await sendBotMessage(chatId, { text: '⏱️ You have no active Pomodoro timer in this chat.' }, { quoted: msg });
        return;
      }
      clearTimeout(existing.timer);
      activePomodoros.delete(timerKey);
      await sendBotMessage(chatId, { text: '🛑 Pomodoro timer cancelled.' }, { quoted: msg });
      return;
    }

    const parts = argText.split(/\s+/).filter(Boolean);
    const mins = parts.length ? Number(parts[0]) : 25;
    const label = parts.slice(1).join(' ') || 'Focus Session';

    if (!Number.isFinite(mins) || mins < 1 || mins > 180) {
      await sendBotMessage(
        chatId,
        { text: `⏱️ Usage: *${PREFIX}pomodoro <1-180 minutes> [task]* or *${PREFIX}pomodoro stop*` },
        { quoted: msg }
      );
      return;
    }

    if (activePomodoros.has(timerKey)) {
      clearTimeout(activePomodoros.get(timerKey).timer);
    }

    const userTag = `@${senderJid.split('@')[0]}`;
    const timer = setTimeout(async () => {
      activePomodoros.delete(timerKey);
      try {
        await sendBotMessage(chatId, {
          text: `⏰ *POMODORO COMPLETE!*\n👤 ${userTag}\n📌 *Task:* ${label} (${mins} min)\n\nTake a short 5-minute break! ✨`,
          mentions: [senderJid]
        });
      } catch (err) {
        console.error('Pomodoro notification error:', err);
      }
    }, Math.round(mins * 60 * 1000));

    activePomodoros.set(timerKey, { timer, label, mins });
    await sendBotMessage(
      chatId,
      {
        text: `⏱️ *Pomodoro Started!*\n• *Duration:* ${mins} minutes\n• *Task:* ${label}\n• *Cancel:* *${PREFIX}pomodoro stop*`
      },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'time' || cmd === 'worldclock') {
    if (!featureFlags.worldclock) {
      await sendBotMessage(chatId, { text: '⛔ World clock is currently *OFF*.' }, { quoted: msg });
      return;
    }
    try {
      const info = await fetchWorldClock(argText || 'Colombo');
      await sendBotMessage(
        chatId,
        {
          text: [
            `🕒 *WORLD CLOCK — ${info.label}*`,
            `• *Local Time:* ${info.formatted}`,
            `• *Timezone:* ${info.timeZone}`,
            '',
            '✨ *Hexa Web Solutions*'
          ].join('\n')
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ ${err?.message || 'Could not fetch time.'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'ytinfo' || cmd === 'yt') {
    if (!featureFlags.ytinfo) {
      await sendBotMessage(chatId, { text: '⛔ YouTube info command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!argText) {
      await sendBotMessage(
        chatId,
        { text: `▶️ Usage: *${PREFIX}ytinfo <youtube-url>*` },
        { quoted: msg }
      );
      return;
    }
    try {
      const info = await fetchYoutubeInfo(argText);
      const caption = [
        `▶️ *${info.title}*`,
        `• *Channel:* ${info.author}`,
        info.authorUrl ? `• *Channel URL:* ${info.authorUrl}` : null,
        `• *Video URL:* ${info.videoUrl}`,
        '',
        '✨ *Hexa Web Solutions*'
      ]
        .filter(Boolean)
        .join('\n');

      if (info.thumbnailUrl) {
        const thumbRes = await fetch(info.thumbnailUrl);
        if (thumbRes.ok) {
          const thumbBuf = Buffer.from(await thumbRes.arrayBuffer());
          await sendBotMessage(chatId, { image: thumbBuf, caption }, { quoted: msg });
          return;
        }
      }
      await sendBotMessage(chatId, { text: caption }, { quoted: msg });
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ ${err?.message || 'YouTube lookup failed.'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'count') {
    if (!featureFlags.count) {
      await sendBotMessage(chatId, { text: '⛔ Count command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const quotedText = extractText(msg.message?.extendedTextMessage?.contextInfo?.quotedMessage);
    const targetText = argText || quotedText;
    if (!targetText) {
      await sendBotMessage(chatId, { text: `🔢 Usage: *${PREFIX}count <text>*` }, { quoted: msg });
      return;
    }
    const charsWithSpaces = Array.from(targetText).length;
    const charsNoSpaces = Array.from(targetText.replace(/\s+/g, '')).length;
    const words = targetText.split(/\s+/).filter(Boolean).length;
    const lines = targetText.split(/\r?\n/).length;
    await sendBotMessage(
      chatId,
      {
        text: [
          '🔢 *TEXT COUNTER*',
          `• *Characters (with spaces):* ${charsWithSpaces}`,
          `• *Characters (no spaces):* ${charsNoSpaces}`,
          `• *Words:* ${words}`,
          `• *Lines:* ${lines}`,
          '',
          '✨ *Hexa Web Solutions*'
        ].join('\n')
      },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'uuid') {
    if (!featureFlags.uuid) {
      await sendBotMessage(chatId, { text: '⛔ UUID command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    await sendBotMessage(chatId, { text: `🎲 *UUID:* \`${crypto.randomUUID()}\`` }, { quoted: msg });
    return;
  }

  if (cmd === 'hash') {
    if (!featureFlags.hash) {
      await sendBotMessage(chatId, { text: '⛔ Hash command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!argText) {
      await sendBotMessage(chatId, { text: `🔐 Usage: *${PREFIX}hash <text>*` }, { quoted: msg });
      return;
    }
    const digest = crypto.createHash('sha256').update(argText).digest('hex');
    await sendBotMessage(
      chatId,
      { text: `🔐 *SHA-256:*\n\`${digest}\`` },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'fancy') {
    if (!featureFlags.fancy) {
      await sendBotMessage(chatId, { text: '⛔ Fancy command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!argText) {
      await sendBotMessage(chatId, { text: `✨ Usage: *${PREFIX}fancy <text>*` }, { quoted: msg });
      return;
    }
    await sendBotMessage(chatId, { text: toFancyText(argText) }, { quoted: msg });
    return;
  }

  if (cmd === 'unit') {
    if (!featureFlags.unit) {
      await sendBotMessage(chatId, { text: '⛔ Unit command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    try {
      const converted = convertUnit(argText);
      await sendBotMessage(
        chatId,
        { text: `📏 *Converted:* ${argText} = *${converted}*` },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(chatId, { text: `⚠️ ${err?.message || 'Conversion error.'}` }, { quoted: msg });
    }
    return;
  }

  if (cmd === 'translate' || cmd === 'tr') {
    if (!featureFlags.translate) {
      await sendBotMessage(chatId, { text: '⛔ Translate command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const parts = argText.split(/\s+/);
    const targetLang = (parts.shift() || '').toLowerCase();
    const sourceText = parts.join(' ').trim();
    if (!targetLang || !sourceText) {
      await sendBotMessage(
        chatId,
        { text: `🌐 Usage: *${PREFIX}translate <lang> <text>* (Example: *${PREFIX}translate si Hello world*)` },
        { quoted: msg }
      );
      return;
    }
    try {
      const out = await translateText(targetLang, sourceText);
      await sendBotMessage(
        chatId,
        { text: `🌐 *Translated (${targetLang}):*\n${out}\n\n✨ *Hexa Web Solutions*` },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(chatId, { text: `⚠️ ${err?.message || 'Translation failed.'}` }, { quoted: msg });
    }
    return;
  }

  if (cmd === 'weather') {
    if (!featureFlags.weather) {
      await sendBotMessage(chatId, { text: '⛔ Weather command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!argText) {
      await sendBotMessage(chatId, { text: `🌤️ Usage: *${PREFIX}weather <city>*` }, { quoted: msg });
      return;
    }
    try {
      const wx = await fetchWeatherByCity(argText);
      await sendBotMessage(
        chatId,
        {
          text: [
            `🌤️ *Weather — ${wx.name}*`,
            `• *Temperature:* ${wx.temp}°C`,
            `• *Humidity:* ${wx.humidity}%`,
            `• *Wind:* ${wx.wind} km/h`,
            `• *Code:* ${wx.code}`,
            '',
            '✨ *Hexa Web Solutions*'
          ].join('\n')
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(chatId, { text: `⚠️ ${err?.message || 'Weather lookup failed.'}` }, { quoted: msg });
    }
    return;
  }

  if (cmd === 'wiki') {
    if (!featureFlags.wiki) {
      await sendBotMessage(chatId, { text: '⛔ Wiki command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!argText) {
      await sendBotMessage(chatId, { text: `📚 Usage: *${PREFIX}wiki <topic>*` }, { quoted: msg });
      return;
    }
    try {
      const info = await fetchWikiSummary(argText);
      const lines = [`📚 *${info.title}*`, '', info.extract];
      if (info.pageUrl) lines.push('', info.pageUrl);
      lines.push('', '✨ *Hexa Web Solutions*');
      await sendBotMessage(chatId, { text: lines.join('\n') }, { quoted: msg });
    } catch (err) {
      await sendBotMessage(chatId, { text: `⚠️ ${err?.message || 'Wikipedia lookup failed.'}` }, { quoted: msg });
    }
    return;
  }

  if (cmd === 'crop') {
    if (!featureFlags.crop) {
      await sendBotMessage(chatId, { text: '⛔ Crop command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const targetImg = getTargetImageMessage(msg);
    if (!targetImg) {
      await sendBotMessage(
        chatId,
        { text: `✂️ Reply to an image or send an image with caption *${PREFIX}crop 1:1*` },
        { quoted: msg }
      );
      return;
    }
    const ratioArg = argText || '1:1';
    try {
      const rawBuf = await mediaToBuffer(targetImg, 'image');
      const croppedBuf = await cropImageToRatio(rawBuf, ratioArg);
      await sendBotMessage(
        chatId,
        {
          image: croppedBuf,
          caption: `✂️ *Cropped (${ratioArg})*\n\n✨ *Hexa Web Solutions*`
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(chatId, { text: `⚠️ ${err?.message || 'Crop failed.'}` }, { quoted: msg });
    }
    return;
  }

  if (cmd === 'img2pdf') {
    if (!featureFlags.img2pdf) {
      await sendBotMessage(chatId, { text: '⛔ Img2PDF command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const targetImg = getTargetImageMessage(msg);
    if (!targetImg) {
      await sendBotMessage(
        chatId,
        { text: `📄 Reply to an image or send an image with caption *${PREFIX}img2pdf*` },
        { quoted: msg }
      );
      return;
    }
    try {
      const rawBuf = await mediaToBuffer(targetImg, 'image');
      const pdfBuf = await imageBufferToPdfBuffer(rawBuf);
      await sendBotMessage(
        chatId,
        {
          document: pdfBuf,
          mimetype: 'application/pdf',
          fileName: 'hexa-image.pdf',
          caption: '📄 *Converted to PDF*\n\n✨ *Hexa Web Solutions*'
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(chatId, { text: `⚠️ ${err?.message || 'PDF conversion failed.'}` }, { quoted: msg });
    }
    return;
  }

  if (cmd === 'invoice') {
    if (!featureFlags.invoice) {
      await sendBotMessage(chatId, { text: '⛔ Invoice generator is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const parts = argText.split('|').map((s) => s.trim());
    if (parts.length < 3 || !parts[0] || !parts[1] || !parts[2]) {
      await sendBotMessage(
        chatId,
        { text: `🧾 Usage: *${PREFIX}invoice <Client Name> | <Service/Item> | <Amount>*\nExample: *${PREFIX}invoice John Doe | Website Design | $250*` },
        { quoted: msg }
      );
      return;
    }
    try {
      const invoiceNo = `INV-${Date.now().toString().slice(-6)}`;
      const pdfBuf = await buildInvoicePdfBuffer({
        client: parts[0],
        item: parts[1],
        amount: parts[2],
        invoiceNo
      });
      await sendBotMessage(
        chatId,
        {
          document: pdfBuf,
          mimetype: 'application/pdf',
          fileName: `${invoiceNo}.pdf`,
          caption: `🧾 *Invoice ${invoiceNo}* for *${parts[0]}*\n\n✨ *Hexa Web Solutions*`
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(chatId, { text: `⚠️ ${err?.message || 'Invoice generation failed.'}` }, { quoted: msg });
    }
    return;
  }

  if (cmd === 'calc' || cmd === 'math') {
    if (!featureFlags.calc) {
      await sendBotMessage(chatId, { text: '⛔ Calc command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!argText) {
      await sendBotMessage(
        chatId,
        { text: `🧮 Usage: *${PREFIX}calc <expression>* (Example: *${PREFIX}calc (25 + 15) * 2*)` },
        { quoted: msg }
      );
      return;
    }
    try {
      const answer = evaluateMathExpression(argText);
      await sendBotMessage(
        chatId,
        { text: `🧮 *Result:* \`${argText}\` = *${answer}*` },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ ${err?.message || 'Could not calculate expression.'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'big' || cmd === 'art' || cmd === 'bigtext') {
    if (!featureFlags.bigtext) {
      await sendBotMessage(chatId, { text: '⛔ Big text command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    if (!argText) {
      await sendBotMessage(
        chatId,
        { text: `🅰️ Usage: *${PREFIX}big <short text>* (Example: *${PREFIX}big HEXA*)` },
        { quoted: msg }
      );
      return;
    }
    const artBlock = renderBigTextArt(argText);
    await sendBotMessage(
      chatId,
      { text: `${artBlock}\n\n✨ *Hexa Web Solutions*` },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'mp3' || cmd === 'toaudio') {
    if (!featureFlags.mp3) {
      await sendBotMessage(chatId, { text: '⛔ MP3 converter is currently *OFF*.' }, { quoted: msg });
      return;
    }

    const quoted = getQuotedMessage(msg);
    const direct = unwrapInnerMessage(msg.message);
    const videoMsg = quoted?.videoMessage || quoted?.ptvMessage || direct?.videoMessage || direct?.ptvMessage;
    const audioMsg = quoted?.audioMessage || direct?.audioMessage;

    if (!videoMsg && !audioMsg) {
      await sendBotMessage(
        chatId,
        { text: `🎵 Reply to a video, video note, voice note, or audio file with *${PREFIX}mp3*.` },
        { quoted: msg }
      );
      return;
    }

    await sendBotMessage(chatId, { text: '🔄 Converting to MP3...' }, { quoted: msg });

    const isVideo = Boolean(videoMsg);
    const mediaObj = isVideo ? videoMsg : audioMsg;
    const rawBuf = await mediaToBuffer(mediaObj, isVideo ? 'video' : 'audio');
    const mp3Buf = await convertBufferToMp3(rawBuf, isVideo ? 'mp4' : 'ogg');

    await sendBotMessage(
      chatId,
      {
        audio: mp3Buf,
        mimetype: 'audio/mpeg',
        ptt: false
      },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'song') {
    if (!featureFlags.song) {
      await sendBotMessage(chatId, { text: '⛔ Song downloader is currently *OFF*.' }, { quoted: msg });
      return;
    }

    if (!argText) {
      await sendBotMessage(
        chatId,
        { text: `🎶 Usage: *${PREFIX}song <song name or link>*` },
        { quoted: msg }
      );
      return;
    }

    await sendBotMessage(chatId, { text: `🎶 Searching for *${argText}*...` }, { quoted: msg });

    try {
      const { title, audioBuffer } = await fetchSongAudio(argText);
      await sendBotMessage(chatId, { text: `⬇️ Sending: *${title}*\n\n✨ *Hexa Web Solutions*` });
      await sendBotMessage(
        chatId,
        {
          audio: audioBuffer,
          mimetype: 'audio/mpeg',
          ptt: false
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ Could not download song: ${err?.message || 'Unknown error'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'qr') {
    if (!featureFlags.qr) {
      await sendBotMessage(chatId, { text: '⛔ QR command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const payload = argText || 'https://hexasolutions.online';
    const qrBuffer = await QRCode.toBuffer(payload, { width: 512, margin: 2 });
    await sendBotMessage(
      chatId,
      {
        image: qrBuffer,
        caption: `🔳 *QR Code Generated*\n${payload}\n\n✨ *Hexa Web Solutions*`
      },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'qrread' || cmd === 'decodeqr') {
    if (!featureFlags.qrread) {
      await sendBotMessage(chatId, { text: '⛔ QR reader is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const targetImg = getTargetImageMessage(msg);
    if (!targetImg) {
      await sendBotMessage(
        chatId,
        { text: `🔍 Reply to a QR code image with *${PREFIX}qrread* to decode it.` },
        { quoted: msg }
      );
      return;
    }
    try {
      const imgBuf = await mediaToBuffer(targetImg, 'image');
      const decodedText = await decodeQrFromImageBuffer(imgBuf);
      await sendBotMessage(
        chatId,
        { text: `🔍 *QR Code Decoded:*\n${decodedText}\n\n✨ *Hexa Web Solutions*` },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ ${err?.message || 'Could not read QR code.'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 's' || cmd === 'sticker') {
    if (!featureFlags.sticker) {
      await sendBotMessage(chatId, { text: '⛔ Sticker command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const targetImg = getTargetImageMessage(msg);

    if (!targetImg) {
      await sendBotMessage(
        chatId,
        { text: `🖼️ Reply to an image or send an image with caption *${PREFIX}s*.` },
        { quoted: msg }
      );
      return;
    }

    const imgBuffer = await mediaToBuffer(targetImg, 'image');
    const stickerBuffer = await buildStickerBuffer(imgBuffer);
    await sendBotMessage(chatId, { sticker: stickerBuffer }, { quoted: msg });
    return;
  }

  if (cmd === 'toimg' || cmd === 'toimage') {
    if (!featureFlags.toimg) {
      await sendBotMessage(chatId, { text: '⛔ Toimg command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const quoted = getQuotedMessage(msg);
    const direct = unwrapInnerMessage(msg.message);
    const targetSticker = quoted?.stickerMessage || direct?.stickerMessage;

    if (!targetSticker) {
      await sendBotMessage(
        chatId,
        { text: `📸 Reply to a sticker with *${PREFIX}toimg* to convert it to an image.` },
        { quoted: msg }
      );
      return;
    }

    const stickerBuf = await mediaToBuffer(targetSticker, 'sticker');
    const pngBuf = await stickerToPngBuffer(stickerBuf);
    await sendBotMessage(
      chatId,
      {
        image: pngBuf,
        caption: '📸 *Converted to Image*\n\n✨ *Hexa Web Solutions*'
      },
      { quoted: msg }
    );
    return;
  }

  if (cmd === 'gif' || cmd === 'tovideo') {
    if (!featureFlags.tovideo) {
      await sendBotMessage(chatId, { text: '⛔ GIF/Video converter is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const quoted = getQuotedMessage(msg);
    const direct = unwrapInnerMessage(msg.message);
    const targetSticker = quoted?.stickerMessage || direct?.stickerMessage;
    const targetVideo = quoted?.videoMessage || direct?.videoMessage;

    if (!targetSticker && !targetVideo) {
      await sendBotMessage(
        chatId,
        { text: `🎞️ Reply to a sticker or video with *${PREFIX}gif* or *${PREFIX}tovideo*.` },
        { quoted: msg }
      );
      return;
    }

    try {
      if (targetVideo) {
        const vidBuf = await mediaToBuffer(targetVideo, 'video');
        await sendBotMessage(
          chatId,
          {
            video: vidBuf,
            gifPlayback: true,
            caption: '🎞️ *Converted to GIF Playback*\n\n✨ *Hexa Web Solutions*'
          },
          { quoted: msg }
        );
        return;
      }

      const stickerBuf = await mediaToBuffer(targetSticker, 'sticker');
      const mp4Buf = await webpOrVideoToMp4Buffer(stickerBuf, 'webp');
      await sendBotMessage(
        chatId,
        {
          video: mp4Buf,
          gifPlayback: true,
          caption: '🎞️ *Sticker Converted to Video/GIF*\n\n✨ *Hexa Web Solutions*'
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ Conversion failed: ${err?.message || 'Try an animated sticker or short video.'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'tovid' || cmd === 'ptv2vid' || cmd === 'videonote') {
    if (!featureFlags.videonote) {
      await sendBotMessage(chatId, { text: '⛔ Video note converter is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const quoted = getQuotedMessage(msg);
    const direct = unwrapInnerMessage(msg.message);
    const targetPtv = quoted?.ptvMessage || direct?.ptvMessage || quoted?.videoMessage;

    if (!targetPtv) {
      await sendBotMessage(
        chatId,
        { text: `⭕ Reply to a circular video note with *${PREFIX}tovid* to convert it to a normal video.` },
        { quoted: msg }
      );
      return;
    }

    try {
      const videoBuf = await mediaToBuffer(targetPtv, 'video');
      await sendBotMessage(
        chatId,
        {
          video: videoBuf,
          ptv: false,
          caption: '🎥 *Video Note Converted to Standard Video*\n\n✨ *Hexa Web Solutions*'
        },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ Could not convert video note: ${err?.message || 'Unknown error'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'vv' || cmd === 'viewonce') {
    if (!featureFlags.viewonce) {
      await sendBotMessage(chatId, { text: '⛔ View-once saver is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const rawQuoted = msg.message?.extendedTextMessage?.contextInfo?.quotedMessage;
    const innerQuoted = unwrapInnerMessage(rawQuoted);

    if (!innerQuoted) {
      await sendBotMessage(
        chatId,
        { text: `👁️‍🗨️ Reply to a view-once photo, video, or voice message with *${PREFIX}vv*.` },
        { quoted: msg }
      );
      return;
    }

    try {
      if (innerQuoted.imageMessage) {
        const buf = await mediaToBuffer(innerQuoted.imageMessage, 'image');
        const cap = innerQuoted.imageMessage.caption || '';
        await sendBotMessage(
          chatId,
          {
            image: buf,
            caption: `👁️‍🗨️ *View-Once Saved*${cap ? `\n${cap}` : ''}\n\n✨ *Hexa Web Solutions*`
          },
          { quoted: msg }
        );
        return;
      }

      if (innerQuoted.videoMessage || innerQuoted.ptvMessage) {
        const vidObj = innerQuoted.videoMessage || innerQuoted.ptvMessage;
        const buf = await mediaToBuffer(vidObj, 'video');
        const cap = vidObj.caption || '';
        await sendBotMessage(
          chatId,
          {
            video: buf,
            caption: `👁️‍🗨️ *View-Once Saved*${cap ? `\n${cap}` : ''}\n\n✨ *Hexa Web Solutions*`
          },
          { quoted: msg }
        );
        return;
      }

      if (innerQuoted.audioMessage) {
        const buf = await mediaToBuffer(innerQuoted.audioMessage, 'audio');
        await sendBotMessage(
          chatId,
          {
            audio: buf,
            mimetype: innerQuoted.audioMessage.mimetype || 'audio/mpeg',
            ptt: false
          },
          { quoted: msg }
        );
        return;
      }

      await sendBotMessage(
        chatId,
        { text: '⚠️ Replied message does not contain supported view-once media.' },
        { quoted: msg }
      );
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ Could not save view-once media: ${err?.message || 'Unknown error'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'readstatus' || cmd === 'savestatus') {
    const rawQuoted = msg.message?.extendedTextMessage?.contextInfo?.quotedMessage;
    const innerQuoted = unwrapInnerMessage(rawQuoted);
    if (!innerQuoted) {
      await sendBotMessage(
        chatId,
        { text: `📥 Reply to a contact's WhatsApp status with *${PREFIX}readstatus* to save it.` },
        { quoted: msg }
      );
      return;
    }

    try {
      if (innerQuoted.imageMessage) {
        const buf = await mediaToBuffer(innerQuoted.imageMessage, 'image');
        await sendBotMessage(
          chatId,
          {
            image: buf,
            caption: `📥 *Saved Status*\n${innerQuoted.imageMessage.caption || ''}`.trim()
          },
          { quoted: msg }
        );
        return;
      }
      if (innerQuoted.videoMessage) {
        const buf = await mediaToBuffer(innerQuoted.videoMessage, 'video');
        await sendBotMessage(
          chatId,
          {
            video: buf,
            caption: `📥 *Saved Status*\n${innerQuoted.videoMessage.caption || ''}`.trim()
          },
          { quoted: msg }
        );
        return;
      }
      const statusText = extractText(innerQuoted);
      if (statusText) {
        await sendBotMessage(chatId, { text: `📥 *Saved Text Status:*\n\n${statusText}` }, { quoted: msg });
        return;
      }
      await sendBotMessage(chatId, { text: '⚠️ Unsupported status type.' }, { quoted: msg });
    } catch (err) {
      await sendBotMessage(
        chatId,
        { text: `⚠️ Failed to save status: ${err?.message || 'Unknown error'}` },
        { quoted: msg }
      );
    }
    return;
  }

  if (!isGroup) {
    if (['tagall', 'mute', 'unmute'].includes(cmd)) {
      await sendBotMessage(
        chatId,
        { text: '👥 This command can only be used in a group chat.' },
        { quoted: msg }
      );
    }
    return;
  }

  if (cmd === 'tagall') {
    if (!featureFlags.tagall) {
      await sendBotMessage(chatId, { text: '⛔ Tagall command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const metadata = await sock.groupMetadata(chatId);
    const mentions = metadata.participants.map((p) => p.id);
    const header = argText ? `📣 *${argText}*\n\n` : '📣 *Group Mention:*\n';
    const list = mentions.map((jid) => `@${jid.split('@')[0]}`).join(' ');
    await sendBotMessage(chatId, { text: `${header}${list}`, mentions }, { quoted: msg });
    return;
  }

  if (cmd === 'mute') {
    if (!featureFlags.groupcontrol) {
      await sendBotMessage(chatId, { text: '⛔ Group control is currently *OFF*.' }, { quoted: msg });
      return;
    }
    await sock.groupSettingUpdate(chatId, 'announcement');
    await sendBotMessage(chatId, { text: '🔇 Group muted. Only admins can send messages now.' });
    return;
  }

  if (cmd === 'unmute') {
    if (!featureFlags.groupcontrol) {
      await sendBotMessage(chatId, { text: '⛔ Group control is currently *OFF*.' }, { quoted: msg });
      return;
    }
    await sock.groupSettingUpdate(chatId, 'not_announcement');
    await sendBotMessage(chatId, { text: '🔊 Group unmuted. All members can send messages now.' });
  }
}

async function handleAntiDelete(msg) {
  if (!featureFlags.antidelete) return;

  const protocolMsg = msg.message?.protocolMessage;
  if (!protocolMsg || protocolMsg.type !== 0) return; // 0 = REVOKE

  const chatId = msg.key?.remoteJid || protocolMsg.key?.remoteJid;
  const revokedId = protocolMsg.key?.id;
  if (!chatId || !revokedId) return;

  const original = messageCache.get(getCacheKey(chatId, revokedId));
  if (!original || !original.message) return;

  const isGroup = chatId.endsWith('@g.us');
  const senderJid = original.key.participant || chatId;
  const senderNumber = String(senderJid).split('@')[0];
  const senderLabel = isGroup ? `@${senderNumber}` : `+${senderNumber}`;
  const mentions = isGroup ? [senderJid] : [];
  const scopeLabel = isGroup ? 'Group Chat' : 'Private Chat';
  const bodyText = extractText(original.message);

  if (bodyText) {
    await sendBotMessage(chatId, {
      text: [
        '🗑️ *ANTI-DELETE ALERT*',
        `📍 *Chat:* ${scopeLabel}`,
        `👤 *Deleted by:* ${senderLabel}`,
        `💬 *Message:* ${bodyText}`,
        '',
        '✨ *Hexa Web Solutions*'
      ].join('\n'),
      mentions
    });
    return;
  }

  const innerOrig = unwrapInnerMessage(original.message);
  if (innerOrig?.imageMessage) {
    const buf = await mediaToBuffer(innerOrig.imageMessage, 'image');
    await sendBotMessage(chatId, {
      image: buf,
      caption: [
        '🗑️ *ANTI-DELETE ALERT*',
        `📍 *Chat:* ${scopeLabel}`,
        `👤 *Image deleted by:* ${senderLabel}`,
        '',
        '✨ *Hexa Web Solutions*'
      ].join('\n'),
      mentions
    });
  }
}

async function runStartBot() {
  if (!fs.existsSync(SESSION_DIR)) {
    fs.mkdirSync(SESSION_DIR, { recursive: true });
  }

  if (sock) {
    try {
      sock.ev.removeAllListeners();
      sock.end(undefined);
    } catch (_) {}
    sock = null;
  }

  const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR);
  const { version } = await fetchLatestBaileysVersion();

  setStatus('connecting', 'Initializing WhatsApp socket...');

  const nextSock = makeWASocket({
    version,
    logger: pino({ level: 'silent' }),
    auth: state,
    printQRInTerminal: false,
    markOnlineOnConnect: false,
    browser: ['Ubuntu', 'Chrome', '20.0.04']
  });

  sock = nextSock;

  nextSock.ev.on('creds.update', saveCreds);

  nextSock.ev.on('connection.update', async (update) => {
    if (sock !== nextSock) return;
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      latestQrDataUrl = await QRCode.toDataURL(qr, { width: 280, margin: 2 });
      setStatus('qr', 'Scan the QR code with WhatsApp Linked Devices.');
      io.emit('qr-code', latestQrDataUrl);
    }

    if (connection === 'connecting') {
      setStatus('connecting', 'Connecting to WhatsApp...');
    }

    if (connection === 'open') {
      latestQrDataUrl = null;
      io.emit('qr-code', null);
      try {
        await nextSock.sendPresenceUpdate('unavailable');
      } catch (err) {
        console.error('Presence update error:', err);
      }
      setStatus('connected', 'WhatsApp device linked and active.');
    }

    if (connection === 'close') {
      const err = lastDisconnect?.error;
      const statusCode =
        err instanceof Boom ? err.output?.statusCode : err?.output?.statusCode;
      const loggedOut = statusCode === DisconnectReason.loggedOut || statusCode === 401;

      if (loggedOut) {
        latestQrDataUrl = null;
        io.emit('qr-code', null);
        if (fs.existsSync(SESSION_DIR)) {
          fs.rmSync(SESSION_DIR, { recursive: true, force: true });
        }
        setStatus('logged_out', 'Session logged out. Scan QR or request pairing code again.');
        scheduleReconnect(2500);
        return;
      }

      setStatus('reconnecting', `Disconnected (${statusCode || 'unknown'}). Reconnecting...`);
      scheduleReconnect(2500);
    }
  });

  nextSock.ev.on('group-participants.update', async (event) => {
    if (!featureFlags.welcome || !event?.id || !event?.participants?.length) return;
    try {
      const mentions = event.participants;
      const tags = mentions.map((jid) => `@${jid.split('@')[0]}`).join(', ');
      if (event.action === 'add') {
        await sendBotMessage(event.id, {
          text: `👋 Welcome to the group, ${tags}!\n\n✨ *Hexa Web Solutions*`,
          mentions
        });
      } else if (event.action === 'remove') {
        await sendBotMessage(event.id, {
          text: `👋 Goodbye, ${tags}.\n\n✨ *Hexa Web Solutions*`,
          mentions
        });
      }
    } catch (err) {
      console.error('Group participant update error:', err);
    }
  });

  nextSock.ev.on('messages.upsert', async ({ messages, type }) => {
    if (type !== 'notify') return;
    for (const msg of messages || []) {
      try {
        if (!msg?.message) continue;

        // Auto-view WhatsApp statuses when enabled
        if (msg.key?.remoteJid === 'status@broadcast') {
          if (featureFlags.autostatus && !msg.key?.fromMe) {
            try {
              await nextSock.readMessages([msg.key]);
            } catch (_) {}
          }
          continue;
        }

        // Ignore outgoing messages sent by this bot so it cannot loop on its own replies
        if (msg.key?.fromMe && sentBotIds.has(msg.key.id)) continue;

        if (msg.message.protocolMessage) {
          if (featureFlags.antidelete) {
            await handleAntiDelete(msg);
          }
          continue;
        }

        if (featureFlags.antidelete) {
          cacheMessage(msg);
        }

        const text = extractText(msg.message);
        if (text.startsWith(PREFIX)) {
          await handleCommand(msg, text);
        }
      } catch (err) {
        console.error('Message handler error:', err);
      }
    }
  });
}

async function startBot() {
  if (startPromise) {
    return startPromise;
  }

  startPromise = (async () => {
    try {
      await runStartBot();
    } catch (err) {
      console.error('Hexa Bot error:', err);
      setStatus('error', err?.message || 'Failed to start bot.');
      throw err;
    } finally {
      startPromise = null;
    }
  })();

  return startPromise;
}

io.on('connection', (socket) => {
  socket.emit('bot-status', {
    status: botStatus,
    detail: '',
    hasQr: Boolean(latestQrDataUrl)
  });

  if (latestQrDataUrl) {
    socket.emit('qr-code', latestQrDataUrl);
  }

  socket.on('request-pairing', async (payload) => {
    try {
      const phone = typeof payload === 'string' ? payload : payload?.phone;
      setStatus('connecting', 'Requesting pairing code...');
      const code = await requestPairingSafe(phone, 3);
      socket.emit('pairing-code', { code });
      setStatus('connecting', 'Enter the pairing code in WhatsApp Linked Devices.');
    } catch (err) {
      console.error('Hexa Bot pairing error:', err);
      setStatus('error', err?.message || 'Could not generate pairing code.');
      socket.emit('pairing-error', {
        message: err?.message || 'Could not generate pairing code.'
      });
    }
  });

  socket.on('reset-session', async () => {
    try {
      await resetSession();
      socket.emit('session-reset', { ok: true });
    } catch (err) {
      socket.emit('pairing-error', {
        message: err?.message || 'Failed to reset session.'
      });
    }
  });
});

process.on('unhandledRejection', (reason) => {
  console.error('Unhandled Rejection:', reason);
});

process.on('uncaughtException', (err) => {
  console.error('Uncaught Exception:', err);
});

server.listen(PORT, () => {
  console.log(`Hexa WhatsApp Bot running on port ${PORT}`);
  startBot().catch((err) => console.error('Initial startBot error:', err));
});
