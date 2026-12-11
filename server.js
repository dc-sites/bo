const fs = require('fs');
const os = require('os');
const path = require('path');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');
const pino = require('pino');
const QRCode = require('qrcode');
const sharp = require('sharp');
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
const PREFIX = '.';
const MAX_CACHE_SIZE = 800;
const MAX_SENT_IDS = 1200;

app.use(express.json());

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

let sock = null;
let botStatus = 'disconnected';
let latestQrDataUrl = null;
let isStarting = false;

// 'public' = anyone can use allowed commands; 'private' = only owner (fromMe) can use commands
let botMode = 'public';

let stickerMeta = {
  pack: 'Hexa Bot',
  author: 'Hexa Web Solutions'
};

const featureFlags = {
  commands: true,
  antidelete: true,
  welcome: true,
  sticker: true,
  toimg: true,
  calc: true,
  song: true,
  mp3: true,
  bigtext: true,
  qr: true,
  tagall: true,
  groupcontrol: true
};

// Keyed by `${chatId}:${msgId}` so DMs and groups never collide (in-memory; resets on restart)
const messageCache = new Map();

// Tracks outgoing bot message IDs so fromMe commands do not trigger reply loops
const sentBotIds = new Set();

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

function extractText(message) {
  if (!message) return '';
  return (
    message.conversation ||
    message.extendedTextMessage?.text ||
    message.imageMessage?.caption ||
    message.videoMessage?.caption ||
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
  return await sharp(stickerBuffer, { animated: false })
    .png()
    .toBuffer();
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
    return {
      title: query,
      audioBuffer: Buffer.from(arrBuf)
    };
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
  return {
    title,
    audioBuffer: Buffer.from(arrBuf)
  };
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
    `🏷️ *Sticker Pack:* ${stickerMeta.pack} | ${stickerMeta.author}`,
    '',
    '📌 *General & Media Commands*',
    `• 📜 *${PREFIX}menu* — Display command menu`,
    `• 🏓 *${PREFIX}ping* — Check bot speed & latency`,
    `• 🔳 *${PREFIX}qr <text/url>* — Generate a QR code`,
    `• 🖼️ *${PREFIX}s* — Convert image to sticker`,
    `• 📸 *${PREFIX}toimg* — Convert replied sticker to image`,
    `• 🎵 *${PREFIX}mp3* — Convert replied video/audio to MP3`,
    `• 🎶 *${PREFIX}song <query>* — Download song audio`,
    `• 🅰️ *${PREFIX}big <text>* — Render big text art`,
    `• 🧮 *${PREFIX}calc <expr>* — Calculate math expression`,
    '',
    '👥 *Group Management*',
    `• 📣 *${PREFIX}tagall [msg]* — Mention all members`,
    `• 🔇 *${PREFIX}mute* — Admins-only chat`,
    `• 🔊 *${PREFIX}unmute* — All-members chat`,
    '',
    '⚙️ *Owner Controls*',
    `• 🔄 *${PREFIX}mode public|private* — Switch bot mode`,
    `• 🎛️ *${PREFIX}feature [name on|off]* — Toggle features`,
    `• 🏷️ *${PREFIX}stickerpack <pack>|<author>* — Set sticker pack info`,
    '',
    '━━━━━━━━━━━━━━━━━━━━',
    '✨ *Hexa Web Solutions*'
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

async function handleCommand(msg, text) {
  const chatId = msg.key.remoteJid;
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

  if (cmd === 'ping') {
    const start = Date.now();
    await sendBotMessage(chatId, { text: '🏓 *Pong!*' }, { quoted: msg });
    const latency = Date.now() - start;
    await sendBotMessage(chatId, { text: `⚡ Latency: *${latency} ms*` });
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

    const quoted = msg.message?.extendedTextMessage?.contextInfo?.quotedMessage;
    const videoMsg = quoted?.videoMessage || msg.message?.videoMessage;
    const audioMsg = quoted?.audioMessage || msg.message?.audioMessage;

    if (!videoMsg && !audioMsg) {
      await sendBotMessage(
        chatId,
        { text: `🎵 Reply to a video, voice note, or audio file with *${PREFIX}mp3*.` },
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
    const payload = argText || 'https://hexa.example.com';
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

  if (cmd === 's' || cmd === 'sticker') {
    if (!featureFlags.sticker) {
      await sendBotMessage(chatId, { text: '⛔ Sticker command is currently *OFF*.' }, { quoted: msg });
      return;
    }
    const quotedImg = msg.message?.extendedTextMessage?.contextInfo?.quotedMessage?.imageMessage;
    const directImg = msg.message?.imageMessage;
    const targetImg = quotedImg || directImg;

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
    const quotedSticker = msg.message?.extendedTextMessage?.contextInfo?.quotedMessage?.stickerMessage;
    const directSticker = msg.message?.stickerMessage;
    const targetSticker = quotedSticker || directSticker;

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

  if (original.message.imageMessage) {
    const buf = await mediaToBuffer(original.message.imageMessage, 'image');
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

async function startBot() {
  if (isStarting) return;
  isStarting = true;

  try {
    if (!fs.existsSync(SESSION_DIR)) {
      fs.mkdirSync(SESSION_DIR, { recursive: true });
    }

    const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR);
    const { version } = await fetchLatestBaileysVersion();

    setStatus('connecting', 'Initializing WhatsApp socket...');

    sock = makeWASocket({
      version,
      logger: pino({ level: 'silent' }),
      auth: state,
      printQRInTerminal: false,
      markOnlineOnConnect: false,
      browser: ['Ubuntu', 'Chrome', '20.0.04']
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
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
          await sock.sendPresenceUpdate('unavailable');
        } catch (err) {
          console.error('Presence update error:', err);
        }
        setStatus('connected', 'WhatsApp device linked and active.');
      }

      if (connection === 'close') {
        const err = lastDisconnect?.error;
        const statusCode =
          err instanceof Boom ? err.output?.statusCode : err?.output?.statusCode;
        const loggedOut = statusCode === DisconnectReason.loggedOut;

        if (loggedOut) {
          latestQrDataUrl = null;
          setStatus('logged_out', 'Session logged out. Reset session or scan QR again.');
          return;
        }

        setStatus('reconnecting', `Disconnected (${statusCode || 'unknown'}). Reconnecting...`);
        await delay(2000);
        isStarting = false;
        startBot().catch((e) => console.error('Reconnect error:', e));
      }
    });

    sock.ev.on('group-participants.update', async (event) => {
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

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
      if (type !== 'notify') return;
      for (const msg of messages || []) {
        try {
          if (!msg?.message) continue;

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
  } catch (err) {
    console.error('Hexa Bot error:', err);
    setStatus('error', err?.message || 'Failed to start bot.');
  } finally {
    isStarting = false;
  }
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
