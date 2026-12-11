const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');
const {
    default: makeWASocket,
    useMultiFileAuthState,
    downloadMediaMessage,
    delay
} = require('@whiskeysockets/baileys');
const pino = require('pino');
const QRCode = require('qrcode');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

// Root එකේ තියෙන index.html serve කිරීම
app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'index.html'));
});

const activeBots = new Map();
const messageCache = new Map();

const customReplies = {
    'price': 'Package විස්තර සඳහා Hexa WhatsApp Bot dashboard එක පරීක්ෂා කරන්න.',
    'hello': 'ආයුබෝවන්! මම Hexa WhatsApp Bot. Commands බැලීමට .menu type කරන්න.',
    'info': 'Hexa WhatsApp Bot — Welcome/Goodbye, Group Controls, Anti-Delete, QR & Sticker.'
};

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

function isViewOnceMessage(message) {
    if (!message) return false;
    return Boolean(
        message.viewOnceMessage ||
        message.viewOnceMessageV2 ||
        message.viewOnceMessageV2Extension ||
        message.imageMessage?.viewOnce ||
        message.videoMessage?.viewOnce ||
        message.audioMessage?.viewOnce
    );
}

function cacheMessage(msg) {
    if (!msg || !msg.key || !msg.key.id || !msg.message) return;
    if (isViewOnceMessage(msg.message)) return;

    messageCache.set(msg.key.id, {
        key: msg.key,
        message: msg.message,
        savedAt: Date.now()
    });

    if (messageCache.size > 2000) {
        const oldestKey = messageCache.keys().next().value;
        messageCache.delete(oldestKey);
    }
}

io.on('connection', (socket) => {
    socket.on('request-pairing', async (phoneNumber) => {
        try {
            const cleanNumber = String(phoneNumber || '').replace(/[^0-9]/g, '');
            if (cleanNumber.length < 8) {
                socket.emit('error-msg', 'නිවැරදි WhatsApp අංකයක් ඇතුළත් කරන්න (උදා: 94771234567).');
                return;
            }

            const sessionPath = `./sessions/${cleanNumber}`;
            const { state, saveCreds } = await useMultiFileAuthState(sessionPath);

            const sock = makeWASocket({
                auth: state,
                printQRInTerminal: false,
                logger: pino({ level: 'silent' }),
                browser: ['Ubuntu', 'Chrome', '20.0.04']
            });

            sock.ev.on('creds.update', saveCreds);

            if (!sock.authState.creds.registered) {
                await delay(1500);
                const code = await sock.requestPairingCode(cleanNumber);
                socket.emit('pairing-code', code);
            }

            sock.ev.on('connection.update', (update) => {
                if (update.connection === 'open') {
                    activeBots.set(cleanNumber, sock);
                    socket.emit('bot-connected', 'Hexa WhatsApp Bot සාර්ථකව සම්බන්ධ විය!');
                }
            });

            sock.ev.on('group-participants.update', async (event) => {
                try {
                    const { id: groupJid, participants, action } = event;
                    if (!groupJid || !Array.isArray(participants) || participants.length === 0) return;

                    const groupMetadata = await sock.groupMetadata(groupJid);
                    const groupName = groupMetadata.subject || 'Group';

                    for (const participant of participants) {
                        const userTag = `@${participant.split('@')[0]}`;
                        if (action === 'add') {
                            await sock.sendMessage(groupJid, {
                                text: `ආයුබෝවන් ${userTag}! *${groupName}* group එකට සාදරයෙන් පිළිගනිමු.`,
                                mentions: [participant]
                            });
                        } else if (action === 'remove' || action === 'leave') {
                            await sock.sendMessage(groupJid, {
                                text: `${userTag} *${groupName}* group එකෙන් ඉවත් විය. සුබ ගමන්!`,
                                mentions: [participant]
                            });
                        }
                    }
                } catch (err) {
                    console.error('Group participant update error:', err);
                }
            });

            sock.ev.on('messages.upsert', async ({ messages }) => {
                try {
                    const msg = messages[0];
                    if (!msg || !msg.message) return;

                    if (msg.key.remoteJid === 'status@broadcast' && !msg.key.fromMe) {
                        await sock.readMessages([msg.key]);
                        return;
                    }

                    const protocolMsg = msg.message.protocolMessage;
                    if (protocolMsg && protocolMsg.type === 0 && protocolMsg.key?.id) {
                        const cached = messageCache.get(protocolMsg.key.id);
                        if (cached) {
                            const chatJid = cached.key.remoteJid;
                            const senderJid = cached.key.participant || cached.key.remoteJid;
                            const senderTag = `@${String(senderJid).split('@')[0]}`;
                            const recoveredText = extractText(cached.message);

                            await sock.sendMessage(chatJid, {
                                text: `*HEXA ANTI-DELETE*\nSender: ${senderTag}\nMessage: ${recoveredText || '[Media message]'}`,
                                mentions: [senderJid]
                            });

                            if (cached.message.imageMessage) {
                                const imgBuf = await downloadMediaMessage(
                                    cached,
                                    'buffer',
                                    {},
                                    { logger: pino({ level: 'silent' }), reuploadRequest: sock.updateMediaMessage }
                                );
                                await sock.sendMessage(chatJid, {
                                    image: imgBuf,
                                    caption: `Recovered image from ${senderTag}`,
                                    mentions: [senderJid]
                                });
                            } else if (cached.message.videoMessage) {
                                const vidBuf = await downloadMediaMessage(
                                    cached,
                                    'buffer',
                                    {},
                                    { logger: pino({ level: 'silent' }), reuploadRequest: sock.updateMediaMessage }
                                );
                                await sock.sendMessage(chatJid, {
                                    video: vidBuf,
                                    caption: `Recovered video from ${senderTag}`,
                                    mentions: [senderJid]
                                });
                            }
                        }
                        return;
                    }

                    cacheMessage(msg);
                    if (msg.key.fromMe) return;

                    const sender = msg.key.remoteJid;
                    const isGroup = sender.endsWith('@g.us');
                    const text = extractText(msg.message);
                    const lowerText = text.toLowerCase();

                    if (lowerText === '.menu') {
                        await sock.sendMessage(sender, {
                            text: [
                                '*HEXA WHATSAPP BOT MENU*',
                                '• *.menu* - Commands ලැයිස්තුව',
                                '• *.ping* - Bot response speed',
                                '• *.qr <text/url>* - QR code image',
                                '• *.s* - Photo caption ලෙස දමා Sticker',
                                '• *.mute* / *.unmute* / *.tagall <text>* / *.kick*',
                                '• Auto: Welcome/Goodbye, Anti-Delete, Auto-Status'
                            ].join('\n')
                        });
                        return;
                    }

                    if (lowerText === '.ping') {
                        const start = Date.now();
                        await sock.sendMessage(sender, { text: `Pong! Speed: ${Date.now() - start}ms` });
                        return;
                    }

                    if (lowerText.startsWith('.qr ')) {
                        const content = text.slice(4).trim();
                        if (!content) {
                            await sock.sendMessage(sender, { text: 'භාවිතය: .qr https://example.com' }, { quoted: msg });
                            return;
                        }
                        const qrBuffer = await QRCode.toBuffer(content, { width: 512 });
                        await sock.sendMessage(sender, { image: qrBuffer, caption: `QR Code: ${content}` }, { quoted: msg });
                        return;
                    }

                    if (lowerText === '.s' && msg.message.imageMessage) {
                        const imgBuffer = await downloadMediaMessage(
                            msg,
                            'buffer',
                            {},
                            { logger: pino({ level: 'silent' }), reuploadRequest: sock.updateMediaMessage }
                        );
                        await sock.sendMessage(sender, { sticker: imgBuffer }, { quoted: msg });
                        return;
                    }

                    if (isGroup) {
                        if (lowerText === '.mute') {
                            await sock.groupSettingUpdate(sender, 'announcement');
                            await sock.sendMessage(sender, { text: 'Group muted.' });
                            return;
                        }

                        if (lowerText === '.unmute') {
                            await sock.groupSettingUpdate(sender, 'not_announcement');
                            await sock.sendMessage(sender, { text: 'Group unmuted.' });
                            return;
                        }

                        if (lowerText === '.tagall' || lowerText.startsWith('.tagall ')) {
                            const extraNote = text.slice(7).trim();
                            const metadata = await sock.groupMetadata(sender);
                            const mentions = metadata.participants.map((p) => p.id);
                            const listText = mentions.map((id) => `@${id.split('@')[0]}`).join(' ');
                            await sock.sendMessage(sender, {
                                text: `*TAG ALL*\n${extraNote ? extraNote + '\n\n' : ''}${listText}`,
                                mentions
                            });
                            return;
                        }

                        if (lowerText === '.kick') {
                            const quotedParticipant = msg.message?.extendedTextMessage?.contextInfo?.participant;
                            const mentioned = msg.message?.extendedTextMessage?.contextInfo?.mentionedJid || [];
                            const targetUser = quotedParticipant || mentioned[0];
                            if (!targetUser) {
                                await sock.sendMessage(sender, { text: 'Remove කිරීමට member ගේ message එකකට reply කර .kick type කරන්න.' }, { quoted: msg });
                                return;
                            }
                            await sock.groupParticipantsUpdate(sender, [targetUser], 'remove');
                            await sock.sendMessage(sender, {
                                text: `@${targetUser.split('@')[0]} group එකෙන් ඉවත් කරන ලදී.`,
                                mentions: [targetUser]
                            });
                            return;
                        }
                    }

                    if (customReplies[lowerText]) {
                        await sock.sendMessage(sender, { text: customReplies[lowerText] }, { quoted: msg });
                    }
                } catch (err) {
                    console.error('Message handler error:', err);
                }
            });
        } catch (err) {
            console.error('Hexa Bot error:', err);
            socket.emit('error-msg', 'දෝෂයක් ඇති විය. නැවත උත්සාහ කරන්න.');
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`Hexa WhatsApp Bot running on port ${PORT}`);
});
