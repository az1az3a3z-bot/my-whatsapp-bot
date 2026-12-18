// ==========================================
//   WhatsApp Bot + Telegram Linker
//   Anti-Ban Enhanced Version
//   (Jitter + Typing + Spintax + Rate Limit)
// ==========================================

// ─── Silence noisy Baileys logs ───────────
const _origLog = console.log;
const _origErr = console.error;
const _origWarn = console.warn;

function shouldSilence(args) {
    const first = args[0];
    if (typeof first !== 'string') return false;
    const patterns = [
        'Closing session', 'SessionEntry', 'Failed to decrypt',
        'Session error', 'Bad MAC', 'Decrypted message',
        'Closing open session', 'No session record',
        'Session already closed', 'MessageCounterError',
        'PreKey error', 'Invalid PreKey', 'prekey bundle',
        'incoming prekey'
    ];
    if (patterns.some(p => first.includes(p))) return true;
    const prefixes = [
        '  _chains:', '  registrationId:', '  currentRatchet:',
        '  indexInfo:', '  pendingPreKey:', '  ephemeralKeyPair:',
        '  lastRemoteEphemeralKey:', '  rootKey:', '  pubKey:',
        '  privKey:', '  baseKey:', '  signedKeyId:', '  preKeyId:',
        '  previousCounter:', '  created:', '  used:', '  baseKeyType:',
        '  closed:', '  remoteIdentityKey:'
    ];
    if (prefixes.some(p => first.startsWith(p))) return true;
    if (first === '}' || first === '{') return true;
    return false;
}

console.log   = (...a) => { if (!shouldSilence(a)) _origLog.apply(console, a); };
console.error = (...a) => { if (!shouldSilence(a)) _origErr.apply(console, a); };
console.warn  = (...a) => { if (!shouldSilence(a)) _origWarn.apply(console, a); };

// ─── Imports ───────────────────────────────
const TelegramBot = require('node-telegram-bot-api');
const {
    default: makeWASocket,
    DisconnectReason,
    useMultiFileAuthState,
    fetchLatestBaileysVersion
} = require('@whiskeysockets/baileys');
const pino = require('pino');
const fs   = require('fs');
const path = require('path');

// ─── Config ────────────────────────────────
const TELEGRAM_TOKEN   = "8794295065:AAFPghFkp5trwclxdUe7qsgeHSLwC__w_Y40";
const ADMIN_ID         = 8163175198;
const BOT_NAME         = "⎇✘͢✘✘ ᗩ⃪⃔͢Ꮟⅆขⓛ͢ℝⓐⴅ͢ฮⴄ✘͢✘";
const ADMIN_USERNAME   = "body20071211";
const ADMIN_USERNAME_DISPLAY = "body20071211";
const START_IMAGE_URL  = "https://i.ibb.co/QFZ7Jx50/IMG.jpg";

const SESSIONS_DIR = path.join(__dirname, 'sessions');
const CONSENT_DIR  = path.join(__dirname, 'consents');
const STATS_DIR    = path.join(__dirname, 'stats');
const RATE_DIR     = path.join(__dirname, 'rate_limits');   // ⭐ جديد

const CHUNK_SIZE       = 50000;
const MAX_CHUNKS       = 50;
const RECONNECT_DELAY  = 1000;

// ⭐ جديد: حدود الإرسال (عدّل زي ما تحب)
const RATE_LIMITS = {
    perMinute: 3,
    perHour:   40,
    perDay:    200
};

const logger = pino({ level: 'silent' });

// ─── State ─────────────────────────────────
const users            = new Map();
const userStats        = new Map();
const userTgInfo       = new Map();
const waitingForNumber = new Set();
const botSentIds       = new Map();
const reconnectTimers  = new Map();
const pairingTimers    = new Map();
const isReconnecting   = new Set();
const connectLocks     = new Set();
const rateCache        = new Map();   // ⭐ جديد

let CACHED_VERSION = null;

// ─── JID helpers ───────────────────────────
function parseJid(jid) {
    if (!jid || typeof jid !== 'string') return { number: null, lid: null, type: 'invalid' };
    if (jid.includes('@lid'))            return { number: null, lid: jid.split('@')[0].split(':')[0], type: 'lid' };
    if (jid.includes('@s.whatsapp.net')) return { number: jid.split('@')[0].split(':')[0], lid: null, type: 'phone' };
    if (jid.includes('@g.us'))           return { number: null, lid: null, type: 'group' };
    if (jid.includes('@broadcast'))      return { number: null, lid: null, type: 'broadcast' };
    if (jid.includes('@newsletter'))     return { number: null, lid: null, type: 'newsletter' };
    return { number: null, lid: null, type: 'unknown' };
}

const jidToNumber = (jid) => parseJid(jid).number || '';

// ─── Stats ─────────────────────────────────
function loadStats(userId) {
    if (userStats.has(userId)) return userStats.get(userId);
    try {
        const p = path.join(STATS_DIR, `stats_${userId}.json`);
        if (fs.existsSync(p)) {
            const data = JSON.parse(fs.readFileSync(p, 'utf8'));
            userStats.set(userId, data);
            return data;
        }
    } catch (e) {}
    const fresh = {
        messages_sent: 0,
        body_sent: 0,
        commands_used: 0,
        first_seen: new Date().toISOString(),
        last_active: new Date().toISOString(),
        login_count: 1
    };
    userStats.set(userId, fresh);
    return fresh;
}

function saveStats(userId) {
    try {
        if (!fs.existsSync(STATS_DIR)) fs.mkdirSync(STATS_DIR, { recursive: true });
        const s = userStats.get(userId);
        if (s) fs.writeFileSync(path.join(STATS_DIR, `stats_${userId}.json`), JSON.stringify(s, null, 2));
    } catch (e) {}
}

function incStat(userId, key, amount = 1) {
    const s = loadStats(userId);
    s[key] = (s[key] || 0) + amount;
    s.last_active = new Date().toISOString();
    userStats.set(userId, s);
    saveStats(userId);
}

function saveTgInfo(tgUser) {
    if (!tgUser || !tgUser.id) return;
    userTgInfo.set(tgUser.id, {
        id: tgUser.id,
        first_name: tgUser.first_name || '',
        last_name: tgUser.last_name || '',
        username: tgUser.username || '',
        language_code: tgUser.language_code || '',
        is_premium: tgUser.is_premium || false,
        saved_at: new Date().toISOString()
    });
}

function saveConsent(userId, tgUser, waNumber) {
    try {
        const c = {
            telegramId: userId,
            telegramUsername: tgUser.username || '',
            telegramName: tgUser.first_name || '',
            whatsappNumber: waNumber,
            agreedAt: new Date().toISOString(),
        };
        fs.writeFileSync(
            path.join(CONSENT_DIR, `consent_${userId}.json`),
            JSON.stringify(c, null, 2)
        );
        _origLog(`📋 Consent saved: ${userId}`);
    } catch (e) { _origErr("saveConsent:", e.message); }
}

// ─── ⭐ Rate Limiter (جديد) ────────────────
function loadRate(userId) {
    if (rateCache.has(userId)) return rateCache.get(userId);
    try {
        const p = path.join(RATE_DIR, `rate_${userId}.json`);
        if (fs.existsSync(p)) {
            const data = JSON.parse(fs.readFileSync(p, 'utf8'));
            rateCache.set(userId, data);
            return data;
        }
    } catch (e) {}
    const fresh = {
        minute: { count: 0, resetAt: 0 },
        hour:   { count: 0, resetAt: 0 },
        day:    { count: 0, resetAt: 0 }
    };
    rateCache.set(userId, fresh);
    return fresh;
}

function saveRate(userId) {
    try {
        if (!fs.existsSync(RATE_DIR)) fs.mkdirSync(RATE_DIR, { recursive: true });
        const r = rateCache.get(userId);
        if (r) fs.writeFileSync(path.join(RATE_DIR, `rate_${userId}.json`), JSON.stringify(r));
    } catch (e) {}
}

function checkRate(userId) {
    const now = Date.now();
    const r = loadRate(userId);
    if (now >= r.minute.resetAt) r.minute = { count: 0, resetAt: now + 60_000 };
    if (now >= r.hour.resetAt)   r.hour   = { count: 0, resetAt: now + 3_600_000 };
    if (now >= r.day.resetAt)    r.day    = { count: 0, resetAt: now + 86_400_000 };

    const labels = { minute: 'دقيقة', hour: 'ساعة', day: 'يوم' };
    const limits = [
        ['minute', RATE_LIMITS.perMinute],
        ['hour',   RATE_LIMITS.perHour],
        ['day',    RATE_LIMITS.perDay]
    ];
    for (const [key, limit] of limits) {
        if (r[key].count >= limit) {
            return {
                ok: false,
                reason: labels[key],
                retryIn: Math.ceil((r[key].resetAt - now) / 1000)
            };
        }
    }
    return { ok: true };
}

function consumeRate(userId) {
    const r = loadRate(userId);
    r.minute.count++;
    r.hour.count++;
    r.day.count++;
    saveRate(userId);
}

function getRateStatus(userId) {
    const now = Date.now();
    const r = loadRate(userId);
    if (now >= r.minute.resetAt) r.minute = { count: 0, resetAt: now + 60_000 };
    if (now >= r.hour.resetAt)   r.hour   = { count: 0, resetAt: now + 3_600_000 };
    if (now >= r.day.resetAt)    r.day    = { count: 0, resetAt: now + 86_400_000 };
    return {
        minute: `${r.minute.count}/${RATE_LIMITS.perMinute}`,
        hour:   `${r.hour.count}/${RATE_LIMITS.perHour}`,
        day:    `${r.day.count}/${RATE_LIMITS.perDay}`
    };
}

// ─── Timers ────────────────────────────────
function clearReconnectTimer(userId) {
    const t = reconnectTimers.get(userId);
    if (t) { clearTimeout(t); reconnectTimers.delete(userId); }
}

function clearPairingTimer(userId) {
    const t = pairingTimers.get(userId);
    if (t) { clearTimeout(t); pairingTimers.delete(userId); }
}

// ─── Socket helpers ────────────────────────
async function closeSocket(userId) {
    const u = users.get(userId);
    if (u?.sock) {
        try { u.sock.ev.removeAllListeners(); } catch (e) {}
        try { u.sock.end(undefined); } catch (e) {}
    }
    users.delete(userId);
}

async function acquireConnectLock(userId) {
    if (connectLocks.has(userId)) return false;
    connectLocks.add(userId);
    return true;
}

const releaseConnectLock = (userId) => connectLocks.delete(userId);

// ─── External JID resolver ─────────────────
async function getTargetJid(sock, number) {
    try {
        const [res] = await sock.onWhatsApp(number + '@s.whatsapp.net');
        if (res?.lid) {
            _origLog(`  🔗 Using LID for ${number}: ${res.lid}`);
            return res.lid;
        }
        if (res?.jid) return res.jid;
    } catch (e) {
        _origErr("onWhatsApp error:", e.message);
    }
    return number + '@s.whatsapp.net';
}

async function getBaileysVersion() {
    if (CACHED_VERSION) return CACHED_VERSION;
    for (let attempt = 1; attempt <= 3; attempt++) {
        try {
            const { version, isLatest } = await fetchLatestBaileysVersion();
            CACHED_VERSION = version;
            _origLog(`📦 Baileys v${version.join('.')} (latest: ${isLatest})`);
            return version;
        } catch (e) {
            _origWarn(`⚠️ fetchVersion ${attempt}/3 failed: ${e.message}`);
            if (attempt < 3) await new Promise(r => setTimeout(r, 2000));
        }
    }
    throw new Error("Couldn't get Baileys version");
}

// ─── Message text ──────────────────────────
let MESSAGE_TEXT = "رسالة تجريبية";
try {
    MESSAGE_TEXT = fs.readFileSync(path.join(__dirname, 'message.txt'), 'utf8').trim();
    _origLog(`✅ message.txt (${MESSAGE_TEXT.length} chars)`);
} catch (e) {
    _origLog("⚠️ message.txt مش موجود");
}

// ─── Setup dirs ────────────────────────────
[SESSIONS_DIR, CONSENT_DIR, STATS_DIR, RATE_DIR].forEach(d => {
    if (!fs.existsSync(d)) fs.mkdirSync(d, { recursive: true });
});

// ─── Auto clean old sessions ───────────────
(function autoCleanSessions() {
    _origLog("🧹 Auto-clean...");
    let cleaned = 0;
    const old = ['auth_info', 'auth_info_1', 'auth_info_2', 'auth_info_3', 'auth_info_4', 'session'];
    for (const dir of old) {
        const p = path.join(__dirname, dir);
        if (fs.existsSync(p)) {
            try { fs.rmSync(p, { recursive: true, force: true }); cleaned++; } catch (e) {}
        }
    }
    _origLog(cleaned > 0 ? `✅ Cleaned ${cleaned}` : "✅ No cleaning needed");
})();

// ─── Reconnect ─────────────────────────────
async function safeReconnect(bot, userId, chatId, phoneNumber, tgUser, delayMs = RECONNECT_DELAY) {
    if (isReconnecting.has(userId)) return;
    clearReconnectTimer(userId);
    isReconnecting.add(userId);

    _origLog(`[U${userId}] ⏳ هيعيد الاتصال بعد ${delayMs / 1000} ثانية...`);

    const t = setTimeout(async () => {
        reconnectTimers.delete(userId);
        isReconnecting.delete(userId);
        try {
            await connectUser(bot, userId, chatId, phoneNumber, tgUser);
        } catch (e) {
            _origErr(`[U${userId}] reconnect:`, e.message);
        }
    }, delayMs);
    reconnectTimers.set(userId, t);
}

// ─── Split long text ───────────────────────
function splitMessage(text, maxSize) {
    let segments;
    if (typeof Intl !== 'undefined' && Intl.Segmenter) {
        const seg = new Intl.Segmenter('en', { granularity: 'grapheme' });
        segments = Array.from(seg.segment(text), s => s.segment);
    } else {
        segments = Array.from(text);
    }

    const parts = [];
    let current = '';
    let currentLen = 0;

    for (const g of segments) {
        const gLen = g.length;
        if (gLen > maxSize) {
            if (current) { parts.push(current); current = ''; currentLen = 0; }
            parts.push(g);
            continue;
        }
        if (currentLen + gLen > maxSize) {
            parts.push(current);
            current = g;
            currentLen = gLen;
        } else {
            current += g;
            currentLen += gLen;
        }
    }
    if (current) parts.push(current);
    return parts.filter(p => p.length > 0);
}

// ─── ⭐ Spintax (جديد) ─────────────────────
// يستبدل {أهلاً|مرحباً|هاي} بأي واحد منهم عشوائي
function spin(text) {
    return text.replace(/\{([^{}]+)\}/g, (_, opts) => {
        const arr = opts.split('|');
        return arr[Math.floor(Math.random() * arr.length)];
    });
}

// ─── ⭐ Jitter + Typing (جديد) ─────────────
function jitterDelay() {
    // 2000-5000ms عشوائي — أنماط غير ثابتة
    return 2000 + Math.floor(Math.random() * 3000);
}

async function sendWithTyping(sock, target, text) {
    try { await sock.sendPresenceUpdate('composing', target); } catch (e) {}
    const typingTime = 500 + Math.floor(Math.random() * 2000);
    await new Promise(r => setTimeout(r, typingTime));
    await sock.sendMessage(target, { text });
    try { await sock.sendPresenceUpdate('paused', target); } catch (e) {}
}

// ─── ⭐ sendLongMessage المعدل ─────────────
async function sendLongMessage(sock, target, text, userId = null) {
    // 1) فحص حد المعدل قبل البدء
    if (userId) {
        const check = checkRate(userId);
        if (!check.ok) {
            throw new Error(`⛔ تجاوزت الحد الأقصى (${check.reason}).\nحاول بعد ${check.retryIn} ثانية`);
        }
    }

    // 2) تطبيق spintax قبل التقسيم (عشان النص النهائي يكون متسق)
    const spunText = spin(text);
    const parts = splitMessage(spunText, CHUNK_SIZE);
    if (parts.length > MAX_CHUNKS) throw new Error(`عدد الأجزاء كبير: ${parts.length}`);

    // 3) استهلاك وحدة واحدة من الحد
    if (userId) consumeRate(userId);

    let success = 0, failed = 0;

    for (let i = 0; i < parts.length; i++) {
        try {
            await sendWithTyping(sock, target, parts[i]);
            success++;
            _origLog(`  ✅ part ${i + 1}/${parts.length}`);
            if (userId) incStat(userId, 'messages_sent');
            if (i < parts.length - 1) {
                await new Promise(r => setTimeout(r, jitterDelay()));
            }
        } catch (e) {
            failed++;
            _origErr(`  ❌ part ${i + 1}:`, e.message);
        }
    }

    const status = failed === 0 ? 'full' : success === 0 ? 'failed' : 'partial';
    return { status, success, failed, total: parts.length };
}

async function getProfilePicture(sock, number) {
    const jid = number + '@s.whatsapp.net';
    try { const url = await sock.profilePictureUrl(jid, 'image');   if (url) return url; } catch (e) {}
    try { const url = await sock.profilePictureUrl(jid, 'preview'); if (url) return url; } catch (e) {}
    return null;
}

// ─── Bot-sent IDs ──────────────────────────
function markBotSent(userId, msgId) {
    if (!msgId) return;
    if (!botSentIds.has(userId)) botSentIds.set(userId, new Set());
    const s = botSentIds.get(userId);
    s.add(msgId);
    if (s.size > 500) {
        const arr = Array.from(s);
        s.clear();
        arr.slice(-300).forEach(id => s.add(id));
    }
}

async function replyToSelf(sock, userId, text, toJid = null) {
    try {
        if (!sock?.user?.id) return;
        const target = toJid || (jidToNumber(sock.user.id) + '@s.whatsapp.net');
        const sent = await sock.sendMessage(target, { text });
        if (sent?.key?.id) markBotSent(userId, sent.key.id);
    } catch (e) { _origErr("Reply error:", e.message); }
}

// ─── Full disconnect helper ────────────────
async function disconnectUser(uid) {
    const u = users.get(uid);
    if (!u) return false;

    clearReconnectTimer(uid);
    clearPairingTimer(uid);
    isReconnecting.delete(uid);

    try { await u.sock.logout(); } catch (e) {}
    await closeSocket(uid);
    try { fs.rmSync(u.sessionName, { recursive: true, force: true }); } catch (e) {}
    try { fs.rmSync(path.join(CONSENT_DIR, `consent_${uid}.json`), { force: true }); } catch (e) {}

    // ⭐ جديد: تنظيف rate limit
    rateCache.delete(uid);
    try { fs.rmSync(path.join(RATE_DIR, `rate_${uid}.json`), { force: true }); } catch (e) {}

    botSentIds.delete(uid);

    return true;
}

// ==========================================
//   ⭐ الربط
// ==========================================
async function connectUser(bot, userId, chatId, phoneNumber, tgUser = null) {
    const tag = `[U${userId}]`;

    const locked = await acquireConnectLock(userId);
    if (!locked) { _origLog(`${tag} ⏸️ already running`); return; }

    if (tgUser) saveTgInfo(tgUser);

    try {
        clearReconnectTimer(userId);
        clearPairingTimer(userId);
        isReconnecting.delete(userId);
        await closeSocket(userId);

        const sessionName = path.join(SESSIONS_DIR, `auth_${userId}`);

        if (fs.existsSync(sessionName)) {
            try {
                const credsPath = path.join(sessionName, 'creds.json');
                if (fs.existsSync(credsPath)) {
                    const creds = JSON.parse(fs.readFileSync(credsPath, 'utf8'));
                    const sn = creds?.me?.id?.split(':')[0]?.split('@')[0] || '';
                    if (sn && sn !== phoneNumber) {
                        _origLog(`${tag} 🗑️ number changed`);
                        fs.rmSync(sessionName, { recursive: true, force: true });
                    }
                }
            } catch (e) {}
        }

        loadStats(userId);
        _origLog(`${tag} Connecting ${phoneNumber}...`);

        const { state, saveCreds } = await useMultiFileAuthState(sessionName);
        const version = await getBaileysVersion();

        const sock = makeWASocket({
            version,
            logger: pino({ level: 'silent' }),
            printQRInTerminal: false,
            auth: state,
            browser: ["Mac OS", "Chrome", "121.0.0"]
        });

        const userData = { sock, waReady: false, number: phoneNumber, chatId, sessionName, tgUser };
        users.set(userId, userData);

        sock.ev.on('creds.update', saveCreds);

        // ─── الرسائل والأوامر ───
        sock.ev.on('messages.upsert', async ({ messages, type }) => {
            if (type !== 'notify' && type !== 'append') return;
            if (!Array.isArray(messages)) return;

            for (const msg of messages) {
                try {
                    if (!msg?.message) continue;
                    if (!sock.user?.id) continue;

                    const from = msg.key.remoteJid;
                    if (!from) continue;

                    const myNumber = jidToNumber(sock.user.id);
                    const myJid = myNumber + '@s.whatsapp.net';
                    const isSavedChat = from === myJid || from === myNumber || from.endsWith('@lid');

                    const text = (msg.message.conversation
                        || msg.message.extendedTextMessage?.text
                        || msg.message.imageMessage?.caption
                        || '').trim();

                    if (!msg.key.fromMe) continue;
                    if (botSentIds.get(userId)?.has(msg.key.id)) continue;
                    if (!isSavedChat) continue;
                    if (!text) continue;

                    _origLog(`${tag} 📝 cmd: ${text}`);
                    incStat(userId, 'commands_used');

                    // ─── body ───
                    const bodyMatch = text.match(/^\.?body\s+(\d{6,15})$/i);
                    if (bodyMatch) {
                        const target = bodyMatch[1].replace(/\D/g, '');
                        await replyToSelf(sock, userId, `⏳ جاري الإرسال...`, from);
                        try {
                            const targetJid = await getTargetJid(sock, target);
                            const r = await sendLongMessage(sock, targetJid, MESSAGE_TEXT, userId);
                            incStat(userId, 'body_sent');
                            if (r.status === 'full') {
                                await replyToSelf(sock, userId, `✅ تم بنجاح\n▸ ${r.success}/${r.total}`, from);
                            } else if (r.status === 'partial') {
                                await replyToSelf(sock, userId, `⚠️ نجح جزئيًا\n▸ ${r.success}/${r.total}`, from);
                            } else {
                                await replyToSelf(sock, userId, `❌ فشل`, from);
                            }
                        } catch (e) {
                            await replyToSelf(sock, userId, `❌ ${e.message}`, from);
                        }
                        continue;
                    }

                    // ─── ss ───
                    const ssMatch = text.match(/^\.?ss\s+(\d{6,15})$/i);
                    if (ssMatch) {
                        const target = ssMatch[1].replace(/\D/g, '');
                        await replyToSelf(sock, userId, `🔍 جلب صورة ${target}...`, from);
                        try {
                            const url = await getProfilePicture(sock, target);
                            if (url) {
                                const r = await sock.sendMessage(from, { image: { url }, caption: `📸 صورة ${target}` });
                                if (r?.key?.id) markBotSent(userId, r.key.id);
                            } else {
                                await replyToSelf(sock, userId, `❌ ${target} بدون صورة`, from);
                            }
                        } catch (e) {
                            await replyToSelf(sock, userId, `⚠️ ${e.message}`, from);
                        }
                        continue;
                    }

                } catch (msgErr) {
                    _origErr(`${tag} msg error:`, msgErr.message);
                }
            }
        });

        // ─── Connection updates ───
        sock.ev.on('connection.update', async ({ connection, lastDisconnect }) => {
            try {
                if (connection === 'close') {
                    const code = lastDisconnect?.error?.output?.statusCode;
                    userData.waReady = false;
                    _origLog(`${tag} Closed. Code: ${code}`);

                    if (code === DisconnectReason.loggedOut || code === 401) {
                        bot.sendMessage(chatId, "⛔ تم تسجيل الخروج").catch(() => {});
                        try { fs.rmSync(sessionName, { recursive: true, force: true }); } catch (e) {}
                        users.delete(userId);
                        return;
                    }

                    if (code === 515 || code === DisconnectReason.restartRequired) {
                        safeReconnect(bot, userId, chatId, phoneNumber, tgUser, 10000);
                        return;
                    }

                    safeReconnect(bot, userId, chatId, phoneNumber, tgUser, RECONNECT_DELAY);

                } else if (connection === 'connecting') {
                    _origLog(`${tag} Connecting...`);

                } else if (connection === 'open') {
                    userData.waReady = true;
                    _origLog(`${tag} ✅ Connected (${phoneNumber})`);

                    const s = loadStats(userId);
                    s.login_count = (s.login_count || 0) + 1;
                    userStats.set(userId, s);
                    saveStats(userId);

                    bot.sendMessage(chatId,
                        `✅ *تم الاتصال*\n\n▸ الرقم: \`${phoneNumber}\``,
                        { parse_mode: 'Markdown' }
                    ).catch(() => {});
                }
            } catch (e) {
                _origErr(`${tag} conn.update:`, e.message);
            }
        });

        // ─── Pairing code ───
        if (!sock.authState.creds.registered) {
            const pt = setTimeout(async () => {
                pairingTimers.delete(userId);
                const current = users.get(userId);
                if (!current || current.sock !== sock) return;
                try {
                    const code = await sock.requestPairingCode(phoneNumber);
                    const formatted = code?.match(/.{1,4}/g)?.join("-") || code;
                    _origLog(`${tag} 📱 Pairing: ${formatted}`);
                    bot.sendMessage(chatId,
                        `📱 *رمز الاقتران:*\n\n\`${formatted}\`\n\n` +
                        `افتح واتساب → الأجهزة المرتبطة → ربط جهاز`,
                        { parse_mode: 'Markdown' }
                    ).catch(() => {});
                } catch (e) {
                    _origErr(`${tag} pairing:`, e.message);
                }
            }, 6000);
            pairingTimers.set(userId, pt);
        }

    } finally {
        releaseConnectLock(userId);
    }
}

// ==========================================
//   📱 Telegram Bot
// ==========================================
const bot = new TelegramBot(TELEGRAM_TOKEN, { polling: true });
_origLog("📱 Telegram Bot Started");
_origLog(`👑 Admin: ${ADMIN_ID}`);

bot.on('polling_error', (err) => _origErr("TG:", err.message));

const isAdmin = (uid) => uid === ADMIN_ID;
const safeSend = (chatId, text, opts = {}) => bot.sendMessage(chatId, text, opts).catch(() => {});

// ─── Menus ─────────────────────────────────
function sendUserMenu(msg) {
    const userId = msg.from.id;
    const user = users.get(userId);
    const conn = user && user.waReady;

    const welcome =
        `🌟 مرحباً بك في ${BOT_NAME}\n\n` +
        `━━━━━━━━━━━━━━━━━━\n` +
        `📊 حالة الاتصال: ${conn ? '✅ متصل' : '❌ غير متصل'}\n` +
        (conn ? `📱 الرقم: ${user.number}\n` : '') +
        `━━━━━━━━━━━━━━━━━━\n\n` +
        `🎯 المميزات:\n` +
        `⚡ إرسال رسائل بدون حدود\n` +
        `📸 سحب صور البروفايل\n\n` +
        `━━━━━━━━━━━━━━━━━━\n` +
        `📞 للتواصل: @${ADMIN_USERNAME_DISPLAY}\n` +
        `━━━━━━━━━━━━━━━━━━\n\n` +
        `👇 اختر الخدمة:`;

    const keyboard = {
        inline_keyboard: [
            [{ text: "🔗 ربط رقم واتساب", callback_data: "menu_connect" }],
            [{ text: "📊 حالة الاتصال",    callback_data: "menu_status" }],
            [{ text: "❌ فصل الرقم",       callback_data: "menu_disconnect" }],
            [{ text: "⚡ الأوامر المتاحة", callback_data: "menu_commands" }],
            [{ text: "📞 تواصل مع المالك", url: `https://t.me/${ADMIN_USERNAME}` }]
        ]
    };

    bot.sendPhoto(msg.chat.id, START_IMAGE_URL, { caption: welcome, reply_markup: keyboard })
        .catch((err) => {
            _origErr("start image failed:", err.message);
            bot.sendMessage(msg.chat.id, welcome, { reply_markup: keyboard }).catch(() => {});
        });
}

function sendAdminPanel(chatId) {
    if (users.size === 0) {
        return bot.sendMessage(chatId,
            `👑 *لوحة تحكم الأدمن*\n\n` +
            `📭 مفيش أرقام متصلة حالياً\n\n` +
            `💡 للربط: /connect`,
            {
                parse_mode: 'Markdown',
                reply_markup: {
                    inline_keyboard: [
                        [{ text: "🔗 ربط رقم", callback_data: "menu_connect" }],
                        [{ text: "👤 وضع المستخدم", callback_data: "mode_user" }]
                    ]
                }
            }
        ).catch(() => {});
    }

    let text = `👑 *لوحة تحكم الأدمن*\n\n`;
    text += `━━━━━━━━━━━━━━━━━━\n`;
    text += `📊 *الأرقام المتصلة:* ${users.size}\n`;
    text += `━━━━━━━━━━━━━━━━━━\n\n`;
    text += `📋 *اختر رقم:*\n\n`;

    const buttons = [];
    let n = 1;

    for (const [uid, u] of users) {
        const status = u.waReady ? '✅' : '⏳';
        const tgName = userTgInfo.get(uid)?.first_name || `ID:${uid}`;

        text += `${n}. ${status} \`${u.number}\` — ${tgName}\n\n`;
        buttons.push([{
            text: `${status} ${u.number} — ${tgName}`,
            callback_data: `show_${uid}`
        }]);
        n++;
    }

    buttons.push([
        { text: "🔄 تحديث",        callback_data: "admin_refresh" },
        { text: "👤 وضع المستخدم", callback_data: "mode_user" }
    ]);

    bot.sendMessage(chatId, text, {
        parse_mode: 'Markdown',
        reply_markup: { inline_keyboard: buttons }
    }).catch(() => {});
}

// ─── /start ────────────────────────────────
bot.onText(/\/start/, (msg) => {
    const userId = msg.from.id;
    saveTgInfo(msg.from);

    if (userId === ADMIN_ID) {
        const keyboard = {
            inline_keyboard: [
                [{ text: "🔑 دخول كأدمن", callback_data: "mode_admin" }],
                [{ text: "👤 دخول كمستخدم", callback_data: "mode_user" }]
            ]
        };
        return bot.sendPhoto(msg.chat.id, START_IMAGE_URL, {
            caption: `👑 *أهلاً يا مالك البوت*\n\n` +
                     `🎯 *اختر وضع الدخول:*\n\n` +
                     `🔑 *كأدمن:*\n` +
                     `   ▸ لوحة تحكم كاملة\n` +
                     `   ▸ إدارة كل المستخدمين\n\n` +
                     `👤 *كمستخدم:*\n` +
                     `   ▸ تجربة البوت عادي\n` +
                     `   ▸ زي أي مستخدم`,
            parse_mode: 'Markdown',
            reply_markup: keyboard
        }).catch((err) => {
            _origErr("start image failed:", err.message);
            bot.sendMessage(msg.chat.id, `👑 أهلاً يا مالك البوت\n\nاختر وضع الدخول:`, {
                reply_markup: keyboard
            }).catch(() => {});
        });
    }

    sendUserMenu(msg);
});

// ─── Callbacks ─────────────────────────────
bot.on('callback_query', async (query) => {
    const chatId = query.message.chat.id;
    const userId = query.from.id;
    const data   = query.data;

    await bot.answerCallbackQuery(query.id).catch(() => {});

    if (data === "mode_admin") {
        if (!isAdmin(userId)) return;
        return sendAdminPanel(chatId);
    }

    if (data === "mode_user") {
        return sendUserMenu(query.message);
    }

    if (data === "admin_refresh") {
        if (!isAdmin(userId)) return;
        return sendAdminPanel(chatId);
    }

    if (data === "back_admin") {
        if (!isAdmin(userId)) return;
        return sendAdminPanel(chatId);
    }

    if (data.startsWith('show_')) {
        if (!isAdmin(userId)) return;

        const uid = parseInt(data.replace('show_', ''));
        const u   = users.get(uid);
        const tgInfo = userTgInfo.get(uid);

        let consent = null;
        try {
            const cp = path.join(CONSENT_DIR, `consent_${uid}.json`);
            if (fs.existsSync(cp)) consent = JSON.parse(fs.readFileSync(cp, 'utf8'));
        } catch (e) {}

        const stats = loadStats(uid);

        let text = `👤 *معلومات المستخدم*\n\n`;
        text += `━━━━━━━━━━━━━━━━━━\n`;
        text += `📱 *تيليجرام:*\n`;
        text += `🆔 \`${uid}\`\n`;
        if (tgInfo?.first_name)    text += `👤 ${tgInfo.first_name}\n`;
        if (tgInfo?.last_name)     text += `👤 ${tgInfo.last_name}\n`;
        if (tgInfo?.username)      text += `🔗 @${tgInfo.username}\n`;
        if (tgInfo?.language_code) text += `🌐 \`${tgInfo.language_code}\`\n`;
        if (tgInfo?.is_premium)    text += `💎 بريميوم ✅\n`;

        text += `\n📞 *واتساب:*\n`;
        if (u) {
            text += `▸ \`${u.number}\`\n`;
            text += `▸ ${u.waReady ? '✅ متصل' : '⏳ جاري'}\n`;
        } else {
            text += `▸ ❌ غير متصل حالياً\n`;
        }

        if (consent?.agreedAt) {
            text += `\n✅ *الموافقة:*\n`;
            text += `▸ ${new Date(consent.agreedAt).toLocaleString('ar-EG')}\n`;
        }

        text += `\n📊 *إحصائيات:*\n`;
        text += `▸ رسائل: \`${stats.messages_sent || 0}\`\n`;
        text += `▸ body: \`${stats.body_sent || 0}\`\n`;
        text += `▸ أوامر: \`${stats.commands_used || 0}\`\n`;
        text += `▸ دخول: \`${stats.login_count || 0}\`\n`;
        text += `\n━━━━━━━━━━━━━━━━━━`;

        const kb = {
            inline_keyboard: [
                [{ text: "❌ فصل الرقم", callback_data: `user_disconnect_${uid}` }],
                [{ text: "🔙 رجوع",     callback_data: "mode_admin" }]
            ]
        };

        return bot.sendMessage(chatId, text, { parse_mode: 'Markdown', reply_markup: kb })
            .catch(() => {
                bot.sendMessage(chatId, text.replace(/\*/g, '').replace(/`/g, ''), { reply_markup: kb }).catch(() => {});
            });
    }

    if (data.startsWith('user_disconnect_')) {
        if (!isAdmin(userId)) return;
        const uid = parseInt(data.replace('user_disconnect_', ''));
        const u = users.get(uid);
        if (!u) return safeSend(chatId, "❌ المستخدم مش متصل");

        await disconnectUser(uid);
        safeSend(chatId, `✅ تم فصل الرقم \`${u.number}\``, { parse_mode: 'Markdown' });
        setTimeout(() => sendAdminPanel(chatId), 1500);
        return;
    }

    const user = users.get(userId);

    if (data === "menu_connect") {
        waitingForNumber.add(`num_${userId}`);
        return safeSend(chatId, `📱 اكتب رقمك\n▸ دولي\n▸ بدون +`);
    }

    if (data === "menu_status") {
        if (!user) return safeSend(chatId, "❌ غير متصل");
        const rate = getRateStatus(userId);   // ⭐ جديد
        return safeSend(chatId,
            `📊 حالتك الحالية\n\n` +
            `▸ الرقم: ${user.number}\n` +
            `▸ الحالة: ${user.waReady ? '✅ متصل' : '⏳'}\n\n` +
            `📈 استهلاكك الحالي:\n` +
            `▸ الدقيقة: ${rate.minute}\n` +
            `▸ الساعة: ${rate.hour}\n` +
            `▸ اليوم: ${rate.day}`
        );
    }

    if (data === "menu_disconnect") {
        if (!user) return safeSend(chatId, "❌ مفيش اتصال");
        await disconnectUser(userId);
        return safeSend(chatId, "✅ تم الفصل");
    }

    if (data === "menu_commands") {
        return safeSend(chatId,
            `⚡ الأوامر\n\n` +
            `📤 من واتساب:\n` +
            `▸ body رقم — نصية\n` +
            `▸ ss رقم — صورة بروفايل\n\n` +
            `📱 من تليجرام:\n` +
            `▸ /connect\n▸ /status\n▸ /disconnect`
        );
    }
});

// ─── Commands ──────────────────────────────
bot.onText(/\/admin/, (msg) => {
    if (!isAdmin(msg.from.id)) return safeSend(msg.chat.id, "❌ للمالك بس");
    sendAdminPanel(msg.chat.id);
});

bot.onText(/\/id/, (msg) => safeSend(msg.chat.id, `🆔 ${msg.from.id}`));

bot.onText(/\/connect/, (msg) => {
    saveTgInfo(msg.from);
    waitingForNumber.add(`num_${msg.from.id}`);
    safeSend(msg.chat.id, `📱 اكتب رقمك\n▸ دولي\n▸ بدون +`);
});

bot.onText(/\/cancel/, (msg) => {
    waitingForNumber.delete(`num_${msg.from.id}`);
    safeSend(msg.chat.id, "✅ تم الإلغاء");
});

bot.onText(/\/disconnect/, async (msg) => {
    const uid = msg.from.id;
    if (!users.has(uid)) return safeSend(msg.chat.id, "❌ مفيش اتصال");
    await disconnectUser(uid);
    safeSend(msg.chat.id, "✅ تم الفصل");
});

bot.onText(/\/status/, (msg) => {
    const user = users.get(msg.from.id);
    if (!user) return safeSend(msg.chat.id, "❌ غير متصل");
    const rate = getRateStatus(msg.from.id);   // ⭐ جديد
    safeSend(msg.chat.id,
        `📊 الحالة\n▸ الرقم: ${user.number}\n` +
        `▸ ${user.waReady ? '✅ متصل' : '⏳'}\n\n` +
        `📈 الاستهلاك:\n` +
        `▸ دقيقة: ${rate.minute}\n` +
        `▸ ساعة: ${rate.hour}\n` +
        `▸ يوم: ${rate.day}`
    );
});

// ─── رقم المستخدم الجاي ───
bot.on('message', async (msg) => {
    const uid = msg.from.id;
    const text = (msg.text || '').trim();
    if (!text) return;

    saveTgInfo(msg.from);

    if (waitingForNumber.has(`num_${uid}`)) {
        const cleaned = text.replace(/\D/g, '');
        if (cleaned.length < 10 || cleaned.length > 15) {
            return safeSend(msg.chat.id, "⚠️ رقم غير صحيح");
        }
        waitingForNumber.delete(`num_${uid}`);
        saveConsent(uid, msg.from, cleaned);
        safeSend(msg.chat.id, `⏳ جاري الاتصال بـ ${cleaned}...`);
        try {
            await connectUser(bot, uid, msg.chat.id, cleaned, msg.from);
        } catch (e) {
            safeSend(msg.chat.id, `❌ ${e.message}`);
        }
    }
});

// ─── Graceful shutdown ─────────────────────
let isShuttingDown = false;
async function gracefulShutdown(signal) {
    if (isShuttingDown) return;
    isShuttingDown = true;
    _origLog(`\n⚠️ ${signal}`);

    for (const [, t] of reconnectTimers) clearTimeout(t);
    for (const [, t] of pairingTimers) clearTimeout(t);
    reconnectTimers.clear();
    pairingTimers.clear();

    for (const [uid] of userStats) saveStats(uid);
    for (const [uid] of rateCache) saveRate(uid);   // ⭐ جديد
    for (const [, u] of users) { try { u.sock?.end?.(undefined); } catch (e) {} }
    try { bot.stopPolling(); } catch (e) {}

    await new Promise(r => setTimeout(r, 1500));
    process.exit(0);
}

process.on('SIGINT',  () => gracefulShutdown('SIGINT'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));

const FATAL_CODES = ['MODULE_NOT_FOUND', 'ERR_INVALID_ARG_TYPE'];
process.on('uncaughtException', (err) => {
    _origErr('⚠️ Uncaught:', err.message);
    if (FATAL_CODES.includes(err.code)) {
        _origErr('❌ خطأ حرج');
        gracefulShutdown('FATAL');
    }
});

process.on('unhandledRejection', (err) => {
    _origErr('⚠️ Unhandled:', err?.message || err);
});
