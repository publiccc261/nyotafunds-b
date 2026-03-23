// server.js - NYOTA FUND KENYA Payment Server
const express = require('express');
const cors = require('cors');
const TelegramBot = require('node-telegram-bot-api');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 3001;

app.use(cors());
app.use(express.json());

// ============================================
// CONFIGURATION
// ============================================
const CONFIG = {
  CACHE_DURATION:       5000,
  REQUEST_TIMEOUT:      5 * 60 * 1000,   // 5 minutes
  CLEANUP_INTERVAL:     60000,
  MAX_USERS:            parseInt(process.env.MAX_USERS) || 1,
  MAX_NOTIFICATION_SIZE:4096,
  BOT_STARTUP_DELAY:    3000,
  POLLING_TIMEOUT:      30,
  MAX_BOT_RESTART_ATTEMPTS: 5,
  MAX_CONCURRENT_REQUESTS:  5,
};

// ============================================
// REQUEST QUEUE
// ============================================
class RequestQueue {
  constructor(maxConcurrent = 5) {
    this.queue = [];
    this.running = 0;
    this.maxConcurrent = maxConcurrent;
  }
  async add(fn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ fn, resolve, reject });
      this.process();
    });
  }
  async process() {
    if (this.running >= this.maxConcurrent || this.queue.length === 0) return;
    this.running++;
    const { fn, resolve, reject } = this.queue.shift();
    try   { resolve(await fn()); }
    catch (e) { reject(e); }
    finally { this.running--; this.process(); }
  }
}
const requestQueue = new RequestQueue(CONFIG.MAX_CONCURRENT_REQUESTS);

// ============================================
// UTILITIES
// ============================================
const logger = {
  info:  (msg, ...a) => console.log (`[INFO]  ${new Date().toISOString()} - ${msg}`, ...a),
  error: (msg, ...a) => console.error(`[ERROR] ${new Date().toISOString()} - ${msg}`, ...a),
  warn:  (msg, ...a) => console.warn (`[WARN]  ${new Date().toISOString()} - ${msg}`, ...a),
  debug: (msg, ...a) => process.env.DEBUG && console.log(`[DEBUG] ${new Date().toISOString()} - ${msg}`, ...a),
};

const sanitizeInput = (input) => {
  if (typeof input !== 'string') return String(input);
  return input.replace(/[<>]/g, '').trim();
};

const truncateMessage = (msg, max = CONFIG.MAX_NOTIFICATION_SIZE) =>
  msg.length <= max ? msg : msg.substring(0, max - 3) + '...';

const fmtKes = (n) => 'KES ' + Number(n).toLocaleString('en-KE');

// ============================================
// DUPLICATE REQUEST DETECTION
// ============================================
const isDuplicate = (user, key) => {
  if (user.processedRequests.has(key)) {
    const ts = user.processedRequests.get(key);
    if (Date.now() - ts < CONFIG.CACHE_DURATION) return true;
  }
  user.processedRequests.set(key, Date.now());
  if (user.processedRequests.size > 1000) {
    const cutoff = Date.now() - CONFIG.CACHE_DURATION;
    for (const [k, v] of user.processedRequests.entries()) {
      if (v < cutoff) user.processedRequests.delete(k);
    }
  }
  return false;
};

// ============================================
// BOT MANAGER
// ============================================
class BotManager {
  constructor(user, linkInsert) {
    this.user               = user;
    this.linkInsert         = linkInsert;
    this.bot                = null;
    this.isPolling          = false;
    this.isInitializing     = false;
    this.initializationPromise = null;
    this.restartAttempts    = 0;
    this.pollingErrorCount  = 0;
    this.restartScheduled   = false;
  }

  async initialize() {
    if (this.isInitializing) return this.initializationPromise;
    this.isInitializing        = true;
    this.initializationPromise = this._doInitialize();
    try   { await this.initializationPromise; return true; }
    finally { this.isInitializing = false; this.initializationPromise = null; }
  }

  async _doInitialize() {
    try {
      await this.cleanup();
      await new Promise(r => setTimeout(r, 1000));

      this.bot = new TelegramBot(this.user.botToken, {
        polling: { interval: 2000, autoStart: false, params: { timeout: CONFIG.POLLING_TIMEOUT } },
        filepath: false,
      });

      this._setupErrorHandlers();
      this._setupCommands();

      await this.bot.startPolling();
      this.isPolling = true;

      const me = await this.bot.getMe();
      logger.info(`${this.user.name}: Bot verified - @${me.username}`);

      this.user.isHealthy          = true;
      this.user.bot                = this.bot;
      this.restartAttempts         = 0;
      this.pollingErrorCount       = 0;
      this.restartScheduled        = false;

      logger.info(`✅ ${this.user.name}: Bot initialized`);
    } catch (e) {
      logger.error(`❌ ${this.user.name}: Init failed:`, e.message);
      this.user.isHealthy = false;
      await this.cleanup();
      throw e;
    }
  }

  async cleanup() {
    if (!this.bot) return;
    try {
      this.bot.removeAllListeners();
      if (this.isPolling) {
        await this.bot.stopPolling({ cancel: true }).catch(() => {});
      }
    } catch (e) { logger.debug(`${this.user.name}: cleanup error:`, e.message); }
    finally { this.isPolling = false; this.bot = null; this.user.bot = null; }
  }

  _setupErrorHandlers() {
    this.bot.on('polling_error', (e) => {
      this.pollingErrorCount++;
      if (['ECONNRESET','ETIMEDOUT','ENOTFOUND'].includes(e.code)) return;
      logger.error(`${this.user.name}: polling error:`, e.message);
      if (e.code === 'EFATAL') this._scheduleRestart(5000);
      else if (e.code === 'ETELEGRAM') {
        if (e.response?.statusCode === 401) { this.user.isHealthy = false; this.cleanup(); }
        else if (e.response?.statusCode === 409 && !this.restartScheduled) this._scheduleRestart(10000);
      }
    });
    this.bot.on('error', (e) => { if (!e.message?.includes('polling')) logger.error(`${this.user.name}:`, e.message); });
  }

  _scheduleRestart(delay = 10000) {
    if (this.restartAttempts >= CONFIG.MAX_BOT_RESTART_ATTEMPTS) { this.user.isHealthy = false; return; }
    if (this.isInitializing || this.restartScheduled) return;
    this.restartAttempts++;
    this.restartScheduled = true;
    logger.info(`${this.user.name}: restarting in ${delay / 1000}s (attempt ${this.restartAttempts})`);
    setTimeout(async () => {
      this.restartScheduled = false;
      try { await this.initialize(); } catch (e) { logger.error(`${this.user.name}: restart failed:`, e.message); }
    }, delay);
  }

  _setupCommands() {
    this.bot.onText(/\/start/, async (msg) => {
      try {
        await this.bot.sendMessage(msg.chat.id,
          `🌟 <b>NYOTA FUND KENYA - ${sanitizeInput(this.user.name)}</b>\n\n` +
          `<b>Chat ID:</b> <code>${msg.chat.id}</code>\n\n` +
          `Add to .env:\n<code>TELEGRAM_CHAT_ID_${this.user.id}=${msg.chat.id}</code>`,
          { parse_mode: 'HTML' });
      } catch (e) { logger.error('/start:', e.message); }
    });

    this.bot.onText(/\/status/, async (msg) => {
      try {
        await this.bot.sendMessage(msg.chat.id,
          `✅ <b>NYOTA - ${sanitizeInput(this.user.name)}</b>\n\n` +
          `📊 Pending payments: ${this.user.paymentRequests.size}\n` +
          `🔄 Restart attempts: ${this.restartAttempts}\n` +
          `${this.user.lastError ? `⚠️ Last error: ${sanitizeInput(this.user.lastError)}` : '✅ No errors'}`,
          { parse_mode: 'HTML' });
      } catch (e) { logger.error('/status:', e.message); }
    });

    this.bot.on('callback_query', async (query) => {
      try   { await handleCallbackQuery(this.user, query); }
      catch (e) {
        logger.error(`${this.user.name}: callback error:`, e.message);
        try { await this.bot.answerCallbackQuery(query.id, { text: '❌ Error', show_alert: true }); } catch (_) {}
      }
    });
  }

  isHealthy() { return this.isPolling && this.user.isHealthy && !this.isInitializing; }
}

// ============================================
// LOAD USERS
// ============================================
const users = new Map();

(function loadUsers() {
  let ok = 0;
  for (let i = 1; i <= CONFIG.MAX_USERS; i++) {
    const link   = process.env[`USER_LINK_INSERT_${i}`];
    const token  = process.env[`TELEGRAM_BOT_TOKEN_${i}`];
    const chatId = process.env[`TELEGRAM_CHAT_ID_${i}`];
    const name   = process.env[`USER_NAME_${i}`] || `User ${i}`;
    if (!link || !token || !chatId) continue;
    if (!/^[a-zA-Z0-9_-]+$/.test(link))     { logger.warn(`User ${i}: bad link`);   continue; }
    if (!/^\d+:[A-Za-z0-9_-]+$/.test(token)) { logger.warn(`User ${i}: bad token`);  continue; }
    if (!/^-?\d+$/.test(chatId))              { logger.warn(`User ${i}: bad chatId`); continue; }
    if (users.has(link))                      { logger.warn(`Dup link: ${link}`);     continue; }

    const user = {
      id: i, name: sanitizeInput(name), linkInsert: link, botToken: token, chatId,
      bot: null, isHealthy: false, lastError: null, errorCount: 0,
      paymentRequests: new Map(),   // requestId → { phone, amount, fee, status, ts }
      processedRequests: new Map(),
    };
    user.botManager = new BotManager(user, link);
    users.set(link, user);
    ok++;
    logger.info(`Loaded user ${i}: ${sanitizeInput(name)} → /api/${link}/*`);
  }
  logger.info(`Users loaded: ${ok}/${CONFIG.MAX_USERS}`);
})();

// ============================================
// STAGGERED BOT INIT
// ============================================
(async () => {
  const arr = [...users.values()];
  for (let i = 0; i < arr.length; i++) {
    try { await arr[i].botManager.initialize(); }
    catch (e) { logger.error(`Failed to init ${arr[i].name}:`, e.message); }
    if (i < arr.length - 1) await new Promise(r => setTimeout(r, CONFIG.BOT_STARTUP_DELAY));
  }
  logger.info(`All bots ready. Healthy: ${arr.filter(u => u.isHealthy).length}/${arr.length}`);
})();

// ============================================
// SEND TELEGRAM MESSAGE
// ============================================
const sendTelegramMessage = async (user, message, options = {}) => {
  return requestQueue.add(async () => {
    try {
      if (!user.bot || !user.botManager?.isHealthy())
        return { success: false, error: 'Bot not ready' };
      await user.bot.sendMessage(user.chatId, truncateMessage(message), { parse_mode: 'HTML', ...options });
      user.errorCount = Math.max(0, user.errorCount - 1);
      return { success: true };
    } catch (e) {
      user.errorCount++;
      user.lastError = e.message;
      logger.error(`[${user.name}] sendMessage:`, e.message);
      if (e.response?.statusCode === 401) { user.isHealthy = false; return { success: false, error: 'Auth failed' }; }
      if (e.response?.statusCode === 429) return { success: false, error: 'Rate limited' };
      return { success: false, error: e.message };
    }
  });
};

// ============================================
// CALLBACK HANDLER
// ============================================
async function handleCallbackQuery(user, query) {
  const msg     = query.message;
  const data    = query.data;
  const chatId  = msg.chat.id;
  const msgId   = msg.message_id;

  const ack = async (text, alert = false) => {
    try { await user.bot.answerCallbackQuery(query.id, { text, show_alert: alert }); }
    catch (e) { logger.debug('ack error:', e.message); }
  };

  const edit = async (text) => {
    try {
      await user.bot.editMessageText(text, {
        chat_id: chatId, message_id: msgId,
        parse_mode: 'HTML', reply_markup: { inline_keyboard: [] },
      });
    } catch (e) {
      if (!e.message?.includes('not modified')) logger.error('edit error:', e.message);
    }
  };

  await ack('⏳ Processing...');

  // callback_data format: nyota|action|requestId
  const parts = data.split('|');
  if (parts.length !== 3 || parts[0] !== 'nyota') {
    await ack('❌ Invalid data', true); return;
  }

  const [, action, reqId] = parts;
  const rec = user.paymentRequests.get(reqId);

  if (!rec) { await edit('❌ <b>REQUEST NOT FOUND</b>\n\nExpired or invalid.'); await ack('❌ Not found', true); return; }
  if (rec.status !== 'pending') { await ack(`⚠️ Already: ${rec.status}`); return; }

  if (Date.now() - rec.ts > CONFIG.REQUEST_TIMEOUT) {
    rec.status = 'expired';
    await edit(`⏰ <b>EXPIRED</b>\n\n📞 <code>${sanitizeInput(rec.phone)}</code>\n💵 ${fmtKes(rec.amount)}\n🧾 ${fmtKes(rec.fee)}`);
    await ack('⏰ Expired', true); return;
  }

  const time = new Date().toLocaleString();

  if (action === 'successful') {
    rec.status = 'successful';
    await edit(
      `✅ <b>PAYMENT CONFIRMED</b>\n\n` +
      `📞 <b>Phone:</b>    <code>${sanitizeInput(rec.phone)}</code>\n` +
      `💵 <b>Fund:</b>     ${fmtKes(rec.amount)}\n` +
      `🧾 <b>Fee paid:</b> ${fmtKes(rec.fee)}\n` +
      `⏰ <b>Time:</b>     ${time}`
    );
    await ack('✅ Payment confirmed!');
    logger.info(`[${user.name}] SUCCESSFUL: ${rec.phone} / ${fmtKes(rec.fee)}`);

  } else if (action === 'cancelled') {
    rec.status = 'cancelled';
    await edit(
      `🚫 <b>PAYMENT CANCELLED</b>\n\n` +
      `📞 <b>Phone:</b> <code>${sanitizeInput(rec.phone)}</code>\n` +
      `💵 <b>Fund:</b>  ${fmtKes(rec.amount)}\n` +
      `🧾 <b>Fee:</b>   ${fmtKes(rec.fee)}\n` +
      `💡 User cancelled or failed to enter PIN\n` +
      `⏰ <b>Time:</b>  ${time}`
    );
    await ack('🚫 Marked as cancelled');
    logger.info(`[${user.name}] CANCELLED: ${rec.phone}`);

  } else if (action === 'invalid') {
    rec.status = 'invalid';
    await edit(
      `❌ <b>INVALID NUMBER</b>\n\n` +
      `📞 <b>Phone:</b> <code>${sanitizeInput(rec.phone)}</code>\n` +
      `💵 <b>Fund:</b>  ${fmtKes(rec.amount)}\n` +
      `🧾 <b>Fee:</b>   ${fmtKes(rec.fee)}\n` +
      `💡 Not a valid M-Pesa account\n` +
      `⏰ <b>Time:</b>  ${time}`
    );
    await ack('❌ Marked as invalid number');
    logger.info(`[${user.name}] INVALID: ${rec.phone}`);

  } else {
    await ack(`❓ Unknown action: ${action}`, true);
  }
}

// ============================================
// AUTO-CLEANUP
// ============================================
setInterval(() => {
  const now     = Date.now();
  const timeout = now - CONFIG.REQUEST_TIMEOUT;
  const purge   = now - 10 * 60 * 1000;

  users.forEach((user) => {
    for (const [k, v] of user.paymentRequests.entries()) {
      if (v.status === 'pending' && v.ts < timeout) v.status = 'expired';
      if (v.ts < purge) user.paymentRequests.delete(k);
    }
  });
}, CONFIG.CLEANUP_INTERVAL);

// ============================================
// HEALTH
// ============================================
app.get('/api/health', (req, res) => {
  const list = [...users.values()].map(u => ({
    name: u.name, link: u.linkInsert, healthy: u.isHealthy,
    pending: [...u.paymentRequests.values()].filter(r => r.status === 'pending').length,
    total:   u.paymentRequests.size,
    lastError: u.lastError,
  }));
  res.json({ status: list.some(u => u.healthy) ? 'ok' : 'degraded', users: list, ts: new Date().toISOString() });
});

// ============================================
// DYNAMIC ROUTES
// ============================================
users.forEach((user, link) => {
  const R = `/api/${link}`;

  // POST /api/:link/payment-request
  app.post(`${R}/payment-request`, async (req, res) => {
    try {
      if (!user.bot || !user.isHealthy)
        return res.status(503).json({ success: false, message: 'Bot not ready' });

      const { phone, amount, fee } = req.body;
      if (!phone || !amount || !fee)
        return res.status(400).json({ success: false, message: 'phone, amount and fee required' });

      const safePhone  = sanitizeInput(String(phone));
      const safeAmount = Number(amount);
      const safeFee    = Number(fee);

      if (safePhone.length < 10)
        return res.status(400).json({ success: false, message: 'Invalid phone number' });
      if (isNaN(safeAmount) || isNaN(safeFee))
        return res.status(400).json({ success: false, message: 'Invalid amount or fee' });

      // Generate short unique ID
      const reqId = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`.toUpperCase();

      if (isDuplicate(user, `pay-${safePhone}-${safeFee}`))
        return res.json({ success: true, requestId: reqId, message: 'Duplicate' });

      user.paymentRequests.set(reqId, {
        phone: safePhone, amount: safeAmount, fee: safeFee,
        status: 'pending', ts: Date.now(),
      });

      const message =
        `🌟 <b>NYOTA FUND — NEW PAYMENT REQUEST</b>\n\n` +
        `📞 <b>M-Pesa Phone:</b>   <code>${safePhone}</code>\n` +
        `💵 <b>Fund Amount:</b>    ${fmtKes(safeAmount)}\n` +
        `🧾 <b>Processing Fee:</b> ${fmtKes(safeFee)}\n` +
        `🪪 <b>Request ID:</b>     <code>${reqId}</code>\n` +
        `⏰ <b>Time:</b>           ${new Date().toLocaleString()}\n\n` +
        `━━━━━━━━━━━━━━━━━━━\n⏱️ Expires in 5 minutes`;

      const keyboard = {
        inline_keyboard: [
          [{ text: '✅  SUCCESSFUL',     callback_data: `nyota|successful|${reqId}` }],
          [{ text: '🚫  CANCELLED',      callback_data: `nyota|cancelled|${reqId}`  }],
          [{ text: '❌  INVALID NUMBER', callback_data: `nyota|invalid|${reqId}`    }],
        ],
      };

      const result = await sendTelegramMessage(user, message, { reply_markup: keyboard });

      if (!result.success) {
        user.paymentRequests.delete(reqId);
        return res.status(500).json({ success: false, message: 'Failed to notify admin', error: result.error });
      }

      res.json({ success: true, requestId: reqId, message: 'Payment request sent' });

    } catch (e) {
      logger.error(`payment-request [${user.name}]:`, e.message);
      res.status(500).json({ success: false, error: 'Internal server error' });
    }
  });

  // GET /api/:link/payment-status/:requestId  (polling fallback)
  app.get(`${R}/payment-status/:requestId`, (req, res) => {
    const rec = user.paymentRequests.get(req.params.requestId);
    if (!rec) return res.status(404).json({ success: false, message: 'Not found' });
    res.json({ success: true, status: rec.status, phone: rec.phone, amount: rec.amount, fee: rec.fee });
  });
});

// ============================================
// 404 + ERROR
// ============================================
app.use((req, res) => res.status(404).json({ success: false, message: 'Not found', path: req.path }));
app.use((err, req, res, _next) => {
  logger.error('Express error:', err.message);
  res.status(500).json({ success: false, error: 'Internal server error' });
});

// ============================================
// START
// ============================================
const server = app.listen(PORT, () => {
  console.log('\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━');
  console.log(`🌟  NYOTA FUND KENYA — Payment Server`);
  console.log(`🚀  Port: ${PORT}`);
  console.log(`👥  Users: ${users.size}/${CONFIG.MAX_USERS}`);
  users.forEach((u) => console.log(`   ⏳ ${u.name}: /api/${u.linkInsert}/*`));
  console.log('━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n');
});

// ============================================
// GRACEFUL SHUTDOWN
// ============================================
const shutdown = async (sig) => {
  logger.info(`${sig} - shutting down`);
  server.close();
  await Promise.allSettled([...users.values()].map(u => u.botManager?.cleanup()));
  process.exit(0);
};
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT',  () => shutdown('SIGINT'));
process.on('uncaughtException',  (e) => logger.error('Uncaught:', e.message));
process.on('unhandledRejection', (r) => logger.error('Unhandled rejection:', r));