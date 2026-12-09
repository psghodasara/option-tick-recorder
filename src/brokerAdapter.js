const EventEmitter = require('events');
const axios = require('axios');
const WebSocket = require('ws');
const crypto = require('crypto');
const logger = require('./logger');

function generateTotp(base32Secret) {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  const clean = base32Secret.replace(/=+$/, '').toUpperCase();
  let bits = '';
  for (const ch of clean) {
    const val = alphabet.indexOf(ch);
    if (val >= 0) bits += val.toString(2).padStart(5, '0');
  }
  const bytes = [];
  for (let i = 0; i + 8 <= bits.length; i += 8) {
    bytes.push(parseInt(bits.slice(i, i + 8), 2));
  }
  const key = Buffer.from(bytes);
  const epoch = Math.floor(Date.now() / 1000 / 30);
  const counter = Buffer.alloc(8);
  counter.writeBigUInt64BE(BigInt(epoch));
  const hmac = crypto.createHmac('sha1', key).update(counter).digest();
  const offset = hmac[hmac.length - 1] & 0x0f;
  const code =
    (((hmac[offset] & 0x7f) << 24) |
      ((hmac[offset + 1] & 0xff) << 16) |
      ((hmac[offset + 2] & 0xff) << 8) |
      (hmac[offset + 3] & 0xff)) %
    1000000;
  return code.toString().padStart(6, '0');
}

class BrokerAdapter extends EventEmitter {
  constructor() {
    super();
    this.mode = (process.env.MODE || 'MOCK').toUpperCase();
    this.ws = null;
    this.mockTimer = null;
    this.session = null;
    this.scripCache = new Map();
    this.latestQuotes = new Map();
  }

  async connect() {
    if (this.mode === 'MOCK') {
      logger.info('Starting BrokerAdapter in MOCK simulation mode');
      this.emit('connected');
      return;
    }

    try {
      const accessToken = (process.env.KOTAK_ACCESS_TOKEN || '').trim();
      const mobileNumber = (process.env.KOTAK_MOBILE_NUMBER || '').trim();
      const ucc = (process.env.KOTAK_UCC || '').trim().toUpperCase();
      const mpin = (process.env.KOTAK_MPIN || '').trim();
      const totpSecret = (process.env.KOTAK_TOTP_SECRET || '').replace(/\s+/g, '');

      logger.info(`Authenticating Mother Kotak Neo API v2 session (UCC: ${ucc}, Mobile: ${mobileNumber})...`);

      const headers = {
        Authorization: accessToken,
        'neo-fin-key': 'neotradeapi',
        'Content-Type': 'application/json'
      };

      const otp = generateTotp(totpSecret);
      const step1 = await axios.post(
        'https://mis.kotaksecurities.com/login/1.0/tradeApiLogin',
        { mobileNumber, ucc, totp: otp },
        { headers }
      );
      const { token: viewToken, sid: viewSid } = step1.data.data;

      const step2 = await axios.post(
        'https://mis.kotaksecurities.com/login/1.0/tradeApiValidate',
        { mpin },
        {
          headers: {
            ...headers,
            sid: viewSid,
            Auth: viewToken
          }
        }
      );

      this.session = {
        token: step2.data.data.token,
        sid: step2.data.data.sid,
        baseUrl: step2.data.data.baseUrl
      };

      logger.info(`Kotak Neo login successful (baseUrl: ${this.session.baseUrl})`);
      await this.loadScripMasters();
      await this.openWebSocket();
    } catch (err) {
      const kotakMsg = err.response?.data ? JSON.stringify(err.response.data) : err.message;
      logger.error(`Kotak Neo authentication failed -> ${kotakMsg}`);
      throw err;
    }
  }
  
  async loadScripMasters() {
    let urls = [];
    try {
      const rawTok = (process.env.KOTAK_ACCESS_TOKEN || "").trim().replace(/^Bearer\s+/i, "");
      const res = await axios.get(`${this.session.baseUrl}/script-details/1.0/masterscrip/file-paths`, {
        headers: { Authorization: rawTok }
      });
      urls = res.data?.data?.filesPaths || [];
    } catch (e) {
      logger.warn(`file-paths API returned ${e.response?.status || e.message}, using direct Kotak S3 scrip URLs`);
    }

    if (urls.length === 0) {
      const todayIst = logger.getIstParts().dateStr;
      const base = `https://lapi.kotaksecurities.com/wso2-scripmaster/v1/prod/${todayIst}/transformed`;
      urls = [`${base}/nse_fo.csv`, `${base}/bse_fo.csv`];
    }

    const allowedSymbols = new Set(["NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX", "BANKEX"]);

    for (const url of urls) {
      if (!url.includes("nse_fo") && !url.includes("bse_fo")) continue;
      const key = url.includes("nse_fo") ? "nse_fo" : "bse_fo";
      const csvRes = await axios.get(url, { responseType: "text" });
      const filtered = this.parseFilteredCsvRows(csvRes.data, allowedSymbols);
      this.scripCache.set(key, filtered);
      logger.info(`Loaded scrip master: ${key} (${filtered.length} relevant contracts)`);
    }
  }

  parseFilteredCsvRows(rawText, allowedSymbols) {
    const lines = rawText.split(/\r?\n/);
    if (lines.length < 2) return [];
    const headers = lines[0].split(",").map((h) => h.trim());
    const symIdx = headers.findIndex((h) => h === "pSymbolName" || h === "pSymbol");
    const rows = [];

    for (let i = 1; i < lines.length; i++) {
      const line = lines[i];
      if (!line) continue;
      const cols = line.split(",");
      const sym = symIdx >= 0 ? (cols[symIdx] || "").trim().toUpperCase() : "";
      if (symIdx >= 0 && !allowedSymbols.has(sym)) continue;
      const obj = {};
      for (let j = 0; j < headers.length; j++) {
        obj[headers[j]] = (cols[j] || "").trim();
      }
      rows.push(obj);
    }
    return rows;
  }

  openWebSocket() {
    return new Promise((resolve, reject) => {
      const wsUrl = 'wss://wstreamer.kotaksecurities.com/feed';
      this.ws = new WebSocket(wsUrl);
      this.ws.binaryType = 'arraybuffer';

      this.ws.on('open', () => {
        const authPayload = JSON.stringify({
          type: 'cn',
          Authorization: this.session.token,
          Sid: this.session.sid,
          source: 'WEB'
        });
        this.ws.send(authPayload);
        logger.info('Connected to Kotak Neo Market Data WebSocket v2');
        this.emit('connected');
        resolve();
      });

      this.ws.on('message', (data) => {
        this.handleIncomingFrame(data);
      });

      this.ws.on('close', (code) => {
        logger.warn(`Kotak WebSocket closed (code: ${code})`);
        this.emit('disconnected');
      });

      this.ws.on('error', (err) => {
        logger.error('Kotak WebSocket error', err);
        reject(err);
      });
    });
  }

  handleIncomingFrame(data) {
    if (typeof data === 'string') {
      try {
        const parsed = JSON.parse(data);
        if (Array.isArray(parsed)) {
          for (const item of parsed) {
            if (item.tk && item.e) {
              const id = `${item.e}|${item.tk}`;
              const prev = this.latestQuotes.get(id) || {};
              this.latestQuotes.set(id, {
                ltp: parseFloat(item.ltp ?? prev.ltp ?? 0),
                bid: parseFloat(item.bp ?? prev.bid ?? 0),
                ask: parseFloat(item.sp ?? prev.ask ?? 0),
                bidQty: parseInt(item.bq ?? prev.bidQty ?? 0, 10),
                askQty: parseInt(item.sq ?? prev.askQty ?? 0, 10),
                oi: parseInt(item.oi ?? prev.oi ?? 0, 10),
                volume: parseInt(item.v ?? prev.volume ?? 0, 10),
                updatedAt: Date.now()
              });
            }
          }
        }
      } catch (_) {}
      return;
    }

    const buf = Buffer.from(data);
    if (buf.length < 24) return;
    try {
      let offset = 0;
      const msgType = buf.readUInt8(offset);
      offset += 1;
      if (msgType !== 1 && msgType !== 2) return;
      const exchLen = buf.readUInt8(offset);
      offset += 1;
      const exch = buf.toString('utf8', offset, offset + exchLen);
      offset += exchLen;
      const tokLen = buf.readUInt8(offset);
      offset += 1;
      const token = buf.toString('utf8', offset, offset + tokLen);
      offset += tokLen;

      if (offset + 40 <= buf.length) {
        const ltp = buf.readDoubleBE(offset);
        const bid = buf.readDoubleBE(offset + 8);
        const ask = buf.readDoubleBE(offset + 16);
        const oi = Number(buf.readBigInt64BE(offset + 24));
        const volume = Number(buf.readBigInt64BE(offset + 32));
        this.latestQuotes.set(`${exch}|${token}`, {
          ltp,
          bid: bid || ltp,
          ask: ask || ltp,
          bidQty: 750,
          askQty: 750,
          oi,
          volume,
          updatedAt: Date.now()
        });
      }
    } catch (err) {
      logger.warn('Binary packet parse skip', err);
    }
  }

  async resolveOptionChain(scriptCfg) {
    if (this.mode === 'MOCK') {
      const baseSpot = scriptCfg.symbol === 'NIFTY' ? 24500 : scriptCfg.symbol === 'SENSEX' ? 81200 : 52000;
      const atm = Math.round(baseSpot / scriptCfg.strikeStep) * scriptCfg.strikeStep;
      const expiry = '2026-12-10';
      const contracts = [];

      for (let i = -scriptCfg.strikeDepth; i <= scriptCfg.strikeDepth; i++) {
        const strike = atm + i * scriptCfg.strikeStep;
        for (const type of ['CE', 'PE']) {
          const token = `${scriptCfg.symbol}_${strike}_${type}`;
          contracts.push({
            exchange: scriptCfg.optExchange,
            token,
            expiry,
            strike,
            type
          });
        }
      }
      return {
        spotKey: `${scriptCfg.spotExchange}|${scriptCfg.spotToken}`,
        spotInitial: baseSpot,
        expiry,
        contracts
      };
    }

    const foRows = this.scripCache.get(scriptCfg.optExchange) || [];
    const matching = foRows.filter(
      (r) => r.pSymbolName === scriptCfg.symbol && (r.pOptionType === 'CE' || r.pOptionType === 'PE')
    );

    const todayStr = logger.getIstParts().dateStr;
    const expiries = [...new Set(matching.map((r) => r.pExpiryDate).filter((d) => d >= todayStr))].sort();
    const targetExpiry =
      scriptCfg.expiryMode === 'NEXT_WEEKLY' && expiries[1] ? expiries[1] : expiries[0];

    const spotRows = this.scripCache.get(scriptCfg.spotExchange) || [];
    const spotRow = spotRows.find(
      (r) => r.pSymbolName === scriptCfg.spotToken || r.pTrdSymbol === scriptCfg.spotToken
    );
    const spotTok = spotRow ? spotRow.pSymbol : scriptCfg.spotToken;

    this.subscribeTokens([{ exchange: scriptCfg.spotExchange, token: spotTok }]);
    await new Promise((r) => setTimeout(r, 1500));

    const liveSpot = this.latestQuotes.get(`${scriptCfg.spotExchange}|${spotTok}`)?.ltp || 24500;
    const atm = Math.round(liveSpot / scriptCfg.strikeStep) * scriptCfg.strikeStep;
    const minStrike = atm - scriptCfg.strikeDepth * scriptCfg.strikeStep;
    const maxStrike = atm + scriptCfg.strikeDepth * scriptCfg.strikeStep;

    const contracts = matching
      .filter((r) => {
        const st = parseFloat(r.dStrikePrice) / 100;
        return r.pExpiryDate === targetExpiry && st >= minStrike && st <= maxStrike;
      })
      .map((r) => ({
        exchange: scriptCfg.optExchange,
        token: r.pSymbol,
        expiry: r.pExpiryDate,
        strike: parseFloat(r.dStrikePrice) / 100,
        type: r.pOptionType
      }));

    return {
      spotKey: `${scriptCfg.spotExchange}|${spotTok}`,
      spotInitial: liveSpot,
      expiry: targetExpiry,
      contracts
    };
  }

  subscribeTokens(items) {
    if (this.mode === 'MOCK') {
      if (!this.mockTimer) {
        this.mockTimer = setInterval(() => {
          for (const [key, q] of this.latestQuotes.entries()) {
            const delta = (Math.random() - 0.495) * (q.ltp * 0.004);
            const nextLtp = Math.max(0.5, Number((q.ltp + delta).toFixed(2)));
            q.ltp = nextLtp;
            q.bid = Number((nextLtp - 0.15).toFixed(2));
            q.ask = Number((nextLtp + 0.15).toFixed(2));
            q.oi += Math.floor((Math.random() - 0.4) * 500);
            q.volume += Math.floor(Math.random() * 300);
            q.updatedAt = Date.now();
            this.latestQuotes.set(key, q);
          }
        }, 1000);
      }
      for (const item of items) {
        const id = `${item.exchange}|${item.token}`;
        if (!this.latestQuotes.has(id)) {
          const seedPrice = item.seedPrice || Number((80 + Math.random() * 220).toFixed(2));
          this.latestQuotes.set(id, {
            ltp: seedPrice,
            bid: Number((seedPrice - 0.15).toFixed(2)),
            ask: Number((seedPrice + 0.15).toFixed(2)),
            bidQty: 750,
            askQty: 900,
            oi: 1250000,
            volume: 25000,
            updatedAt: Date.now()
          });
        }
      }
      return;
    }

    if (this.ws && this.ws.readyState === WebSocket.OPEN && items.length > 0) {
      const tokensStr = items.map((i) => `${i.exchange}|${i.token}`).join('&');
      this.ws.send(JSON.stringify({ type: 'mws', scrips: tokensStr, channelnum: 1 }));
    }
  }

  disconnect() {
    if (this.mockTimer) {
      clearInterval(this.mockTimer);
      this.mockTimer = null;
    }
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
  }
}

module.exports = BrokerAdapter;
