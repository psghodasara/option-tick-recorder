const dns = require('dns');
const EventEmitter = require('events');
const axios = require('axios');
axios.defaults.timeout = 15000;
const WebSocket = require('ws');
const crypto = require('crypto');
const logger = require('./logger');

const EXCHANGE_ID_TO_STR = {
  0: 'none',
  1: 'nse_cm',
  2: 'nse_fo',
  3: 'cde_fo',
  4: 'nse_com',
  5: 'bse_cm',
  6: 'bse_fo',
  7: 'bse_cd',
  8: 'bse_co',
  9: 'mcx_fo',
  10: 'ncd_co'
};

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


function nat64Lookup(hostname, options, callback) {
  if (typeof options === 'function') {
    callback = options;
    options = {};
  }
  const resolver = new dns.Resolver();
  resolver.setServers(['[2a00:1098:2b::1]', '[2a01:4ff:f0:9876::1]']);
  resolver.resolve4(hostname, (err, addrs) => {
    if (err || !addrs || !addrs.length) {
      return dns.lookup(hostname, options, callback);
    }
    const p = addrs[0].split('.').map(Number);
    const hex1 = ((p[0] << 8) | p[1]).toString(16);
    const hex2 = ((p[2] << 8) | p[3]).toString(16);
    const nat64Addr = `2a01:4f8:c2c:123f:64:5:${hex1}:${hex2}`;
    if (options && options.all) {
      return callback(null, [{ address: nat64Addr, family: 6 }]);
    }
    return callback(null, nat64Addr, 6);
  });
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
    this.dividers = {
      nse_cm: 100,
      nse_fo: 100,
      bse_cm: 100,
      bse_fo: 100,
      mcx_fo: 100,
      cde_fo: 10000000,
      bse_cd: 10000000
    };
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
        'Content-Type': 'application/json',
        'Connection': 'close'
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

      const d = step2.data.data;
      this.session = {
        ucc,
        token: d.token,
        sid: d.sid,
        baseUrl: d.baseUrl,
        feedUrl: d.feedUrl
      };

      logger.info(`Kotak Neo login successful (baseUrl: ${this.session.baseUrl}, feedUrl: ${this.session.feedUrl})`);
      await this.loadScripMasters();
      await this.openWebSocket();
    } catch (err) {
      const msg = err.response?.data ? JSON.stringify(err.response.data) : err.message;
      logger.error(`Kotak Neo authentication failed -> ${msg}`);
      throw err;
    }
  }

  async loadScripMasters() {
    if (this.scripCache.size > 0) return;

    const today = logger.getIstParts().dateStr;
    let urls = [
      `https://lapi.kotaksecurities.com/wso2-scripmaster/v1/prod/${today}/transformed/nse_fo.csv`,
      `https://lapi.kotaksecurities.com/wso2-scripmaster/v1/prod/${today}/transformed-v1/bse_fo.csv`
    ];

    try {
      const resp = await axios.get(`${this.session.baseUrl}/script-details/1.0/masterscrip/file-paths`, {
        headers: {
          Authorization: (process.env.KOTAK_ACCESS_TOKEN || '').trim(),
          'neo-fin-key': 'neotradeapi'
        }
      });
      if (resp.data?.data?.filesPaths) {
        urls = resp.data.data.filesPaths.filter((u) => u.includes('nse_fo') || u.includes('bse_fo'));
      }
    } catch (e) {
      logger.warn(`file-paths API returned ${e.message}, using direct Kotak S3 scrip URLs`);
    }

    for (const url of urls) {
      try {
        const segment = url.includes('bse_fo') ? 'bse_fo' : 'nse_fo';
        const csvResp = await axios.get(url, { responseType: 'text' });
        const rows = this.parseCsvRows(csvResp.data);
        this.scripCache.set(segment, rows);
        logger.info(`Loaded scrip master: ${segment} (${rows.length} relevant contracts)`);
      } catch (err) {
        logger.error(`Failed downloading scrip master ${url}`, err);
      }
    }
  }

  parseCsvRows(csvText) {
    const lines = csvText.split(/\r?\n/);
    if (lines.length < 2) return [];
    const clean = (s) => (s || '').replace(/^"|"$/g, '').trim();
    const headers = lines[0].split(',').map(clean);
    const allowedSymbols = ['NIFTY', 'SENSEX', 'BSX', 'BANKNIFTY', 'FINNIFTY'];
    const rows = [];
    for (let i = 1; i < lines.length; i++) {
      const line = lines[i];
      if (!line) continue;
      const upper = line.toUpperCase();
      let matched = false;
      for (const s of allowedSymbols) {
        if (upper.includes(`,${s},`) || upper.includes(`"${s}"`)) {
          matched = true;
          break;
        }
      }
      if (!matched) continue;
      const cols = line.split(',');
      const obj = {};
      for (let j = 0; j < headers.length; j++) obj[headers[j]] = clean(cols[j]);
      rows.push(obj);
    }
    return rows;
  }

  openWebSocket() {
    return new Promise((resolve, reject) => {
      if (!this.session?.feedUrl) {
        return reject(new Error('Missing data.feedUrl from Kotak tradeApiValidate response'));
      }
      const wsUrl = this.session.feedUrl.replace(/^https:/i, 'wss:');
      logger.info(`Connecting to Kotak native_batch WebSocket: ${wsUrl}`);
      this.ws = new WebSocket(wsUrl, { lookup: nat64Lookup });
      this.ws.binaryType = 'nodebuffer';

      let settled = false;
      const authTimeout = setTimeout(() => {
        if (!settled) {
          settled = true;
          reject(new Error('Timed out waiting for Kotak WebSocket auth response (1117)'));
        }
      }, 15000);

      this.ws.on('open', () => {
        const authPayload = JSON.stringify({
          user: this.session.ucc,
          auth: this.session.sid,
          format: 'native_batch',
          source: 'NEOTRADEAPI',
          sdk_version: 1.1,
          sdk_date: ''
        });
        this.ws.send(authPayload);
      });

      this.ws.on('message', (data, isBinary) => {
        if (!isBinary) {
          const text = data.toString('utf8');
          try {
            const msg = JSON.parse(text);
            if (msg.message_code === 1117 || msg.message_code === 1119) {
              if (msg.exchanges) {
                for (const [exch, info] of Object.entries(msg.exchanges)) {
                  if (info && typeof info.divider === 'number') {
                    this.dividers[exch] = info.divider;
                  }
                }
              }
              if (msg.message_code === 1117 && !settled) {
                settled = true;
                clearTimeout(authTimeout);
                logger.info('Connected & authenticated to Kotak Neo native_batch WebSocket');
                this.emit('connected');
                resolve();
              }
            } else if (msg.message_code === 1120) {
              const err = new Error(`Kotak WebSocket Auth Failed: ${msg.message || text}`);
              if (!settled) {
                settled = true;
                clearTimeout(authTimeout);
                reject(err);
              }
            } else if (msg.message_code === 1109) {
              const count = msg.data ? Object.keys(msg.data).length : 0;
              logger.info(`Subscription confirmed (1109): ${count} instruments active`);
            }
          } catch (_) {
            // Ignore non-JSON control text
          }
          return;
        }

        const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
        this.handleBinaryBatch(buf);
      });

      this.ws.on('close', (code) => {
        logger.warn(`Kotak WebSocket closed (code: ${code})`);
        this.emit('disconnected');
        if (!settled) {
          settled = true;
          clearTimeout(authTimeout);
          reject(new Error(`Kotak WebSocket closed before auth (code: ${code})`));
        }
      });

      this.ws.on('error', (err) => {
        logger.error('Kotak WebSocket error', err);
        if (!settled) {
          settled = true;
          clearTimeout(authTimeout);
          reject(err);
        }
      });
    });
  }

  handleBinaryBatch(frame) {
    let offset = 0;
    while (offset + 2 <= frame.length) {
      const size = frame.readUInt16LE(offset);
      if (size < 9 || offset + size > frame.length) break;
      this.decodePacket(frame.subarray(offset, offset + size));
      offset += size;
    }
  }

  decodePacket(pkt) {
    const messageCode = pkt.readUInt16LE(2);
    const exchangeId = pkt.readInt8(4);
    const level = pkt.readUInt8(5);
    const exch = EXCHANGE_ID_TO_STR[exchangeId] || 'nse_fo';
    const divider = this.dividers[exch] || 100;

    if (messageCode === 7207 && pkt.length >= 66) {
      const token = pkt.readUInt32LE(9);
      const indexVal = pkt.readInt32LE(29) / divider;
      const rawName = pkt.subarray(66, Math.min(87, pkt.length)).toString('utf8').split('\0')[0].trim().toUpperCase();
      const now = Date.now();
      for (const key of [`${exch}|INDEX`, `${exch}|${token}`, rawName ? `${exch}|${rawName}` : null]) {
        if (!key) continue;
        const prev = this.latestQuotes.get(key) || {};
        this.latestQuotes.set(key, { ...prev, ltp: indexVal, updatedAt: now });
      }
      return;
    }

    if (messageCode === 7208) {
      if (level === 1 && pkt.length >= 37) {
        const token = pkt.readUInt32LE(9);
        const ltp = pkt.readUInt32LE(21) / divider;
        const id = `${exch}|${token}`;
        const prev = this.latestQuotes.get(id) || {};
        this.latestQuotes.set(id, {
          ...prev,
          ltp,
          updatedAt: Date.now()
        });
        return;
      }

      if ((level === 2 || level === 4 || level === 8) && pkt.length >= 144) {
        const token = pkt.readUInt32LE(9);
        const volume = Number(pkt.readBigInt64LE(29));
        const ltp = pkt.readUInt32LE(69) / divider;
        const rawBuyCount = pkt.readUInt32LE(89);
        const rawSellCount = pkt.readUInt32LE(93);
        const oi = pkt.readUInt32LE(103);

        const buyCount = level === 4 ? 1 : rawBuyCount;
        const sellCount = level === 4 ? 1 : rawSellCount;

        let bid = 0;
        let bidQty = 0;
        let ask = 0;
        let askQty = 0;

        let rowOffset = 144;
        if (buyCount > 0 && rowOffset + 16 <= pkt.length) {
          bidQty = Number(pkt.readBigInt64LE(rowOffset));
          bid = pkt.readInt32LE(rowOffset + 8) / divider;
        }
        rowOffset += buyCount * 16;
        if (sellCount > 0 && rowOffset + 16 <= pkt.length) {
          askQty = Number(pkt.readBigInt64LE(rowOffset));
          ask = pkt.readInt32LE(rowOffset + 8) / divider;
        }

        const id = `${exch}|${token}`;
        this.latestQuotes.set(id, {
          ltp,
          bid,
          ask,
          bidQty,
          askQty,
          oi,
          volume,
          updatedAt: Date.now()
        });
      }
    }
  }

  async resolveOptionChain(scriptCfg) {
    const segment = (scriptCfg.optExchange || scriptCfg.exchange) === 'bse_fo' ? 'bse_fo' : 'nse_fo';
    const rows = this.scripCache.get(segment) || [];
    const sym = scriptCfg.symbol.toUpperCase();

    const getField = (row, pattern) => {
      const key = Object.keys(row).find((k) => pattern.test(k));
      return key ? row[key] : '';
    };

    const optRows = rows.filter((r) => {
      const pSymbolName = String(getField(r, /^pSymbolName$/i)).toUpperCase();
      const optType = String(getField(r, /OptionType$/i)).toUpperCase();
      const symMatch = pSymbolName === sym || (sym === 'SENSEX' && pSymbolName === 'BSX');
      return symMatch && (optType === 'CE' || optType === 'PE');
    });

    const expiryMap = new Map();
    for (const r of optRows) {
      const rawExp = String(getField(r, /^lExpiryDate$/i) || getField(r, /^pExpiryDate$/i)).trim();
      const expEpoch = Number(rawExp);
      let isoDate = rawExp;
      if (!Number.isNaN(expEpoch) && expEpoch > 100000000) {
        const ms = expEpoch > 1e11 ? expEpoch : (segment === 'bse_fo' ? expEpoch : expEpoch + 315532800) * 1000;
        isoDate = new Date(ms).toISOString().slice(0, 10);
      }
      if (!expiryMap.has(isoDate)) expiryMap.set(isoDate, []);
      expiryMap.get(isoDate).push(r);
    }

    const todayStr = logger.getIstParts().dateStr;
    const sortedExpiries = Array.from(expiryMap.keys())
      .filter((d) => d >= todayStr)
      .sort()
      .slice(0, scriptCfg.expiriesCount || 2);

    const strikesUp = Number(scriptCfg.strikesUp || 20);
    const strikesDown = Number(scriptCfg.strikesDown || 20);
    const step = sym === 'SENSEX' ? 100 : 50;
    const spotId = `${sym === 'SENSEX' ? 'bse_cm' : 'nse_cm'}|INDEX`;
    const liveSpot = this.latestQuotes.get(spotId)?.ltp || 0;

    const contracts = [];
    for (const exp of sortedExpiries) {
      const list = expiryMap.get(exp) || [];
      for (const r of list) {
        const rawStrike = Number(getField(r, /StrikePrice/i) || 0);
        const strike = rawStrike > 100000 ? rawStrike / 100 : rawStrike;
        if (liveSpot > 0) {
          const atm = Math.round(liveSpot / step) * step;
          if (strike < atm - strikesDown * step || strike > atm + strikesUp * step) continue;
        }
        contracts.push({
          token: String(getField(r, /^pSymbol$/i) || getField(r, /^pTok$/i)).trim(),
          exchange: segment,
          symbol: String(getField(r, /^pTrdSymbol$/i)).trim(),
          expiry: exp,
          strike,
          type: String(getField(r, /OptionType$/i)).toUpperCase()
        });
      }
    }

    const spotToken = sym === 'SENSEX' ? 'SENSEX' : 'Nifty 50';
    const spotExchange = sym === 'SENSEX' ? 'bse_cm' : 'nse_cm';

    return {
      symbol: sym,
      expiries: sortedExpiries,
      contracts,
      spotToken,
      spotExchange
    };
  }

  async subscribe(tokens) {
    if (this.mode === 'MOCK') return;
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      throw new Error('Cannot subscribe: Kotak WebSocket is not open');
    }

    const indexTokens = tokens.filter((t) => t.isIndex);
    const scripTokens = tokens.filter((t) => !t.isIndex);

    if (indexTokens.length > 0) {
      const inputtoken = indexTokens.map((t) => `${t.exchange}|${t.token}`).join(',');
      this.ws.send(
        JSON.stringify({
          event: 'subscribeIndices',
          inputtoken,
          ack_symbol: true
        })
      );
    }

    // Kotak enforces max 3,000 subscribed tokens total; send in batches of 500
    const cappedScrips = scripTokens.slice(0, 2990);
    if (scripTokens.length > 2990) {
      logger.warn(`Capping option subscriptions from ${scripTokens.length} to 2990 (Kotak 3,000-token limit)`);
    }

    const chunkSize = 500;
    for (let i = 0; i < cappedScrips.length; i += chunkSize) {
      const chunk = cappedScrips.slice(i, i + chunkSize);
      const inputtoken = chunk.map((t) => `${t.exchange}|${t.token}`).join(',');
      this.ws.send(
        JSON.stringify({
          event: 'subscribeScrips',
          inputtoken,
          ack_symbol: true
        })
      );
    }

    logger.info(
      `Sent native_batch subscriptions (${indexTokens.length} indices, ${cappedScrips.length} option contracts)`
    );
  }

  getQuote(exchange, token) {
    return this.latestQuotes.get(`${exchange}|${token}`) || null;
  }

  disconnect() {
    if (this.ws) {
      try {
        this.ws.close();
      } catch (_) {}
      this.ws = null;
    }
  }
}

module.exports = BrokerAdapter;
