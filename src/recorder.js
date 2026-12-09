const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { pipeline } = require('stream/promises');
const logger = require('./logger');

const DATA_DIR = path.join(__dirname, '..', 'data');
const CSV_HEADER = 'timestamp,expiry,strike,type,spot,ltp,bid,ask,bid_qty,ask_qty,oi,volume\n';

class TickRecorder {
  constructor(broker) {
    this.broker = broker;
    this.isRecording = false;
    this.isConnecting = false;
    this.tickInterval = null;
    this.activePlans = new Map();
    this.lastFlushAt = null;
    this.broker.on('disconnected', () => {
      if (this.isRecording) {
        logger.warn('Broker WebSocket disconnected during active session -> resetting for scheduler auto-reconnect');
        this.stopSession({ compress: false }).catch(() => {});
      }
    });
  }

  async startSession(scripts) {
    if (this.isRecording || this.isConnecting) return;
    this.isConnecting = true;
    try {
      const enabled = scripts.filter((s) => s.enabled);
      if (enabled.length === 0) {
        logger.warn('No enabled scripts found in config/scripts.json');
        return;
      }

      await this.broker.connect();

      // Subscribe spot indices first so live spot arrives for ATM filtering
      const indexTokens = enabled.map((cfg) => ({
        token: cfg.symbol.toUpperCase() === 'SENSEX' ? 'SENSEX' : 'Nifty 50',
        exchange: cfg.symbol.toUpperCase() === 'SENSEX' ? 'bse_cm' : 'nse_cm',
        isIndex: true
      }));
      await this.broker.subscribe(indexTokens);
      await new Promise((r) => setTimeout(r, 1500));

      const dateStr = logger.getIstParts().dateStr;
      const allTokensToSub = [];

      for (const cfg of enabled) {
        try {
          const chain = await this.broker.resolveOptionChain(cfg);
          const scriptDir = path.join(DATA_DIR, cfg.symbol);
          fs.mkdirSync(scriptDir, { recursive: true });

          const csvPath = path.join(scriptDir, `${dateStr}.csv`);
          const isNewFile = !fs.existsSync(csvPath);
          const stream = fs.createWriteStream(csvPath, { flags: 'a' });
          if (isNewFile) stream.write(CSV_HEADER);

          chain.contracts.sort((a, b) => {
            if (a.expiry !== b.expiry) return a.expiry.localeCompare(b.expiry);
            if (a.strike !== b.strike) return a.strike - b.strike;
            return a.type.localeCompare(b.type);
          });

          chain.expiry = chain.expiries[0] || '';

          this.activePlans.set(cfg.symbol, {
            cfg,
            chain,
            dateStr,
            csvPath,
            stream,
            rowsWritten: 0
          });

          for (const c of chain.contracts) {
            allTokensToSub.push({
              token: c.token,
              exchange: c.exchange,
              isIndex: false
            });
          }

          logger.info(`Prepared ${cfg.symbol}: ${chain.contracts.length} contracts across ${chain.expiries.length} expiries -> ${csvPath}`);
        } catch (err) {
          logger.error(`Failed to initialize ${cfg.symbol} chain`, err);
        }
      }

      if (allTokensToSub.length === 0) {
        logger.warn('No tokens resolved to subscribe. Aborting session.');
        return;
      }

      await this.broker.subscribe(allTokensToSub);
      this.isRecording = true;

      this.tickInterval = setInterval(() => {
        this.flush5sSnapshot();
      }, 5000);

      logger.info(`5s TickRecorder active with ${allTokensToSub.length + indexTokens.length} total subscribed tokens.`);
    } finally {
      this.isConnecting = false;
    }
  }

  flush5sSnapshot() {
    if (!this.isRecording) return;
    const ist = logger.getIstParts();
    const ts = `${ist.dateStr} ${ist.timeStr}`;
    let totalNewRows = 0;

    for (const [symbol, plan] of this.activePlans.entries()) {
      const { chain, stream, cfg } = plan;
      if (!chain.contracts.length) continue;

      const spotQuote =
        this.broker.getQuote(chain.spotExchange, 'INDEX') ||
        this.broker.getQuote(chain.spotExchange, chain.spotToken);
      let spot = spotQuote ? spotQuote.ltp : 0;

      // Fallback: synthetic spot via put-call parity if index tick hasn't arrived yet
      if (!spot && chain.expiry) {
        const byStrike = new Map();
        for (const c of chain.contracts) {
          if (c.expiry !== chain.expiry) continue;
          const q = this.broker.getQuote(c.exchange, c.token);
          if (!q || !q.ltp) continue;
          if (!byStrike.has(c.strike)) byStrike.set(c.strike, {});
          byStrike.get(c.strike)[c.type] = q.ltp;
        }
        let bestDiff = Infinity;
        for (const [k, pair] of byStrike.entries()) {
          if (pair.CE && pair.PE) {
            const diff = Math.abs(pair.CE - pair.PE);
            if (diff < bestDiff) {
              bestDiff = diff;
              spot = Number((k + pair.CE - pair.PE).toFixed(2));
            }
          }
        }
      }

      const step = symbol.toUpperCase() === 'SENSEX' ? 100 : 50;
      const strikesUp = Number(cfg.strikesUp || 20);
      const strikesDown = Number(cfg.strikesDown || 20);
      const atm = spot > 0 ? Math.round(spot / step) * step : 0;

      let chunk = '';
      let count = 0;
      for (const c of chain.contracts) {
        if (atm > 0 && (c.strike < atm - strikesDown * step || c.strike > atm + strikesUp * step)) continue;
        const q = this.broker.getQuote(c.exchange, c.token);
        if (!q || !q.ltp) continue;
        chunk += `${ts},${c.expiry},${c.strike},${c.type},${spot},${q.ltp},${q.bid || 0},${q.ask || 0},${q.bidQty || 0},${q.askQty || 0},${q.oi || 0},${q.volume || 0}\n`;
        count++;
      }

      if (count > 0) {
        stream.write(chunk);
        plan.rowsWritten += count;
        totalNewRows += count;
      }
    }

    if (totalNewRows > 0) {
      this.lastFlushAt = ts;
    }
  }

  async stopSession({ compress = true } = {}) {
    if (!this.isRecording) return;
    this.isRecording = false;
    if (this.tickInterval) {
      clearInterval(this.tickInterval);
      this.tickInterval = null;
    }

    for (const [symbol, plan] of this.activePlans.entries()) {
      await new Promise((resolve) => plan.stream.end(resolve));
      logger.info(`Closed ${symbol} CSV (${plan.rowsWritten} rows written)`);

      if (compress && fs.existsSync(plan.csvPath)) {
        try {
          const gzPath = `${plan.csvPath}.gz`;
          await pipeline(
            fs.createReadStream(plan.csvPath),
            zlib.createGzip({ level: 6 }),
            fs.createWriteStream(gzPath)
          );
          const rawSize = (fs.statSync(plan.csvPath).size / (1024 * 1024)).toFixed(2);
          const gzSize = (fs.statSync(gzPath).size / (1024 * 1024)).toFixed(2);
          fs.unlinkSync(plan.csvPath);
          logger.info(`Compressed ${symbol} archive: ${rawSize} MB -> ${gzSize} MB`);
        } catch (err) {
          logger.error(`Compression failed for ${symbol}`, err);
        }
      }
    }

    this.activePlans.clear();
    this.broker.disconnect();
  }

  getStatus() {
    const scripts = [];
    let totalTokens = 0;
    for (const [symbol, plan] of this.activePlans.entries()) {
      const count = plan.chain.contracts.length + 1;
      totalTokens += count;
      scripts.push({
        symbol,
        expiry: plan.chain.expiry,
        contracts: plan.chain.contracts.length,
        rowsWritten: plan.rowsWritten
      });
    }
    return {
      isRecording: this.isRecording,
      mode: this.broker.mode,
      lastFlushAt: this.lastFlushAt,
      totalTokens,
      scripts
    };
  }
}

module.exports = { TickRecorder, DATA_DIR };
