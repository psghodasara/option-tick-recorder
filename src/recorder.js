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
    this.activePlans = new Map();
    this.tickInterval = null;
    this.isRecording = false;
    this.lastFlushAt = null;
  }

  async startSession(scripts) {
    if (this.isRecording) return;
    const enabled = scripts.filter((s) => s.enabled);
    if (enabled.length === 0) {
      logger.warn('No enabled scripts found in config/scripts.json');
      return;
    }

    await this.broker.connect();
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

        const [spotExch, spotTok] = chain.spotKey.split('|');
        allTokensToSub.push({ exchange: spotExch, token: spotTok, seedPrice: chain.spotInitial });
        for (const c of chain.contracts) {
          allTokensToSub.push({ exchange: c.exchange, token: c.token });
        }

        this.activePlans.set(cfg.symbol, {
          cfg,
          chain,
          csvPath,
          stream,
          rowsWritten: 0
        });

        logger.info(
          `Prepared ${cfg.symbol} -> ${chain.contracts.length} contracts (Expiry: ${chain.expiry}, File: ${cfg.symbol}/${dateStr}.csv)`
        );
      } catch (err) {
        logger.error(`Failed to initialize script ${cfg.symbol}`, err);
      }
    }

    this.broker.subscribeTokens(allTokensToSub);
    logger.info(`Subscribed ${allTokensToSub.length} total tokens on broker feed`);

    this.isRecording = true;
    this.tickInterval = setInterval(() => this.flushSnapshot(), 5000);
    this.flushSnapshot();
  }

  flushSnapshot() {
    if (!this.isRecording) return;
    const { timeStr } = logger.getIstParts();

    for (const [symbol, plan] of this.activePlans.entries()) {
      try {
        const spotQuote = this.broker.latestQuotes.get(plan.chain.spotKey);
        const spotVal = spotQuote ? spotQuote.ltp.toFixed(2) : '0.00';

        let chunk = '';
        for (const c of plan.chain.contracts) {
          const q = this.broker.latestQuotes.get(`${c.exchange}|${c.token}`);
          if (!q) continue;
          chunk += `${timeStr},${c.expiry},${c.strike},${c.type},${spotVal},${q.ltp.toFixed(2)},${q.bid.toFixed(2)},${q.ask.toFixed(2)},${q.bidQty},${q.askQty},${q.oi},${q.volume}\n`;
          plan.rowsWritten += 1;
        }

        if (chunk.length > 0) {
          plan.stream.write(chunk);
        }
      } catch (err) {
        logger.error(`Snapshot flush failed for ${symbol}`, err);
      }
    }
    this.lastFlushAt = timeStr;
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
