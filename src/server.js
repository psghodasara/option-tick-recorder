require('dotenv').config();
const express = require('express');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const logger = require('./logger');
const BrokerAdapter = require('./brokerAdapter');
const { TickRecorder, DATA_DIR } = require('./recorder');
const MarketScheduler = require('./scheduler');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, '..', 'public')));

const SCRIPTS_FILE = path.join(__dirname, '..', 'config', 'scripts.json');
const getScripts = () => JSON.parse(fs.readFileSync(SCRIPTS_FILE, 'utf8'));
const saveScripts = (list) => fs.writeFileSync(SCRIPTS_FILE, JSON.stringify(list, null, 2));

const broker = new BrokerAdapter();
const recorder = new TickRecorder(broker);
const scheduler = new MarketScheduler(recorder, getScripts);

app.get('/api/status', (req, res) => {
  res.json({
    istTime: logger.getIstParts().full,
    market: scheduler.isMarketOpenNow(),
    manualOverride: scheduler.manualOverride,
    recorder: recorder.getStatus()
  });
});

app.post('/api/control/:action', async (req, res) => {
  const { action } = req.params;
  if (action === 'start') {
    scheduler.manualOverride = true;
    await recorder.startSession(getScripts());
  } else if (action === 'stop') {
    scheduler.manualOverride = false;
    await recorder.stopSession({ compress: false });
  } else if (action === 'reload') {
    await recorder.stopSession({ compress: false });
    await recorder.startSession(getScripts());
  }
  res.json({ ok: true, status: recorder.getStatus() });
});

app.get('/api/scripts', (req, res) => res.json(getScripts()));

app.post('/api/scripts', (req, res) => {
  const list = getScripts();
  const item = {
    symbol: req.body.symbol.trim().toUpperCase(),
    enabled: req.body.enabled !== false,
    spotExchange: req.body.spotExchange || 'nse_cm',
    spotToken: req.body.spotToken.trim(),
    optExchange: req.body.optExchange || 'nse_fo',
    strikeStep: Number(req.body.strikeStep) || 50,
    strikeDepth: Number(req.body.strikeDepth) || 10,
    expiryMode: req.body.expiryMode || 'NEAREST_WEEKLY'
  };
  const idx = list.findIndex((s) => s.symbol === item.symbol);
  if (idx >= 0) list[idx] = item;
  else list.push(item);
  saveScripts(list);
  logger.info(`Saved script configuration for ${item.symbol}`);
  res.json(list);
});

app.delete('/api/scripts/:symbol', (req, res) => {
  const sym = req.params.symbol.toUpperCase();
  const list = getScripts().filter((s) => s.symbol !== sym);
  saveScripts(list);
  logger.info(`Removed script ${sym}`);
  res.json(list);
});

app.get('/api/holidays', (req, res) => res.json(scheduler.getHolidaysConfig()));

app.post('/api/holidays', (req, res) => {
  const cfg = scheduler.getHolidaysConfig();
  const date = req.body.date?.trim();
  if (date && !cfg.holidays.includes(date)) {
    cfg.holidays.push(date);
    cfg.holidays.sort();
    scheduler.saveHolidaysConfig(cfg);
    logger.info(`Added exchange holiday: ${date}`);
  }
  res.json(cfg);
});

app.delete('/api/holidays/:date', (req, res) => {
  const cfg = scheduler.getHolidaysConfig();
  cfg.holidays = cfg.holidays.filter((d) => d !== req.params.date);
  scheduler.saveHolidaysConfig(cfg);
  res.json(cfg);
});

app.get('/api/files', (req, res) => {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  const result = {};
  for (const scriptDir of fs.readdirSync(DATA_DIR)) {
    const fullDir = path.join(DATA_DIR, scriptDir);
    if (!fs.statSync(fullDir).isDirectory()) continue;
    result[scriptDir] = fs
      .readdirSync(fullDir)
      .filter((f) => f.endsWith('.csv') || f.endsWith('.csv.gz'))
      .sort()
      .reverse()
      .map((filename) => {
        const stat = fs.statSync(path.join(fullDir, filename));
        return {
          filename,
          date: filename.replace('.csv.gz', '').replace('.csv', ''),
          compressed: filename.endsWith('.gz'),
          sizeMB: (stat.size / (1024 * 1024)).toFixed(2)
        };
      });
  }
  res.json(result);
});

app.get('/api/download/:symbol/:date', (req, res) => {
  const symbol = req.params.symbol.replace(/[^A-Z0-9_-]/gi, '');
  const date = req.params.date.replace(/[^0-9-]/g, '');
  const rawPath = path.join(DATA_DIR, symbol, `${date}.csv`);
  const gzPath = path.join(DATA_DIR, symbol, `${date}.csv.gz`);

  res.setHeader('Content-Type', 'text/csv');
  res.setHeader('Content-Disposition', `attachment; filename="${symbol}_${date}.csv"`);

  if (fs.existsSync(rawPath)) {
    fs.createReadStream(rawPath).pipe(res);
  } else if (fs.existsSync(gzPath)) {
    fs.createReadStream(gzPath).pipe(zlib.createGunzip()).pipe(res);
  } else {
    res.status(404).send('File not found');
  }
});

app.get('/api/logs/:type', (req, res) => {
  const { dateStr } = logger.getIstParts();
  const target =
    req.params.type === 'error'
      ? path.join(logger.LOG_DIR, 'error.log')
      : path.join(logger.LOG_DIR, `recorder-${dateStr}.log`);
  if (!fs.existsSync(target)) return res.type('text/plain').send('No log entries yet.');
  const lines = fs.readFileSync(target, 'utf8').split('\n').slice(-150).join('\n');
  res.type('text/plain').send(lines);
});

const PORT = process.env.PORT || 3005;
app.listen(PORT, '::', () => {
  logger.info(`Option Tick Recorder UI listening on [::]:${PORT}`);
  scheduler.start();
});
