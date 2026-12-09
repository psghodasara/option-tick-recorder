const fs = require('fs');
const path = require('path');
const logger = require('./logger');

const HOLIDAY_FILE = path.join(__dirname, '..', 'config', 'holidays.json');

class MarketScheduler {
  constructor(recorder, getScriptsFn) {
    this.recorder = recorder;
    this.getScriptsFn = getScriptsFn;
    this.timer = null;
    this.manualOverride = false;
  }

  getHolidaysConfig() {
    return JSON.parse(fs.readFileSync(HOLIDAY_FILE, 'utf8'));
  }

  saveHolidaysConfig(cfg) {
    fs.writeFileSync(HOLIDAY_FILE, JSON.stringify(cfg, null, 2));
  }

  isMarketOpenNow() {
    const now = new Date();
    const { dateStr, timeStr } = logger.getIstParts(now);
    const hhmm = timeStr.slice(0, 5);
    const cfg = this.getHolidaysConfig();

    const special = (cfg.specialSessions || []).find((s) => s.date === dateStr);
    if (special) {
      return { open: hhmm >= special.start && hhmm < special.end, reason: special.label };
    }

    if ((cfg.holidays || []).includes(dateStr)) {
      return { open: false, reason: 'Exchange Holiday' };
    }

    const istDay = new Date(now.toLocaleString('en-US', { timeZone: 'Asia/Kolkata' })).getDay();
    if (istDay === 0 || istDay === 6) {
      return { open: false, reason: 'Weekend' };
    }

    const open = hhmm >= '09:15' && hhmm < '15:30';
    return { open, reason: open ? 'Regular Market Hours' : 'Outside Market Hours (09:15-15:30 IST)' };
  }

  start() {
    logger.info('MarketScheduler initialized (Asia/Kolkata)');
    this.timer = setInterval(() => this.evaluate(), 10000);
    this.evaluate();
  }

  async evaluate() {
    try {
    if (this.manualOverride) return;
    const status = this.isMarketOpenNow();

    if (status.open && !this.recorder.isRecording) {
      logger.info(`Market window active (${status.reason}) -> Starting recorder`);
      await this.recorder.startSession(this.getScriptsFn());
    } else if (!status.open && this.recorder.isRecording) {
      logger.info(`Market window ended (${status.reason}) -> Stopping & compressing`);
      await this.recorder.stopSession({ compress: true });
    }
    } catch (err) {
      logger.error('Scheduler evaluation error (will retry next tick)', err);
    }
  }
}

module.exports = MarketScheduler;
