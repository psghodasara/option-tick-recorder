const fs = require('fs');
const path = require('path');

const LOG_DIR = path.join(__dirname, '..', 'logs');
fs.mkdirSync(LOG_DIR, { recursive: true });

function getIstParts(date = new Date()) {
  const istStr = date.toLocaleString('en-GB', {
    timeZone: 'Asia/Kolkata',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false
  });
  const [dPart, tPart] = istStr.split(', ');
  const [dd, mm, yyyy] = dPart.split('/');
  return {
    dateStr: `${yyyy}-${mm}-${dd}`,
    timeStr: tPart,
    full: `${yyyy}-${mm}-${dd} ${tPart} IST`
  };
}

function writeLog(level, message, err = null) {
  const ist = getIstParts();
  let detail = '';
  if (err) {
    const apiBody = err.response?.data ? ` | API Response: ${JSON.stringify(err.response.data)}` : '';
    detail = ` | ${err.message || err}${apiBody}`;
  }
  const line = `[${ist.full}] [${level}] ${message}${detail}\n`;

  console.log(line.trim());

  const dailyFile = path.join(LOG_DIR, `recorder-${ist.dateStr}.log`);
  fs.appendFile(dailyFile, line, () => {});

  if (level === 'ERROR' || level === 'WARN') {
    const errFile = path.join(LOG_DIR, 'error.log');
    fs.appendFile(errFile, line, () => {});
  }
}

module.exports = {
  getIstParts,
  info: (msg) => writeLog('INFO', msg),
  warn: (msg, err) => writeLog('WARN', msg, err),
  error: (msg, err) => writeLog('ERROR', msg, err),
  LOG_DIR
};
