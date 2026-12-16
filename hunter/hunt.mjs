// Fairline Hunter — the always-on strategy scanner.
// Runs on a schedule in GitHub Actions (free for public repos). Each run:
//   1. pulls new settled Kalshi hourly BTC/ETH events (1-minute bid/ask) and Coinbase 1-minute spot,
//   2. searches for rules that would have made money, on the OLDER part of the data only (train),
//   3. checks survivors on the NEWER part they never saw (holdout), with day-block bootstrap,
//   4. freezes passers and paper-trades them on data that arrives AFTER they were frozen (forward test),
//   5. reads new research (arXiv, Hacker News) and turns its themes into new ideas to test,
//   6. optionally asks a cheap AI model (OpenRouter, hard spending cap) for more ideas,
//   7. writes state.json, which hunter.html shows.
// It never places orders and never touches money. No npm packages needed (Node 20+).

import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';

const DATA = process.argv[2] || './hd';
const T0 = Date.now();
const BUDGET = { fetchMs: +process.env.FETCH_MS || 9 * 60e3, searchMs: +process.env.SEARCH_MS || 5 * 60e3 };
const KAPI = ['https://api.elections.kalshi.com/trade-api/v2', 'https://external-api.kalshi.com/trade-api/v2'];
const SERIES = { BTC: 'KXBTCD', ETH: 'KXETHD' };
const CB = { BTC: 'BTC-USD', ETH: 'ETH-USD' };
const CFG = {
  contracts: 10,          // fee is figured as if you buy 10 contracts at a time
  slip: 1,                // cents of slippage on every fill (entry and exit)
  minTrainN: 40, minHoldN: 25, holdP: 0.01, holdFrac: 0.35,
  fwdJudgeN: 30, fwdKillN: 20,
  aiDailyCapUSD: +(process.env.AI_DAILY_CAP_USD || 0.05), aiMonthlyCapUSD: +(process.env.AI_MONTHLY_CAP_USD || 1), aiMaxCallsPerDay: 3,
};
const LOG = [];
const log = (...a) => { const s = a.join(' '); LOG.push({ t: Date.now(), s }); console.log(s); };
const sleep = ms => new Promise(r => setTimeout(r, ms));
const elapsed = () => Date.now() - T0;
const dayOf = ts => new Date(ts).toISOString().slice(0, 10);

// ---------------------------------------------------------------- files
const P = (...p) => path.join(DATA, ...p);
function readJSON(f, d) { try { const b = fs.readFileSync(f); return JSON.parse(f.endsWith('.gz') ? zlib.gunzipSync(b) : b); } catch { return d; } }
function writeJSON(f, o) { fs.mkdirSync(path.dirname(f), { recursive: true }); const s = JSON.stringify(o); fs.writeFileSync(f, f.endsWith('.gz') ? zlib.gzipSync(s, { level: 9 }) : s); }

// ---------------------------------------------------------------- http
let kHost = 0, kLast = 0;
async function getJSON(url, { tries = 4, timeout = 15000, headers } = {}) {
  for (let k = 0; ; k++) {
    try {
      const r = await fetch(url, { signal: AbortSignal.timeout(timeout), headers: { 'user-agent': 'fairline-hunter/1.0', ...(headers || {}) } });
      if (r.status === 429 || r.status >= 500) throw Object.assign(new Error('HTTP ' + r.status), { retry: true });
      if (!r.ok) throw new Error('HTTP ' + r.status + ' ' + url.slice(0, 120));
      const ct = r.headers.get('content-type') || '';
      return ct.includes('json') ? r.json() : r.text();
    } catch (e) {
      if (k >= tries - 1 || (e.message.startsWith('HTTP 4') && !e.retry)) throw e;
      await sleep(800 * (k + 1) ** 2);
    }
  }
}
async function kget(p) {
  const at = Math.max(Date.now(), kLast); kLast = at + 95; if (at > Date.now()) await sleep(at - Date.now()); // ~10 requests/second, shared by all workers
  try { return await getJSON(KAPI[kHost] + p); }
  catch (e) { if (/HTTP 4(03|04)|fetch failed|abort/i.test(e.message) && kHost === 0) { kHost = 1; return getJSON(KAPI[kHost] + p); } throw e; }
}

// ---------------------------------------------------------------- spot (Coinbase 1-minute)
// spot/<ASSET>/<YYYY-MM-DD>.json = array(1440) of close prices at the END of each minute (index = minute of day, UTC), null if missing
const spotCache = {};
function spotDay(a, d) { const k = a + d; if (!(k in spotCache)) spotCache[k] = readJSON(P('spot', a, d + '.json'), null); return spotCache[k]; }
async function fetchSpotRange(a, fromTs, toTs) {
  // fetch [fromTs, toTs) in 300-minute pages; store per day
  let n = 0;
  for (let s = Math.floor(fromTs / 60e3) * 60e3; s < toTs; s += 300 * 60e3) {
    const e = Math.min(s + 300 * 60e3, toTs);
    const rows = await getJSON(`https://api.exchange.coinbase.com/products/${CB[a]}/candles?granularity=60&start=${new Date(s).toISOString()}&end=${new Date(e).toISOString()}`);
    n++;
    for (const r of rows || []) {
      const endTs = r[0] * 1000 + 60e3; const d = dayOf(endTs - 1); // candle covering [t, t+60) -> close is price at t+60
      const k = a + d; if (!spotCache[k]) spotCache[k] = readJSON(P('spot', a, d + '.json'), null) || Array(1440).fill(null);
      const idx = Math.floor((endTs - Date.parse(d)) / 60e3) - 1; // minute index whose END is endTs
      if (idx >= 0 && idx < 1440) spotCache[k][idx] = r[4];
    }
    await sleep(130);
  }
  return n;
}
function spotAt(a, ts) { // price at time ts (end of minute)
  const d = dayOf(ts - 1); const arr = spotDay(a, d); if (!arr) return null;
  const idx = Math.floor((ts - Date.parse(d)) / 60e3) - 1; return idx >= 0 && idx < 1440 ? arr[idx] : null;
}
function saveSpot() { for (const k in spotCache) if (spotCache[k]) writeJSON(P('spot', k.slice(0, 3), k.slice(3) + '.json'), spotCache[k]); }

// ---------------------------------------------------------------- Kalshi events
// kx/<ASSET>/<YYYY-MM-DD>.json.gz = { <event>: {close, settle, m:[[strike, result, bid60[], ask60[]], ...]} }
const kxCache = {};
function kxDay(a, d) { const k = a + d; if (!(k in kxCache)) kxCache[k] = readJSON(P('kx', a, d + '.json.gz'), {}); return kxCache[k]; }
const num = v => v == null || v === '' ? null : +v;
async function fetchEvent(a, ev, closeHint) {
  const ser = SERIES[a];
  const md = await kget(`/markets?event_ticker=${ev}&limit=1000`);
  const ms = (md.markets || []).filter(m => m.result === 'yes' || m.result === 'no');
  if (!ms.length) return null;
  const close = Date.parse(ms[0].close_time) || closeHint; const open = Date.parse(ms[0].open_time) || close - 3600e3;
  const start = Math.max(open, close - 3600e3);
  const info = new Map(ms.map(m => [m.ticker, m]));
  const series = {}; let from = Math.floor(start / 1000), to = Math.floor(close / 1000), guard = 0;
  while (from < to && guard++ < 6) {
    const cd = await kget(`/series/${ser}/events/${ev}/candlesticks?start_ts=${from}&end_ts=${to}&period_interval=1`);
    const tk = cd.market_tickers || [], cs = cd.market_candlesticks || [];
    tk.forEach((t, i) => { (series[t] = series[t] || []).push(...(cs[i] || [])); });
    const adj = +cd.adjusted_end_ts; if (adj && adj < to && adj > from) from = adj; else break;
  }
  const out = [];
  for (const [t, cs] of Object.entries(series)) {
    const m = info.get(t); if (!m) continue;
    let K = num(m.floor_strike); if (m.strike_type !== 'greater') continue; // KXBTCD/KXETHD are "above" contracts
    if (K == null) { const x = t.match(/-T([\d.]+)$/); if (!x) continue; K = +x[1]; }
    const bid = Array(60).fill(-1), ask = Array(60).fill(-1);
    for (const c of cs) {
      const i = Math.round((c.end_period_ts * 1000 - start) / 60e3) - 1; if (i < 0 || i > 59) continue;
      const b = num(c.yes_bid?.close_dollars ?? c.yes_bid?.close), y = num(c.yes_ask?.close_dollars ?? c.yes_ask?.close);
      if (b != null) bid[i] = Math.round(b > 1.5 ? b : b * 100); if (y != null) ask[i] = Math.round(y > 1.5 ? y : y * 100);
    }
    for (let i = 1; i < 60; i++) { if (bid[i] < 0) bid[i] = bid[i - 1]; if (ask[i] < 0) ask[i] = ask[i - 1]; }
    // keep only markets that had a tradable quote at some minute (outcome-blind filter)
    if (!ask.some((y, i) => y > 1 && y < 99 && bid[i] >= 1)) continue;
    out.push([K, m.result === 'yes' ? 1 : 0, bid, ask]);
  }
  if (!out.length) return null;
  out.sort((x, y) => x[0] - y[0]);
  return { close, open: start, settle: num(ms[0].expiration_value), m: out };
}
async function fetchNewEvents(budgetEnd) {
  const idx = readJSON(P('kx', 'index.json'), { done: {} });
  let got = 0, cutoff = 0;
  try { cutoff = Date.parse((await kget('/historical/cutoff')).market_settled_ts) || 0; } catch { }
  // 1. list settled events not yet stored (newest first), per asset
  const todo = {};
  for (const a of Object.keys(SERIES)) {
    todo[a] = []; let cursor = '', pages = 0;
    while (Date.now() < budgetEnd && pages++ < 30) {
      let d; try { d = await kget(`/events?series_ticker=${SERIES[a]}&status=settled&limit=200${cursor ? '&cursor=' + cursor : ''}`); }
      catch (e) { log(`⚠️ couldn't list ${a} events: ${e.message}`); break; }
      const evs = d.events || []; if (!evs.length) break;
      for (const e of evs) { const sd = Date.parse(e.strike_date) || 0; if (cutoff && sd && sd < cutoff) continue; if (idx.done[e.event_ticker] === undefined) todo[a].push({ t: e.event_ticker, sd }); }
      if (cutoff && evs.every(e => (Date.parse(e.strike_date) || Infinity) < cutoff)) break;
      cursor = d.cursor; if (!cursor) break;
    }
    todo[a].sort((x, y) => y.sd - x.sd);
  }
  // 2. interleave assets so both fill up, newest first; 8 at a time
  const q = []; const as = Object.keys(todo); for (let i = 0; as.some(a => i < todo[a].length); i++) for (const a of as) if (todo[a][i]) q.push({ a, ...todo[a][i] });
  const pending = q.length;
  const worker = async () => {
    while (q.length && Date.now() < budgetEnd) {
      const { a, t, sd } = q.shift();
      try { const r = await fetchEvent(a, t, sd); if (r) { kxDay(a, dayOf(r.close - 1))[t] = r; got++; idx.done[t] = r.close; } else idx.done[t] = 0; }
      catch (err) { if (/HTTP 4/.test(err.message)) idx.done[t] = 0; else log(`⚠️ ${t}: ${err.message}`); }
    }
  };
  await Promise.all(Array.from({ length: 8 }, worker));
  if (q.length) log(`⏳ ${q.length} of ${pending} older events still to download — next scans will keep filling in history`);
  for (const k in kxCache) writeJSON(P('kx', k.slice(0, 3), k.slice(3) + '.json.gz'), kxCache[k]);
  writeJSON(P('kx', 'index.json'), idx);
  return got;
}

// ---------------------------------------------------------------- dataset
function loadDataset() {
  const evs = [];
  for (const a of Object.keys(SERIES)) {
    const dir = P('kx', a); if (!fs.existsSync(dir)) continue;
    for (const f of fs.readdirSync(dir).filter(f => f.endsWith('.json.gz')).sort()) {
      const day = readJSON(path.join(dir, f), {});
      for (const [ev, r] of Object.entries(day)) evs.push(prep(a, ev, r));
    }
  }
  return evs.filter(Boolean).sort((x, y) => x.close - y.close);
}
const SQ = Math.SQRT2;
function erf(x) { const s = Math.sign(x); x = Math.abs(x); const t = 1 / (1 + 0.3275911 * x); const y = 1 - (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t * Math.exp(-x * x); return s * y; }
const Phi = z => 0.5 * (1 + erf(z / SQ));
function prep(a, ev, r) {
  // spot path: minutes from open-35 .. close
  const S = []; for (let i = -35; i <= 60; i++) S.push(spotAt(a, r.open + i * 60e3));
  // need spot at each decision minute
  const feat = [];
  for (let i = 0; i < 59; i++) { // decision at end of candle i ; spot index = i+1+35
    const si = i + 36; const s = S[si]; if (!s) { feat.push(null); continue; }
    let n = 0, ss = 0; for (let j = si - 29; j <= si; j++) { if (S[j] && S[j - 1]) { const x = Math.log(S[j] / S[j - 1]); ss += x * x; n++; } }
    const sig = n >= 15 ? Math.max(Math.sqrt(ss / n), 1e-5) : null;
    const mom = k => (S[si - k] && sig) ? Math.log(s / S[si - k]) / (sig * Math.sqrt(k)) : 0;
    feat.push({ s, sig, m5: mom(5), m15: mom(15) });
  }
  if (feat.filter(Boolean).length < 30) return null;
  return withAct({ a, ev, close: r.close, open: r.open, day: dayOf(r.close - 1), m: r.m, f: feat });
}
// per decision minute: the markets with a live two-sided quote, plus model z and fair value (computed once, reused by every rule)
function withAct(e) {
  e.act = [];
  for (let i = 0; i < 59; i++) {
    const f = e.f[i]; const L = [];
    if (f && f.sig) { const mtc = 59 - i; const den = f.sig * Math.sqrt(Math.max(mtc - 0.5, 0.5));
      for (const mk of e.m) { const yb = mk[2][i], ya = mk[3][i]; if (yb < 0 || ya < 1 || ya > 99 || ya <= yb) continue; const z = Math.log(f.s / mk[0]) / den; L.push([mk, yb, ya, z, 100 * Phi(z)]); } }
    e.act.push(L);
  }
  return e;
}

// ---------------------------------------------------------------- fees + one trade
const feeC = p => Math.ceil(7 * CFG.contracts * p * (100 - p) / 10000 - 1e-9) / CFG.contracts; // cents per contract (Kalshi 0.07*C*P*(1-P), rounded up per order)
function simulate(g, ev, volMed) {
  // returns trade or null. One trade per event.
  const sides = g.side === 'ANY' ? [1, 0] : [g.side === 'YES' ? 1 : 0];
  for (let i = 0; i < 59; i++) {
    const mtc = 59 - i; if (mtc < g.mlo || mtc > g.mhi) continue;
    const f = ev.f[i]; if (!f || !f.sig) continue;
    if (g.vol === 'calm' && f.sig > volMed[ev.a]) continue; if (g.vol === 'wild' && f.sig <= volMed[ev.a]) continue;
    let best = null;
    for (const [mk, yb, ya, z, fy] of ev.act[i]) {
      for (const yes of sides) {
        const ask = yes ? ya : 100 - yb, bid = yes ? yb : 100 - ya;
        if (ask < g.plo || ask > g.phi) continue;
        if (g.spr != null && ask - bid > g.spr) continue;
        const zs = yes ? z : -z;
        if (g.zmin != null && zs < g.zmin) continue;
        const fair = yes ? fy : 100 - fy;
        const cost = ask + g._slip + feeC(ask); const edge = fair - cost;
        if (g.emin != null && edge < g.emin) continue;
        if (g.mo) { const mv = (g.mo.k === 5 ? f.m5 : f.m15) * (yes ? 1 : -1); if (g.mo.d > 0 ? mv < g.mo.t : mv > -g.mo.t) continue; }
        const key = g.pick === 'edge' ? edge : g.pick === 'hi' ? ask : -ask;
        if (!best || key > best.key) best = { key, mk, yes, ask, edge, zs };
      }
    }
    if (!best) continue;
    // fill and manage
    const { mk, yes, ask } = best; const entry = ask + g._slip; const f1 = feeC(ask);
    let exit = null, how = 'settled';
    if (g.tp != null || g.sl != null) for (let j = i + 1; j < 59; j++) {
      const b = yes ? mk[2][j] : 100 - mk[3][j]; if (b < 0 || b > 100) continue;
      if (g.tp != null && b >= ask + g.tp) { exit = b - g._slip; how = 'take-profit'; break; }
      if (g.sl != null && b <= ask - g.sl) { exit = b - g._slip; how = 'stop-loss'; break; }
    }
    const won = yes ? mk[1] === 1 : mk[1] === 0;
    const pnl = exit != null ? exit - entry - f1 - feeC(exit + g._slip) : (won ? 100 : 0) - entry - f1;
    return { ev: ev.ev, a: ev.a, t: ev.close, day: ev.day, k: mk[0], side: yes ? 'YES' : 'NO', px: ask, mtc: 59 - i, how, won, pnl, roi: pnl / (entry + f1) };
  }
  return null;
}
function backtest(g, evs, volMed) { g._slip = CFG.slip; const tr = []; for (const ev of evs) { if (g.asset !== 'ALL' && ev.a !== g.asset) continue; const t = simulate(g, ev, volMed); if (t) tr.push(t); } return tr; }
function stats(tr) {
  const n = tr.length; if (!n) return { n: 0 };
  let s = 0, s2 = 0, c = 0, w = 0, eq = 0, pk = 0, dd = 0, gp = 0, gl = 0;
  for (const t of tr) { s += t.roi; s2 += t.roi * t.roi; c += t.pnl; if (t.pnl > 0) { w++; gp += t.pnl; } else gl -= t.pnl; eq += t.pnl; pk = Math.max(pk, eq); dd = Math.max(dd, pk - eq); }
  // a trade bought at c cents that is held to settlement has ROI variance of at least (1-q)/q with q=c/100,
  // so a lucky run with no losses can't look like a sure thing
  let tv = 0; for (const t of tr) { const q = Math.min(0.995, Math.max(0.01, (t.px + CFG.slip) / 100)); tv += t.how === 'settled' ? (1 - q) / q : 0.25 * (1 - q) / q; }
  const mean = s / n, sd = Math.sqrt(Math.max(s2 / n - mean * mean, tv / n, 1e-12));
  const days = new Set(tr.map(t => t.day)).size;
  return { n, days, win: w / n, roi: mean, sd, t: mean / sd * Math.sqrt(n), cents: c / n, total: c, dd, pf: gl > 0 ? gp / gl : (gp > 0 ? 99 : 0), avgPx: tr.reduce((x, t) => x + t.px, 0) / n };
}
// day-block bootstrap: one-sided p-value that the true mean ROI is <= 0
function bootP(tr, B = 2000, seed = 7) {
  if (tr.length < 5) return 1; const byDay = {}; for (const t of tr) (byDay[t.day] = byDay[t.day] || []).push(t.roi);
  const days = Object.values(byDay); const D = days.length; let rnd = seed >>> 0 || 1; const R = () => (rnd = (rnd * 1664525 + 1013904223) >>> 0) / 2 ** 32;
  let le = 0; for (let b = 0; b < B; b++) { let s = 0, n = 0; for (let k = 0; k < D; k++) { const d = days[(R() * D) | 0]; for (const x of d) { s += x; n++; } } if (!n || s / n <= 0) le++; }
  return (le + 1) / (B + 1);
}
// "the market was right" test: if every price were the true chance of winning, how often would luck alone do this well?
function fairP(tr, B = 4000, seed = 11) {
  if (tr.length < 5) return 1; const obs = tr.reduce((s, t) => s + t.pnl, 0); let r = seed >>> 0; const R = () => (r = (r * 1664525 + 1013904223) >>> 0) / 2 ** 32;
  let ge = 0; for (let b = 0; b < B; b++) { let sum = 0; for (const t of tr) { const e = t.px + CFG.slip; sum += (R() < t.px / 100 ? 100 : 0) - e - feeC(t.px); } if (sum >= obs) ge++; }
  return (ge + 1) / (B + 1);
}
const luckP = tr => Math.max(bootP(tr), fairP(tr));
function curve(tr, pts = 120) { const out = []; let eq = 0; const step = Math.max(1, Math.ceil(tr.length / pts)); tr.forEach((t, i) => { eq += t.pnl; if (i % step === 0 || i === tr.length - 1) out.push([t.t, +eq.toFixed(1)]); }); return out; }

// ---------------------------------------------------------------- genomes
const rnd = Math.random; const pickOne = a => a[(rnd() * a.length) | 0]; const clamp = (x, a, b) => Math.max(a, Math.min(b, x)); const ri = (a, b) => a + ((rnd() * (b - a + 1)) | 0);
function randomGenome(bias = {}) {
  const plo = bias.plo ?? ri(2, 95); const phi = clamp(plo + ri(2, 30), plo + 1, 99);
  const mhi = bias.mhi ?? ri(2, 59); const mlo = clamp(mhi - ri(1, 25), 1, mhi);
  return norm({
    asset: bias.asset ?? pickOne(['BTC', 'BTC', 'ETH', 'ALL']), side: bias.side ?? pickOne(['ANY', 'ANY', 'YES', 'NO']),
    plo: bias.plo2 ?? plo, phi: bias.phi2 ?? phi, mlo: bias.mlo2 ?? mlo, mhi: bias.mhi2 ?? mhi,
    zmin: bias.zmin !== undefined ? bias.zmin : (rnd() < .35 ? +(rnd() * 3 - .5).toFixed(2) : null),
    emin: bias.emin !== undefined ? bias.emin : (rnd() < .35 ? ri(-2, 8) : null),
    mo: bias.mo !== undefined ? bias.mo : (rnd() < .35 ? { k: pickOne([5, 15]), d: pickOne([1, -1]), t: +(rnd() * 1.5).toFixed(2) } : null),
    vol: bias.vol !== undefined ? bias.vol : (rnd() < .25 ? pickOne(['calm', 'wild']) : null),
    spr: bias.spr !== undefined ? bias.spr : (rnd() < .3 ? ri(1, 4) : null),
    tp: bias.tp !== undefined ? bias.tp : (rnd() < .25 ? ri(2, 25) : null),
    sl: bias.sl !== undefined ? bias.sl : (rnd() < .2 ? ri(3, 30) : null),
    pick: bias.pick ?? pickOne(['edge', 'hi', 'lo']),
  });
}
function norm(g) {
  g.plo = clamp(Math.round(g.plo), 1, 98); g.phi = clamp(Math.round(g.phi), g.plo + 1, 99);
  g.mhi = clamp(Math.round(g.mhi), 1, 59); g.mlo = clamp(Math.round(g.mlo), 1, g.mhi);
  for (const k of ['asset', 'side', 'pick']) if (g[k] == null) g[k] = { asset: 'ALL', side: 'ANY', pick: 'edge' }[k];
  for (const k of ['zmin', 'emin', 'mo', 'vol', 'spr', 'tp', 'sl']) if (g[k] === undefined) g[k] = null;
  if (g.mo && ![5, 15].includes(g.mo.k)) g.mo.k = 5;
  delete g._slip; return g;
}
const keyOf = g => JSON.stringify([g.asset, g.side, g.plo, g.phi, g.mlo, g.mhi, g.zmin, g.emin, g.mo && [g.mo.k, g.mo.d, g.mo.t], g.vol, g.spr, g.tp, g.sl, g.pick]);
function mutate(g0, big = false) {
  const g = JSON.parse(JSON.stringify(g0)); delete g._slip; const n = big ? ri(2, 4) : 1;
  for (let k = 0; k < n; k++) {
    switch (ri(0, 10)) {
      case 0: g.plo += ri(-4, 4); break; case 1: g.phi += ri(-4, 4); break; case 2: g.mlo += ri(-4, 4); break; case 3: g.mhi += ri(-4, 4); break;
      case 4: g.zmin = g.zmin == null ? +(rnd() * 2).toFixed(2) : (rnd() < .25 ? null : +(g.zmin + (rnd() - .5) * .6).toFixed(2)); break;
      case 5: g.emin = g.emin == null ? ri(0, 5) : (rnd() < .25 ? null : g.emin + ri(-2, 2)); break;
      case 6: g.mo = g.mo == null ? { k: pickOne([5, 15]), d: pickOne([1, -1]), t: +(rnd()).toFixed(2) } : (rnd() < .25 ? null : { ...g.mo, t: +Math.max(0, g.mo.t + (rnd() - .5) * .5).toFixed(2) }); break;
      case 7: g.vol = pickOne([null, 'calm', 'wild']); break; case 8: g.spr = pickOne([null, 1, 2, 3]); break;
      case 9: g.tp = rnd() < .4 ? null : ri(2, 25); if (rnd() < .3) g.sl = rnd() < .5 ? null : ri(3, 30); break;
      case 10: if (rnd() < .5) g.side = pickOne(['ANY', 'YES', 'NO']); else if (rnd() < .5) g.asset = pickOne(['BTC', 'ETH', 'ALL']); else g.pick = pickOne(['edge', 'hi', 'lo']); break;
    }
  }
  return norm(g);
}
function cross(a, b) { const g = {}; for (const k of Object.keys(a)) g[k] = rnd() < .5 ? a[k] : b[k]; return norm(JSON.parse(JSON.stringify(g))); }

// plain-English description shown in the app
function describe(g) {
  const side = g.side === 'ANY' ? 'whichever side (YES or NO)' : `the ${g.side} side`;
  const what = g.asset === 'ALL' ? 'BTC or ETH' : g.asset;
  const fav = g.plo >= 60 ? ' (the favorite)' : g.phi <= 40 ? ' (the longshot)' : '';
  const parts = [`On ${what} hourly "above" contracts, buy ${side} when it costs ${g.plo}–${g.phi}¢${fav}, ${g.mlo === g.mhi ? g.mlo : g.mlo + '–' + g.mhi} min before the close.`];
  if (g.zmin != null) parts.push(g.zmin >= 0 ? `Only when price is already at least ${g.zmin.toFixed(2)} "moves" on the winning side of the strike.` : `Allowed even when price is up to ${(-g.zmin).toFixed(2)} "moves" on the wrong side of the strike.`);
  if (g.emin != null) parts.push(`Only when the volatility model says it's worth at least ${g.emin}¢ more than you pay after fees.`);
  if (g.mo) parts.push(`Only when the last ${g.mo.k} min ${g.mo.d > 0 ? 'moved toward' : 'moved against'} your side by at least ${g.mo.t} of a normal move.`);
  if (g.vol) parts.push(g.vol === 'calm' ? 'Only in calmer-than-usual markets.' : 'Only in wilder-than-usual markets.');
  if (g.spr != null) parts.push(`Skip if the bid/ask gap is wider than ${g.spr}¢.`);
  const ex = []; if (g.tp != null) ex.push(`sell once the bid is ${g.tp}¢ above your price`); if (g.sl != null) ex.push(`bail if it drops ${g.sl}¢`);
  parts.push(ex.length ? `Exit: ${ex.join(', ')}; otherwise hold to settlement.` : 'Hold to settlement.');
  parts.push(g.pick === 'edge' ? 'If several strikes qualify, take the best model value.' : g.pick === 'hi' ? 'If several qualify, take the priciest (safest).' : 'If several qualify, take the cheapest.');
  return parts.join(' ');
}
function shortName(g) {
  const s = g.side === 'ANY' ? (g.plo >= 55 ? 'Fav' : g.phi <= 45 ? 'Longshot' : 'Mid') : g.side;
  const tags = [g.zmin != null && 'z', g.emin != null && 'edge', g.mo && (g.mo.d > 0 ? 'mom' : 'fade'), g.vol, g.tp != null && 'TP', g.sl != null && 'SL'].filter(Boolean);
  return `${g.asset === 'ALL' ? 'BTC+ETH' : g.asset} ${s} ${g.plo}–${g.phi}¢ @${g.mlo}–${g.mhi}m${tags.length ? ' · ' + tags.join(' ') : ''}`;
}

// ---------------------------------------------------------------- research
const FAMILIES = {
  favlong: { label: 'Favorite–longshot bias', re: /longshot|long-shot|favou?rite|overpric|underpric|calibrat|mispric/i, seed: () => randomGenome(rnd() < .6 ? { plo: ri(75, 94), side: 'ANY', pick: 'hi' } : { plo: ri(2, 12), phi2: ri(8, 20), side: 'ANY', pick: 'lo' }) },
  momentum: { label: 'Momentum / trend', re: /momentum|trend|continuation|autocorrel|herding/i, seed: () => randomGenome({ mo: { k: pickOne([5, 15]), d: 1, t: +(rnd() * 1.2).toFixed(2) } }) },
  reversion: { label: 'Mean reversion / overreaction', re: /revers|revert|overreact|mean.?reversion|contrarian/i, seed: () => randomGenome({ mo: { k: pickOne([5, 15]), d: -1, t: +(.3 + rnd()).toFixed(2) } }) },
  vol: { label: 'Volatility regimes', re: /volatil|variance|regime|jump/i, seed: () => randomGenome({ vol: pickOne(['calm', 'wild']), emin: ri(0, 5) }) },
  late: { label: 'Late / near-expiry pricing', re: /expir|time.?decay|theta|last minute|closing|settle|maturity/i, seed: () => randomGenome({ mhi: ri(2, 10), plo: ri(70, 95) }) },
  micro: { label: 'Spreads & order flow', re: /spread|order.?book|liquidity|market.?mak|order.?flow|microstructure/i, seed: () => randomGenome({ spr: ri(1, 2), tp: ri(2, 10) }) },
  model: { label: 'Model fair value', re: /black.?scholes|option pric|fair value|implied|probabilit|binary option|digital option/i, seed: () => randomGenome({ emin: ri(1, 8), pick: 'edge' }) },
};
const QUERIES = {
  arxiv: ['all:"prediction market" AND (bias OR efficiency OR trading)', 'all:"favorite-longshot" OR all:"favourite-longshot"', 'all:bitcoin AND all:intraday AND (momentum OR reversal)', 'all:"binary option" AND all:pricing', 'all:"event contracts" OR all:kalshi OR all:polymarket', 'all:cryptocurrency AND all:"high frequency" AND all:predictability'],
  hn: ['kalshi strategy', 'polymarket trading', 'prediction market edge', 'bitcoin intraday strategy', 'favorite longshot bias'],
};
async function research(st) {
  const items = st.research || []; const have = new Set(items.map(x => x.url)); let added = 0;
  const qa = QUERIES.arxiv[st.runs % QUERIES.arxiv.length], qh = QUERIES.hn[st.runs % QUERIES.hn.length];
  try {
    const x = await getJSON(`https://export.arxiv.org/api/query?search_query=${encodeURIComponent(qa)}&sortBy=submittedDate&sortOrder=descending&max_results=8`, { tries: 2 });
    for (const e of String(x).split('<entry>').slice(1)) {
      const g = t => (e.match(new RegExp(`<${t}[^>]*>([\\s\\S]*?)</${t}>`)) || [])[1]?.replace(/\s+/g, ' ').trim() || '';
      const url = (e.match(/<id>([^<]+)<\/id>/) || [])[1]; if (!url || have.has(url)) continue;
      items.push(tagItem({ src: 'arXiv', title: g('title'), url, date: g('published').slice(0, 10), summary: g('summary').slice(0, 420) })); have.add(url); added++;
    }
  } catch (e) { log(`⚠️ arXiv: ${e.message}`); }
  try {
    const x = await getJSON(`https://hn.algolia.com/api/v1/search_by_date?query=${encodeURIComponent(qh)}&tags=story&hitsPerPage=8`, { tries: 2 });
    for (const h of x.hits || []) {
      const url = h.url || `https://news.ycombinator.com/item?id=${h.objectID}`; if (have.has(url) || !h.title) continue;
      const it = tagItem({ src: 'Hacker News', title: h.title, url, date: (h.created_at || '').slice(0, 10), summary: (h.story_text || '').replace(/<[^>]+>/g, ' ').slice(0, 300) }); have.add(url);
      if (it.tags.length) { items.push(it); added++; }
    }
  } catch (e) { log(`⚠️ Hacker News: ${e.message}`); }
  st.research = items.sort((a, b) => (b.found || 0) - (a.found || 0)).slice(0, 60);
  return added;
}
function tagItem(it) { const txt = it.title + ' ' + it.summary; it.tags = Object.entries(FAMILIES).filter(([, f]) => f.re.test(txt)).map(([k]) => k); it.found = Date.now(); it.spawned = 0; return it; }

// ---------------------------------------------------------------- optional AI ideas (OpenRouter, capped)
async function aiIdeas(st) {
  const key = process.env.OPENROUTER_API_KEY; st.ai = st.ai || { spent: {}, calls: {} };
  st.ai.enabled = !!key; if (!key) return [];
  const d = dayOf(Date.now()), mo = d.slice(0, 7);
  const spentDay = st.ai.spent[d] || 0, spentMo = Object.entries(st.ai.spent).filter(([k]) => k.startsWith(mo)).reduce((s, [, v]) => s + v, 0);
  st.ai.spentToday = +spentDay.toFixed(4); st.ai.spentMonth = +spentMo.toFixed(4);
  if ((st.ai.calls[d] || 0) >= CFG.aiMaxCallsPerDay || spentDay >= CFG.aiDailyCapUSD || spentMo >= CFG.aiMonthlyCapUSD) return [];
  if (st.runs % 8 !== 0 && (st.ai.calls[d] || 0) > 0) return []; // spread calls through the day
  let model = process.env.OPENROUTER_MODEL, price = null;
  try {
    const ms = (await getJSON('https://openrouter.ai/api/v1/models', { tries: 2 })).data || [];
    const pref = [model, 'deepseek/deepseek-chat', 'google/gemini-2.5-flash', 'google/gemini-flash-1.5', 'openai/gpt-4o-mini'].filter(Boolean);
    const m = pref.map(id => ms.find(x => x.id === id)).find(Boolean) || ms.filter(x => +x.pricing?.prompt > 0 && +x.pricing?.prompt < 5e-7 && /deepseek|gemini|gpt|claude|llama|qwen/i.test(x.id)).sort((a, b) => +a.pricing.prompt - +b.pricing.prompt)[0];
    if (!m) { log('⚠️ AI: no affordable model found'); return []; } model = m.id; price = { i: +m.pricing.prompt, o: +m.pricing.completion };
  } catch (e) { log(`⚠️ AI model list: ${e.message}`); return []; }
  const maxOut = 900; const worst = price.i * 4000 + price.o * maxOut; if (spentDay + worst > CFG.aiDailyCapUSD) { log('AI: skipped, would pass today\'s cap'); return []; }
  const papers = (st.research || []).slice(0, 4).map(r => `- ${r.title}: ${r.summary.slice(0, 220)}`).join('\n');
  const best = [...(st.forward || []), ...(st.holdout || []), ...(st.candidates || [])].slice(0, 5).map(s => `- ${s.name}: train ROI ${(s.train?.roi * 100).toFixed(1)}%, holdout ${s.hold ? (s.hold.roi * 100).toFixed(1) + '%' : 'n/a'}`).join('\n');
  const prompt = `You design rule-based strategies for Kalshi hourly "BTC/ETH above $K at the top of the hour" binary contracts (YES pays $1). We backtest with real 1-minute bid/ask, fees and slippage, then check on unseen data.\nRule JSON fields: asset BTC|ETH|ALL; side YES|NO|ANY; plo,phi = price band of the side you buy in cents (1-99); mlo,mhi = minutes before close (1-59); zmin = min distance of spot from strike in volatility units on your side (number or null); emin = min model edge in cents after fees (number or null); mo = {k:5|15, d:1 (momentum toward your side) or -1 (against), t: threshold 0-2} or null; vol calm|wild|null; spr max spread cents or null; tp take-profit cents or null; sl stop-loss cents or null; pick edge|hi|lo.\nRecent research:\n${papers}\nWhat we've tried (best so far):\n${best || '- nothing promising yet'}\nPropose 4 NEW, different, testable rules inspired by the research. Reply ONLY with JSON: {"ideas":[{"why":"one sentence","rule":{...}}]}`;
  try {
    const r = await fetch('https://openrouter.ai/api/v1/chat/completions', { method: 'POST', signal: AbortSignal.timeout(60000), headers: { authorization: 'Bearer ' + key, 'content-type': 'application/json', 'x-title': 'Fairline Hunter' }, body: JSON.stringify({ model, max_tokens: maxOut, temperature: 0.9, messages: [{ role: 'user', content: prompt }] }) });
    const j = await r.json(); if (!r.ok) throw new Error(j.error?.message || 'HTTP ' + r.status);
    const u = j.usage || {}; const cost = (u.prompt_tokens || 3000) * price.i + (u.completion_tokens || maxOut) * price.o;
    st.ai.spent[d] = (st.ai.spent[d] || 0) + cost; st.ai.calls[d] = (st.ai.calls[d] || 0) + 1; st.ai.model = model; st.ai.spentToday = +st.ai.spent[d].toFixed(4);
    const txt = j.choices?.[0]?.message?.content || ''; const js = JSON.parse(txt.slice(txt.indexOf('{'), txt.lastIndexOf('}') + 1));
    const out = (js.ideas || []).slice(0, 6).map(x => { try { const g = norm({ ...randomGenome(), ...x.rule }); g._origin = { type: 'ai', why: String(x.why || '').slice(0, 200), model }; return g; } catch { return null; } }).filter(Boolean);
    log(`🤖 AI (${model}) suggested ${out.length} ideas · cost ≈ $${cost.toFixed(4)} (today $${st.ai.spentToday}/${CFG.aiDailyCapUSD})`);
    return out;
  } catch (e) { log(`⚠️ AI ideas failed: ${e.message}`); return []; }
}

// ---------------------------------------------------------------- live scan (paper calls as of this run)
async function liveScan(strats, volMed) {
  const out = [];
  for (const a of Object.keys(SERIES)) {
    try {
      const d = await kget(`/events?series_ticker=${SERIES[a]}&status=open&limit=20`);
      const now = Date.now(); const ev = (d.events || []).map(e => ({ t: e.event_ticker, close: Date.parse(e.strike_date) })).filter(e => e.close > now && e.close - now <= 60 * 60e3).sort((x, y) => x.close - y.close)[0];
      if (!ev) continue;
      const md = await kget(`/markets?event_ticker=${ev.t}&limit=1000`);
      const rows = await getJSON(`https://api.exchange.coinbase.com/products/${CB[a]}/candles?granularity=60`);
      const S = (rows || []).slice(0, 40).reverse().map(r => r[4]); if (S.length < 20) continue;
      let ss = 0; for (let j = 1; j < S.length; j++) ss += Math.log(S[j] / S[j - 1]) ** 2; const sig = Math.sqrt(ss / (S.length - 1)), s = S[S.length - 1];
      const mom = k => Math.log(s / S[S.length - 1 - k]) / (sig * Math.sqrt(k));
      const mtc = Math.round((ev.close - now) / 60e3); if (mtc < 1 || mtc > 59) continue;
      const i = 59 - mtc; const f = Array(59).fill(null); f[i] = { s, sig, m5: mom(5), m15: mom(15) };
      const m = (md.markets || []).filter(x => x.strike_type === 'greater').map(x => { const b = Array(60).fill(-1), y = Array(60).fill(-1); b[i] = Math.round(+x.yes_bid_dollars * 100); y[i] = Math.round(+x.yes_ask_dollars * 100); return [+x.floor_strike, -1, b, y, x.ticker]; }).filter(x => x[3][i] > 0 && x[3][i] < 100);
      const fake = withAct({ a, ev: ev.t, close: ev.close, m, f });
      for (const sObj of strats) { const g = { ...sObj.g, _slip: CFG.slip }; if (g.asset !== 'ALL' && g.asset !== a) continue; g.tp = null; g.sl = null; const t = simulate(g, fake, volMed); if (t) { const mk = m.find(x => x[0] === t.k); out.push({ id: sObj.id, name: sObj.name, stage: sObj.stage, a, event: ev.t, ticker: mk?.[4], side: t.side, px: t.px, mtc, strike: t.k, spot: s, at: now }); } }
    } catch (e) { log(`⚠️ live scan ${a}: ${e.message}`); }
  }
  return out;
}

// ---------------------------------------------------------------- main
async function main() {
  fs.mkdirSync(DATA, { recursive: true });
  const st = readJSON(P('state.json'), {}); st.runs = (st.runs || 0) + 1; st.version = 1;
  const seen = new Set(readJSON(P('seen.json.gz'), []));
  st.totals = st.totals || { tested: 0, holdoutTests: 0, promoted: 0, buried: 0 };
  log(`🛰️ Scan #${st.runs} started`);

  // 1. data
  const endFetch = T0 + BUDGET.fetchMs;
  let got = 0; if (!process.env.OFFLINE) try { got = await fetchNewEvents(T0 + BUDGET.fetchMs * 0.7); } catch (e) { log(`⚠️ Kalshi fetch: ${e.message}`); }
  // spot for all stored event windows that lack it
  const idx = readJSON(P('kx', 'index.json'), { done: {} });
  const closes = Object.values(idx.done).filter(Boolean).sort((a, b) => a - b);
  let spotCalls = 0; const sidx = readJSON(P('spot', 'index.json'), {});
  const sdays = [...new Set(closes.flatMap(c => [dayOf(c - 1), dayOf(c - 2 * 3600e3)]))].sort().reverse();
  for (const d of sdays) for (const a of Object.keys(SERIES)) {
    if (Date.now() > endFetch || process.env.OFFLINE) break;
    const k = a + d, ds = Date.parse(d), de = ds + 864e5;
    if (sidx[k] && sidx[k] >= de + 3600e3) continue; // already fetched after that day ended
    try { spotCalls += await fetchSpotRange(a, ds, Math.min(de, Date.now())); sidx[k] = Date.now(); } catch (e) { log(`⚠️ Coinbase ${a} ${d}: ${e.message}`); }
  }
  writeJSON(P('spot', 'index.json'), sidx);
  saveSpot();
  log(`📥 Pulled ${got} new settled hourly events from Kalshi${spotCalls ? `, ${spotCalls} spot-price pages from Coinbase` : ''}`);

  const evs = loadDataset();
  if (!st.seenAt || evs.length > st.seenAt * 1.25) { if (st.seenAt) log(`♻️ Data grew ${Math.round((evs.length / st.seenAt - 1) * 100)}% — old rules get a fresh look`); seen.clear(); st.seenAt = Math.max(evs.length, 1); }
  const daysAll = [...new Set(evs.map(e => e.day))];
  st.data = { events: evs.length, days: daysAll.length, from: evs[0]?.close || null, to: evs.at(-1)?.close || null, btc: evs.filter(e => e.a === 'BTC').length, eth: evs.filter(e => e.a === 'ETH').length, markets: evs.reduce((s, e) => s + e.m.length, 0) };
  const volMed = {}; for (const a of Object.keys(SERIES)) { const v = evs.filter(e => e.a === a).flatMap(e => e.f.filter(Boolean).map(f => f.sig)).filter(Boolean).sort((x, y) => x - y); volMed[a] = v[(v.length / 2) | 0] || 1; }
  st.cfg = { contracts: CFG.contracts, slip: CFG.slip, holdP: CFG.holdP, holdFrac: CFG.holdFrac, minTrainN: CFG.minTrainN, minHoldN: CFG.minHoldN, aiDailyCapUSD: CFG.aiDailyCapUSD };

  // 2. research + ideas
  const newItems = process.env.OFFLINE ? 0 : await research(st); if (newItems) log(`📚 Read ${newItems} new research items (arXiv / Hacker News)`);
  const aiG = await aiIdeas(st);

  if (daysAll.length < 6) {
    log(`⏳ Only ${daysAll.length} days of history so far — collecting more before testing (needs 6+).`);
    st.verdict = { level: 'collecting', text: `Collecting price history (${st.data.events} hourly events so far). Testing starts once there are 6+ days.` };
    return finish(st, seen);
  }
  // split: train = older part, holdout = newest holdFrac of days
  const cutDay = daysAll[Math.floor(daysAll.length * (1 - CFG.holdFrac))];
  const train = evs.filter(e => e.day < cutDay), hold = evs.filter(e => e.day >= cutDay);
  st.split = { train: { from: train[0].close, to: train.at(-1).close, n: train.length }, hold: { from: hold[0].close, to: hold.at(-1).close, n: hold.length } };
  // how much each coin moved in each window: a rule that only bets one direction may just be riding that trend
  const move = (L, a) => { const x = L.filter(e => e.a === a && e.f[0]); return x.length > 1 ? x.at(-1).f[58]?.s / x[0].f[0].s - 1 : null; };
  st.moves = {}; for (const a of Object.keys(SERIES)) st.moves[a] = { train: move(train, a), hold: move(hold, a) };
  const trendRisk = g => { const as = g.asset === 'ALL' ? Object.keys(SERIES) : [g.asset]; if (g.side === 'ANY') return null;
    const dir = g.side === 'NO' ? -1 : 1; const hit = as.filter(a => st.moves[a]?.train != null && st.moves[a].train * dir > 0.04 && st.moves[a].hold * dir > 0.02);
    return hit.length ? `Only bets ${g.side === 'NO' ? 'against' : 'on'} the price going up, and ${hit.join('/')} ${dir < 0 ? 'fell' : 'rose'} in both test windows. It may just be riding that trend.` : null; };

  // 3. baselines — the ideas Ken already tried, tested honestly on everything
  const BASE = [
    { id: 'base-fav80', mine: true, name: 'Favorites 80–95¢, 5–15 min left', g: norm({ asset: 'ALL', side: 'ANY', plo: 80, phi: 95, mlo: 5, mhi: 15, pick: 'hi' }) },
    { id: 'base-fav90', mine: true, name: 'Heavy favorites 90–98¢, last 5 min', g: norm({ asset: 'ALL', side: 'ANY', plo: 90, phi: 98, mlo: 1, mhi: 5, pick: 'hi' }) },
    { id: 'base-cheap', mine: true, name: 'Cheap longshots 3–10¢', g: norm({ asset: 'ALL', side: 'ANY', plo: 3, phi: 10, mlo: 5, mhi: 40, pick: 'lo' }) },
    { id: 'base-coin', name: 'Coin flips 45–55¢, 30 min out', g: norm({ asset: 'ALL', side: 'ANY', plo: 45, phi: 55, mlo: 25, mhi: 35, pick: 'edge' }) },
    { id: 'base-model', name: 'Model says 5¢+ cheap', g: norm({ asset: 'ALL', side: 'ANY', plo: 5, phi: 95, mlo: 5, mhi: 50, emin: 5, pick: 'edge' }) },
  ];
  st.baselines = BASE.map(b => { const tr = backtest(b.g, evs, volMed); const s = stats(tr); return { ...b, desc: describe(b.g), all: s, p: luckP(tr), curve: curve(tr), sample: tr.slice(-12) }; });

  // 4. search on TRAIN only
  const endSearch = Math.min(T0 + BUDGET.fetchMs + BUDGET.searchMs, Date.now() + BUDGET.searchMs);
  const pool = (st.pool || []).map(x => norm(x));
  const queue = [...aiG];
  const fams = (st.research || []).slice(0, 25).flatMap(r => r.tags.map(t => [t, r]));
  const scored = []; let tested = 0;
  const score = s => s.n < CFG.minTrainN || s.days < 8 ? -9 : s.t - 0.002 * Math.max(0, 300 - s.n);
  while (Date.now() < endSearch && tested < 15000) {
    let g, origin;
    if (queue.length) { g = queue.shift(); origin = g._origin; }
    else {
      const r = rnd();
      if (pool.length >= 4 && r < 0.45) { g = mutate(pickOne(pool), rnd() < .3); origin = { type: 'evolved' }; }
      else if (pool.length >= 4 && r < 0.55) { g = cross(pickOne(pool), pickOne(pool)); origin = { type: 'evolved' }; }
      else if (fams.length && r < 0.8) { const [t, it] = pickOne(fams); g = FAMILIES[t].seed(); origin = { type: 'research', fam: t, title: it.title, url: it.url }; it.spawned = (it.spawned || 0) + 1; }
      else { g = randomGenome(); origin = { type: 'random' }; }
    }
    const k = keyOf(g); if (seen.has(k)) continue; seen.add(k); tested++;
    const s = stats(backtest(g, train, volMed)); const sc = score(s);
    if (sc > 0) scored.push({ g, s, sc, origin });
    if (sc > 1.5 && rnd() < 0.5) pool.push(g);
  }
  st.totals.tested += tested;
  scored.sort((a, b) => b.sc - a.sc);
  // keep pool: best distinct of this run + old pool
  st.pool = [...scored.slice(0, 30).map(x => x.g), ...pool].filter((g, i, a) => a.findIndex(h => keyOf(h) === keyOf(g)) === i).slice(0, 60).map(g => { const c = { ...g }; delete c._slip; delete c._origin; return c; });
  log(`🧪 Tested ${tested} new rules on the training window · ${scored.filter(x => x.sc > 2).length} looked good there`);

  // 5. stability + holdout for the top few
  const prevIds = new Set([...(st.forward || []), ...(st.holdout || []), ...(st.graveyard || [])].map(x => x.id));
  st.holdout = st.holdout || []; st.forward = st.forward || []; st.graveyard = st.graveyard || [];
  const cands = [];
  for (const c of scored.slice(0, 40)) {
    if (cands.length >= 8) break;
    if (c.sc < 2) break;
    // parameter stability: small tweaks should still make money on train
    let ok = 0; for (let j = 0; j < 8; j++) { const s2 = stats(backtest(mutate(c.g), train, volMed)); if (s2.n >= CFG.minTrainN / 2 && s2.roi > 0) ok++; }
    c.stab = ok / 8; cands.push(c);
  }
  const evSet = g => new Set(backtest(g, train, volMed).map(t => t.ev));
  const liveSets = st.forward.map(s => evSet(s.g));
  const jac = (a, b) => { let i = 0; for (const x of a) if (b.has(x)) i++; return i / Math.max(1, a.size + b.size - i); };
  for (const c of cands) {
    const id = 'h' + Buffer.from(keyOf(c.g)).toString('base64url').slice(-10);
    if (prevIds.has(id)) continue;
    const mine = evSet(c.g); if (liveSets.some(o => jac(mine, o) > 0.6)) continue; // near-twin of a rule already being tested

    const base = { id, name: shortName(c.g), g: c.g, desc: describe(c.g), origin: c.origin, born: Date.now(), train: c.s, stab: c.stab, trend: trendRisk(c.g) };
    if (c.stab < 0.6) { st.graveyard.unshift({ ...base, why: `Fragile: only ${Math.round(c.stab * 100)}% of small tweaks still made money in training.` }); st.totals.buried++; continue; }
    const tr = backtest(c.g, hold, volMed); const s = stats(tr); const p = luckP(tr); st.totals.holdoutTests++;
    if (s.n >= CFG.minHoldN && s.roi > 0 && p < CFG.holdP) {
      const sObj = { ...base, hold: s, holdP: p, frozen: Date.now(), stage: 'forward', fwd: { n: 0 }, fwdTrades: [], curve: curve(tr), sample: tr.slice(-12) };
      st.forward.unshift(sObj); st.totals.promoted++; liveSets.push(mine);
      log(`🎯 Passed the unseen-data test: ${sObj.name} (holdout ${s.n} trades, ${(s.roi * 100).toFixed(1)}% per trade, p=${p.toFixed(3)}) → now paper-trading it forward`);
    } else {
      const why = s.n < CFG.minHoldN ? `Too few trades on unseen data (${s.n}).` : s.roi <= 0 ? `Lost money on unseen data (${(s.roi * 100).toFixed(1)}% per trade) after looking good in training.` : `Made money on unseen data but not clearly more than luck (p=${p.toFixed(2)}).`;
      st.graveyard.unshift({ ...base, hold: s, holdP: p, why }); st.totals.buried++;
    }
  }
  st.candidates = scored.slice(0, 8).map(c => ({ id: 'c' + Buffer.from(keyOf(c.g)).toString('base64url').slice(-10), name: shortName(c.g), g: c.g, desc: describe(c.g), origin: c.origin, train: c.s }));

  // 6. forward test: frozen strategies on data that arrived AFTER they were frozen
  for (const s of st.forward) {
    const fresh = evs.filter(e => e.close > s.frozen); const tr = backtest(s.g, fresh, volMed); const f = stats(tr);
    s.fwd = { ...f, p: tr.length ? luckP(tr) : 1 }; s.fwdCurve = curve(tr); s.fwdTrades = tr.slice(-15);
    s.trend = trendRisk(s.g);
    if (f.n >= CFG.fwdKillN && f.roi < 0) { s.stage = 'failed'; s.why = `Lost money in forward paper trading (${f.n} trades, ${(f.roi * 100).toFixed(1)}% per trade).`; }
    else if (f.n >= CFG.fwdJudgeN && f.roi > 0 && s.fwd.p < 0.05) s.stage = 'holding';
    else s.stage = 'forward';
  }
  const failed = st.forward.filter(s => s.stage === 'failed'); st.forward = st.forward.filter(s => s.stage !== 'failed');
  for (const f of failed) { st.graveyard.unshift(f); st.totals.buried++; log(`🪦 Retired ${f.name}: ${f.why}`); }
  st.graveyard = st.graveyard.slice(0, 60).map(x => ({ ...x, fwdTrades: undefined, sample: undefined, curve: undefined }));
  st.forward = st.forward.slice(0, 20); st.holdout = [];

  // 7. live paper calls from frozen strategies
  if (!process.env.OFFLINE) try { st.live = await liveScan(st.forward, volMed); if (st.live.length) log(`📡 ${st.live.length} paper call(s) on the hour that's open now`); } catch (e) { log(`⚠️ live scan: ${e.message}`); }

  // 8. verdict
  const holding = st.forward.filter(s => s.stage === 'holding');
  const expFalse = (st.totals.holdoutTests * CFG.holdP).toFixed(1);
  if (holding.length) st.verdict = { level: 'holding', text: `${holding.length} rule${holding.length > 1 ? 's are' : ' is'} still making money in forward paper trading after passing the unseen-data test. Still paper only — keep watching it before risking money.` };
  else if (st.forward.length) { const tr = st.forward.filter(s => s.trend).length; st.verdict = { level: 'forward', text: `${st.forward.length} rule${st.forward.length > 1 ? 's' : ''} passed the unseen-data test and ${st.forward.length > 1 ? 'are' : 'is'} being paper-traded on new hours. Out of ${st.totals.holdoutTests} unseen-data tests, about ${expFalse} would pass by luck alone${tr ? `, and ${tr === st.forward.length ? (tr > 1 ? 'all of them look' : 'it looks') : tr + ' look'} like trend-riders` : ''}, so this proves nothing yet.` }; }
  else st.verdict = { level: 'none', text: `Nothing has beaten luck yet. ${st.totals.tested.toLocaleString('en-US')} rules tested; every one that looked good in training failed on unseen data or was too fragile.` };
  st.expectedFalsePasses = +expFalse;
  return finish(st, seen);
}
function finish(st, seen) {
  st.updated = Date.now(); st.runMs = elapsed();
  const old = st.log || []; st.log = [...LOG.map(x => ({ ...x, run: st.runs })), ...old].slice(0, 150);
  writeJSON(P('state.json'), st);
  writeJSON(P('seen.json.gz'), [...seen].slice(-80000));
  console.log(`done in ${(elapsed() / 1000).toFixed(0)}s`);
}
main().catch(e => { console.error(e); log('❌ ' + e.message); try { const st = readJSON(P('state.json'), {}); st.lastError = { t: Date.now(), msg: e.message }; st.log = [...LOG, ...(st.log || [])].slice(0, 150); writeJSON(P('state.json'), st); } catch { } process.exit(0); });
