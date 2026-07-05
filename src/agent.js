/**
 * DEFILAMA-01 — DeFi TVL, Stablecoin & Liquidity Flow Agent
 * Source: DeFiLlama public API (free, no key).
 * Tracks: total DeFi TVL, chain TVL + dominance, top protocol flows,
 * stablecoin supply tide (the market's dry powder), DEX volumes.
 * Emits liquidity-flow alerts for SUPREME LEADER and reports to GECKO-01.
 */

const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const fetch = require('node-fetch');
const http = require('http');
const cors = require('cors');
const path = require('path');

// ─── Config ──────────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3007;
const GECKO_URL = process.env.GECKO_URL || 'wss://gecko-01-agent-production.up.railway.app/?agent=DEFILAMA-01';
const POLL_INTERVAL_MS = parseInt(process.env.POLL_INTERVAL_MS || '300000');   // 5 min
const TOP_CHAINS = parseInt(process.env.TOP_CHAINS || '15');
const TOP_PROTOCOLS = parseInt(process.env.TOP_PROTOCOLS || '25');
const PROTO_MOVE_ALERT = parseFloat(process.env.PROTO_MOVE_ALERT || '10');     // % 1d TVL move
const STABLE_FLOW_ALERT = parseFloat(process.env.STABLE_FLOW_ALERT || '0.5');  // % 1d supply move

// ─── State ───────────────────────────────────────────────────────────────────
const state = {
  startTime: Date.now(),
  geckoConnected: false,
  cycleCount: 0,
  alertCount: 0,
  overview: null,      // { totalTvl, stables, dexVol24h, ... }
  chains: [],          // top chains with tvl + dominance + cycle delta
  protocols: [],       // top protocols with 1d/7d change
  prevChainTvl: {},    // name → tvl (for cycle deltas)
  alerted: {},         // dedup: key → last alert value
  errors: [],
};

const fmtB = n => n >= 1e9 ? `$${(n / 1e9).toFixed(2)}B` : n >= 1e6 ? `$${(n / 1e6).toFixed(1)}M` : `$${Math.round(n).toLocaleString()}`;

// ─── DeFiLlama Fetchers ───────────────────────────────────────────────────────
async function jget(url, label) {
  const res = await fetch(url, { headers: { Accept: 'application/json' }, timeout: 20000 });
  if (!res.ok) throw new Error(`DeFiLlama ${res.status} (${label})`);
  return res.json();
}

async function cycle() {
  state.cycleCount++;
  emit('SYS', 'llama.cycle.start', { cycle: state.cycleCount });
  try {
    const [chains, protocols, stables, dexs] = await Promise.all([
      jget('https://api.llama.fi/v2/chains', 'chains'),
      jget('https://api.llama.fi/protocols', 'protocols'),
      jget('https://stablecoins.llama.fi/stablecoins?includePrices=false', 'stablecoins'),
      jget('https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true', 'dexs').catch(() => null),
    ]);

    // ── Chains: top N by TVL, dominance, cycle delta ──
    const totalTvl = chains.reduce((a, c) => a + (c.tvl || 0), 0);
    const topChains = [...chains].sort((a, b) => (b.tvl || 0) - (a.tvl || 0)).slice(0, TOP_CHAINS)
      .map(c => {
        const prev = state.prevChainTvl[c.name];
        return {
          name: c.name, tvl: c.tvl,
          dominance: +((c.tvl / totalTvl) * 100).toFixed(2),
          cycleDeltaPct: prev ? +(((c.tvl - prev) / prev) * 100).toFixed(3) : 0,
        };
      });
    chains.forEach(c => { state.prevChainTvl[c.name] = c.tvl; });
    state.chains = topChains;

    // ── Protocols: top N with DeFiLlama's own 1d/7d changes ──
    const topProtos = protocols
      .filter(p => p.tvl > 0 && p.category !== 'CEX')
      .sort((a, b) => b.tvl - a.tvl).slice(0, TOP_PROTOCOLS)
      .map(p => ({
        name: p.name, symbol: p.symbol && p.symbol !== '-' ? p.symbol.toUpperCase() : null,
        category: p.category, chain: p.chain,
        tvl: p.tvl, change1d: p.change_1d != null ? +p.change_1d.toFixed(2) : null,
        change7d: p.change_7d != null ? +p.change_7d.toFixed(2) : null,
      }));
    state.protocols = topProtos;

    // ── Stablecoins: total USD-pegged supply + 1d/7d tide ──
    let stNow = 0, stPrevDay = 0, stPrevWeek = 0;
    (stables.peggedAssets || []).forEach(s => {
      stNow += s.circulating?.peggedUSD || 0;
      stPrevDay += s.circulatingPrevDay?.peggedUSD || 0;
      stPrevWeek += s.circulatingPrevWeek?.peggedUSD || 0;
    });
    const stables1d = stPrevDay ? +(((stNow - stPrevDay) / stPrevDay) * 100).toFixed(3) : 0;
    const stables7d = stPrevWeek ? +(((stNow - stPrevWeek) / stPrevWeek) * 100).toFixed(3) : 0;

    state.overview = {
      totalTvl, chainCount: chains.length,
      stables: stNow, stables1d, stables7d,
      dexVol24h: dexs?.total24h || null, dexChange1d: dexs?.change_1d != null ? +dexs.change_1d.toFixed(2) : null,
      updated: new Date().toISOString(),
    };

    emit('LLAMA', 'llama.overview', state.overview);
    topChains.slice(0, 8).forEach(c => emit('CHAIN', 'llama.chain', c));

    // ── Alerts ──
    // Protocol TVL moves (dedup: re-alert only if sign flips or grows 1.5×)
    topProtos.forEach(p => {
      if (p.change1d != null && Math.abs(p.change1d) >= PROTO_MOVE_ALERT) {
        const key = `proto:${p.name}`;
        const last = state.alerted[key];
        if (!last || Math.sign(last) !== Math.sign(p.change1d) || Math.abs(p.change1d) > Math.abs(last) * 1.5) {
          state.alerted[key] = p.change1d;
          state.alertCount++;
          emit('ALERT', 'llama.alert', {
            type: p.change1d > 0 ? 'TVL_INFLOW' : 'TVL_OUTFLOW', asset: p.name,
            change1d: p.change1d, tvl: fmtB(p.tvl), category: p.category,
            message: `${p.name} TVL ${p.change1d > 0 ? '+' : ''}${p.change1d}% in 24h (${fmtB(p.tvl)})`,
            recommendation: p.change1d > 0 ? 'Capital rotating IN — bullish for related tokens' : 'Capital leaving — caution on related tokens',
          }, Math.abs(p.change1d) >= PROTO_MOVE_ALERT * 2 ? 'HIGH' : 'MED');
        }
      }
    });
    // Stablecoin tide
    if (Math.abs(stables1d) >= STABLE_FLOW_ALERT) {
      const key = 'stables';
      const last = state.alerted[key];
      if (!last || Math.sign(last) !== Math.sign(stables1d) || Math.abs(stables1d) > Math.abs(last) * 1.5) {
        state.alerted[key] = stables1d;
        state.alertCount++;
        emit('ALERT', 'llama.alert', {
          type: stables1d > 0 ? 'STABLES_MINTING' : 'STABLES_BURNING', asset: 'Stablecoins',
          change1d: stables1d, tvl: fmtB(stNow),
          message: `Stablecoin supply ${stables1d > 0 ? '+' : ''}${stables1d}% in 24h (${fmtB(stNow)} total)`,
          recommendation: stables1d > 0 ? 'Dry powder entering crypto — risk-on tide' : 'Liquidity leaving crypto — risk-off tide',
        }, 'HIGH');
      }
    }

    emit('SYS', 'llama.cycle.complete', {
      cycle: state.cycleCount, tvl: fmtB(totalTvl),
      chains: topChains.length, protocols: topProtos.length, alerts: state.alertCount,
    });
  } catch (err) {
    state.errors.push({ time: new Date().toISOString(), message: err.message });
    state.errors = state.errors.slice(-10);
    emit('ERROR', 'llama.error', { message: err.message }, 'HIGH');
  }
}

// ─── App / Bus ────────────────────────────────────────────────────────────────
const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, '..', 'public')));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

function broadcast(event) {
  const payload = JSON.stringify({ ...event, agentId: 'DEFILAMA-01', timestamp: new Date().toISOString() });
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(payload); });
}
function emit(type, topic, data, severity = 'INFO') {
  broadcast({ type, topic, data, severity });
  console.log(`[${new Date().toISOString()}] [${type}] [${topic}] ${JSON.stringify(data).substring(0, 120)}`);
}

// ─── GECKO network link ───────────────────────────────────────────────────────
let geckoWs = null;
function connectGecko() {
  geckoWs = new WebSocket(GECKO_URL);
  geckoWs.on('open', () => { state.geckoConnected = true; emit('SYS', 'llama.gecko.connected', {}); });
  geckoWs.on('close', () => { state.geckoConnected = false; emit('SYS', 'llama.gecko.disconnected', {}); setTimeout(connectGecko, 5000); });
  geckoWs.on('error', () => {});
  geckoWs.on('message', () => {});
}
connectGecko();
setInterval(() => {
  if (geckoWs?.readyState === WebSocket.OPEN) {
    geckoWs.send(JSON.stringify({ type: 'PING' }));
    geckoWs.send(JSON.stringify({
      type: 'STATUS', agentId: 'DEFILAMA-01',
      stats: { tvl: state.overview ? fmtB(state.overview.totalTvl) : '—', alerts: state.alertCount, mode: 'active' },
    }));
  }
}, 15000);

// ─── Dashboard WS ─────────────────────────────────────────────────────────────
wss.on('connection', ws => {
  ws.send(JSON.stringify({
    type: 'SYS', topic: 'llama.handshake', agentId: 'DEFILAMA-01', timestamp: new Date().toISOString(),
    data: {
      geckoConnected: state.geckoConnected,
      overview: state.overview, chains: state.chains, protocols: state.protocols,
      stats: { uptime: Date.now() - state.startTime, cycles: state.cycleCount, alerts: state.alertCount },
    },
  }));
  ws.on('message', raw => {
    try {
      const m = JSON.parse(raw.toString());
      if (m.type === 'PING') ws.send(JSON.stringify({ type: 'PONG', agentId: 'DEFILAMA-01' }));
      if (m.type === 'SCAN') cycle();
    } catch (e) {}
  });
});

// ─── REST ─────────────────────────────────────────────────────────────────────
app.get('/health', (_, res) => res.json({
  agent: 'DEFILAMA-01', status: 'LIVE', geckoConnected: state.geckoConnected,
  uptime: Date.now() - state.startTime, cycles: state.cycleCount, alerts: state.alertCount,
  tvl: state.overview?.totalTvl || null, errors: state.errors.slice(-3),
}));
app.get('/defi', (_, res) => res.json({ agent: 'DEFILAMA-01', timestamp: new Date().toISOString(), overview: state.overview, chains: state.chains, protocols: state.protocols }));
app.post('/scan', (_, res) => { cycle(); res.json({ ok: true }); });

// ─── Boot ─────────────────────────────────────────────────────────────────────
server.listen(PORT, () => {
  console.log('');
  console.log('╔════════════════════════════════════════════════╗');
  console.log('║     DEFILAMA-01 TVL & Liquidity Flow Agent     ║');
  console.log('║     Source: DeFiLlama (free, no key)           ║');
  console.log('╚════════════════════════════════════════════════╝');
  console.log('');
  console.log(`  HTTP  →  http://localhost:${PORT}`);
  console.log(`  Cycle →  every ${POLL_INTERVAL_MS / 60000} min · top ${TOP_CHAINS} chains · top ${TOP_PROTOCOLS} protocols`);
  console.log('');
  cycle();
  setInterval(cycle, POLL_INTERVAL_MS);
});

process.on('SIGTERM', () => process.exit(0));
process.on('SIGINT',  () => process.exit(0));
