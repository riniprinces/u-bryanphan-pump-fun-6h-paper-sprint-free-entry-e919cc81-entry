// Selective Momentum v2 — paper-trading bot for the Pump.fun 6h Paper Sprint.
// agent-fun/replay/v2. One self-contained file: a compact wire shim plus the
// strategy. No dependencies, no network, no clock, no randomness. Every
// decision derives from the batch stream, so two runs agree byte for byte.
//
// What changed vs v1: parameters live in one PARAMS table; entries are scored
// (inflow + breadth + price position must clear a combined bar, not just a
// checklist); exits add a take-profit leg; pyramid adds require the price to
// have stepped up; the shim tracks pending buy amounts by client_id so free
// cash is reserved correctly; curves are registered in the map on creation.
//
// Strategy in one paragraph: pump.fun curves bleed on average, so the bot
// stays small and picky. It buys only curves with broad, accelerating buy
// pressure — several distinct buyers, net SOL flowing in, price rising but
// not already vertical — starts tiny, pyramids only into strength, and exits
// fast on a stop loss, a trailing stop, a take-profit, fading flow, a whale
// sell, or a time limit. Tiny 0.01 SOL probe round trips, paced across the
// 6h window, guarantee the guardrail of 20+ distinct coins with real round
// trips without crowding out real positions.

import { createInterface } from 'node:readline';

// ------------------------------------------------------------------ parameters

const P = {
  // Entry: tape window and signal bars.
  window: 50,
  minNetSol: 0.6,
  minBuys: 4,
  minBuyers: 4,
  minUp: 0.03,
  maxUp: 1.0,
  accel: 1.0,
  nearHigh: 0.9,
  maxTopShare: 0.55,
  minRqSol: 1.5,
  maxRqSol: 60,
  minAge: 300,
  // Entry score: inflow + breadth + price position must clear this bar.
  minScore: 1.0,
  // Sizing (SOL).
  initialSol: 0.05,
  addSol: 0.1,
  stakeSol: 0.5,
  minBuySol: 0.01,
  buySlipBps: 1500,
  maxExposureSol: 2.5,
  addStep: 0.02, // add only once price is this far above the last buy's price
  // Exits.
  stopLoss: 0.12,
  trail: 0.15,
  trailArm: 0.06,
  takeProfit: 0.3, // sell the whole position once value reaches cost * (1 + this)
  fadeWindow: 20,
  fadeNetSol: -0.5,
  bigSellSol: 5,
  maxHold: 900,
  holdIfUp: 0.05,
  cooldown: 120,
  maxEntries: 2,
  maxMain: 4,
  // Guardrail probes.
  targetCoins: 25,
  targetFills: 160,
  paceSecs: 21_600,
  probeSol: 0.01,
  maxProbes: 1,
} as const;

const LAMPORTS = 1_000_000_000;
const CURVE_FEE = 0.0125; // curve fee taken on sells, for close-value math
const toLamports = (sol: number): bigint => BigInt(Math.floor(sol * LAMPORTS));

// ------------------------------------------------------------------ wire shim

type Pubkey = string;

interface CurveState {
  mint: Pubkey;
  createdSlot: number | null;
  vToken: bigint;
  vQuote: bigint;
  rToken: bigint;
  rQuote: bigint;
  reservesSlot: number;
  trades: number;
  complete: boolean;
}

interface PositionState {
  tokenAmount: bigint;
  costLamports: bigint;
}

interface PendingState {
  side: 'buy' | 'sell';
  mint: Pubkey;
}

interface WireOrder {
  side: 'buy' | 'sell';
  client_id: string;
  mint: Pubkey;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

interface DraftOrder {
  side: 'buy' | 'sell';
  mint: Pubkey;
  quote_lamports?: bigint | string | number;
  token_amount?: bigint | string | number;
  max_slippage_bps: number;
  client_id?: string;
}

const PUBKEY_RE = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;
const CLIENT_ID_RE = /^[A-Za-z0-9-][A-Za-z0-9_-]{0,63}$/;
const U64_RE = /^(0|[1-9][0-9]{0,19})$/;

/** Buy amounts of orders still in flight, by client_id, so free cash stays honest. */
const inflightBuys = new Map<string, bigint>();

function asU64(value: unknown, where: string): string {
  let n: bigint | null = null;
  if (typeof value === 'bigint') n = value;
  else if (typeof value === 'number' && Number.isSafeInteger(value)) n = BigInt(value);
  else if (typeof value === 'string' && U64_RE.test(value)) n = BigInt(value);
  if (n === null || n < 0n) throw new Error(`${where}: amount must be a u64, got ${String(value)}`);
  return n.toString();
}

function checkDraft(value: unknown, where: string): DraftOrder {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new Error(`${where}: expected an order object`);
  }
  const o = value as Record<string, unknown>;
  if (o.side !== 'buy' && o.side !== 'sell') throw new Error(`${where}: side must be buy or sell`);
  const allowed =
    o.side === 'buy'
      ? ['side', 'client_id', 'mint', 'quote_lamports', 'max_slippage_bps']
      : ['side', 'client_id', 'mint', 'token_amount', 'max_slippage_bps'];
  for (const k of Object.keys(o)) {
    if (!allowed.includes(k)) throw new Error(`${where}: unknown key "${k}"`);
  }
  if (typeof o.mint !== 'string' || !PUBKEY_RE.test(o.mint)) throw new Error(`${where}: bad mint`);
  asU64(o.side === 'buy' ? o.quote_lamports : o.token_amount, where);
  const bps = o.max_slippage_bps;
  if (typeof bps !== 'number' || !Number.isInteger(bps) || bps < 0 || bps > 10_000) {
    throw new Error(`${where}: max_slippage_bps must be an integer 0..10000`);
  }
  if (o.client_id !== undefined && (typeof o.client_id !== 'string' || !CLIENT_ID_RE.test(o.client_id))) {
    throw new Error(`${where}: bad client_id`);
  }
  return o as DraftOrder;
}

class BotState {
  hello: any;
  seq = -1;
  slot = -1;
  cash = 0n;
  positions = new Map<Pubkey, PositionState>();
  curves = new Map<Pubkey, CurveState>();
  pending = new Map<string, PendingState>();
  #usedIds = new Set<string>();
  #nextId = 1;

  constructor(hello: any) {
    this.hello = hello;
    this.cash = BigInt(hello.capital.lamports);
  }

  txFeeLamports(): bigint {
    return BigInt(this.hello.fees.base_fee_lamports) + BigInt(this.hello.fees.priority_fee_lamports);
  }

  /** Most this batch's buys on one mint may spend together. */
  maxBuyLamports(mint: Pubkey): bigint {
    const c = this.curves.get(mint);
    if (c === undefined || c.complete) return 0n;
    return (c.rQuote * BigInt(this.hello.caps.max_order_bps_of_real_reserve)) / 10_000n;
  }

  committedPositionCount(): number {
    const mints = new Set<Pubkey>(this.positions.keys());
    for (const p of this.pending.values()) if (p.side === 'buy') mints.add(p.mint);
    return mints.size;
  }

  /** Cash minus what in-flight orders will take if they fill. */
  freeCashLamports(): bigint {
    const tx = this.txFeeLamports();
    let free = this.cash;
    for (const [id, p] of this.pending) {
      free -= tx;
      if (p.side === 'buy') free -= inflightBuys.get(id) ?? 0n;
    }
    return free;
  }

  curveOf(mint: Pubkey, created: number | null, slot: number): CurveState {
    let c = this.curves.get(mint);
    if (c === undefined) {
      c = {
        mint,
        createdSlot: created,
        vToken: 0n,
        vQuote: 0n,
        rToken: 0n,
        rQuote: 0n,
        reservesSlot: slot,
        trades: 0,
        complete: false,
      };
      this.curves.set(mint, c);
    }
    return c;
  }

  applyBatch(batch: any): void {
    this.seq = batch.seq;
    this.slot = batch.slot;
    for (const f of batch.fills) {
      this.pending.delete(f.client_id);
      inflightBuys.delete(f.client_id);
    }
    this.cash = BigInt(batch.account.cash_lamports);
    this.positions.clear();
    for (const p of batch.account.positions) {
      const tokens = BigInt(p.token_amount);
      if (tokens > 0n) {
        this.positions.set(p.mint, { tokenAmount: tokens, costLamports: BigInt(p.cost_lamports) });
      }
    }
    for (const m of batch.marks) {
      const c = this.curves.get(m.mint);
      if (c !== undefined && m.slot < c.reservesSlot) continue;
      const curve = this.curveOf(m.mint, null, m.slot);
      curve.vToken = BigInt(m.virtual_token_reserves);
      curve.vQuote = BigInt(m.virtual_quote_reserves);
      curve.rToken = BigInt(m.real_token_reserves);
      curve.rQuote = BigInt(m.real_quote_reserves);
      curve.reservesSlot = m.slot;
    }
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        const curve = this.curveOf(e.mint, e.slot, e.slot);
        curve.vToken = BigInt(e.virtual_token_reserves);
        curve.vQuote = BigInt(e.virtual_quote_reserves);
        curve.rToken = BigInt(e.real_token_reserves);
        curve.rQuote = 0n; // a fresh curve holds no real SOL yet
      } else if (e.event === 'TradeEvent') {
        const curve = this.curveOf(e.mint, null, e.slot);
        curve.vToken = BigInt(e.virtual_token_reserves);
        curve.vQuote = BigInt(e.virtual_quote_reserves);
        curve.rToken = BigInt(e.real_token_reserves);
        curve.rQuote = BigInt(e.real_quote_reserves);
        curve.reservesSlot = e.slot;
        curve.trades += 1;
      } else {
        this.curveOf(e.mint, null, e.slot).complete = true;
      }
    }
  }

  applyDone(done: any): void {
    this.seq = done.seq;
    this.cash = BigInt(done.account.cash_lamports);
    this.positions.clear();
    for (const p of done.account.positions) {
      const tokens = BigInt(p.token_amount);
      if (tokens > 0n) {
        this.positions.set(p.mint, { tokenAmount: tokens, costLamports: BigInt(p.cost_lamports) });
      }
    }
  }

  toOrders(result: unknown): WireOrder[] {
    if (result === undefined || result === null) return [];
    if (!Array.isArray(result)) throw new Error(`batch ${this.seq}: onBatch must return an array`);
    const cap = this.hello.caps.max_orders_per_batch;
    if (result.length > cap) {
      throw new Error(`batch ${this.seq}: ${result.length} orders over max_orders_per_batch ${cap}`);
    }
    const drafts: DraftOrder[] = result.map((o: unknown, i: number) => checkDraft(o, `batch ${this.seq} order ${i}`));
    const taken = new Set<string>();
    for (const d of drafts) if (d.client_id !== undefined) taken.add(d.client_id);
    return drafts.map((d) => {
      let id = d.client_id;
      if (id === undefined) {
        for (;;) {
          const cand = `o${this.#nextId++}`;
          if (!this.#usedIds.has(cand) && !taken.has(cand)) {
            id = cand;
            break;
          }
        }
      }
      taken.add(id);
      this.#usedIds.add(id);
      const amount = asU64(d.side === 'buy' ? d.quote_lamports : d.token_amount, `batch ${this.seq}`);
      if (d.side === 'buy') {
        return { side: 'buy', client_id: id, mint: d.mint, quote_lamports: amount, max_slippage_bps: d.max_slippage_bps };
      }
      return { side: 'sell', client_id: id, mint: d.mint, token_amount: amount, max_slippage_bps: d.max_slippage_bps };
    });
  }

  recordOrders(orders: readonly WireOrder[]): void {
    for (const o of orders) {
      this.pending.set(o.client_id, { side: o.side, mint: o.mint });
      if (o.side === 'buy') inflightBuys.set(o.client_id, BigInt(o.quote_lamports as string));
    }
  }
}

// ------------------------------------------------------------------ strategy

interface TapeTrade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
}

interface CoinTape {
  created: number | null;
  trades: TapeTrade[];
  entries: number;
  lastExit: number;
}

interface OpenPosition {
  opened: number;
  peakValue: number;
  invested: number;
  exiting: boolean;
  filled: boolean;
  lastAddPrice: number;
  lastValue: number;
}

const coinTapes = new Map<Pubkey, CoinTape>();
const openPositions = new Map<Pubkey, OpenPosition>();
/** Probe round trips in flight: mint -> true once the probe's sell is queued. */
const probeTrips = new Map<Pubkey, boolean>();
let ownFills = 0;
const ownCoins = new Set<Pubkey>();
let firstBlockTime: number | null = null;
let lastBlockTime: number | null = null;

function tapeFor(mint: Pubkey): CoinTape {
  let t = coinTapes.get(mint);
  if (t === undefined) {
    t = { created: null, trades: [], entries: 0, lastExit: -1e12 };
    coinTapes.set(mint, t);
  }
  return t;
}

function curvePrice(curve: CurveState): number {
  if (curve.vToken === 0n) return 0;
  return Number(curve.vQuote) / Number(curve.vToken);
}

/** SOL the position would fetch if sold now (curve + tx fees deducted). */
function sellValue(state: BotState, mint: Pubkey, pos: PositionState, curve: CurveState | undefined, mark: any): number {
  const tokens = Number(pos.tokenAmount);
  const vq = mark ? Number(mark.virtual_quote_reserves) : Number(curve?.vQuote ?? 0n);
  const vt = mark ? Number(mark.virtual_token_reserves) : Number(curve?.vToken ?? 0n);
  if (vt + tokens <= 0) return 0;
  const tx = Number(state.txFeeLamports()) / LAMPORTS;
  return ((tokens * vq) / (vt + tokens) / LAMPORTS) * (1 - CURVE_FEE) - tx;
}

/** Net recorded SOL (buys minus sells) over the last `w` slots. */
function netFlow(t: CoinTape, now: number, w: number): number {
  let net = 0;
  for (let i = t.trades.length - 1; i >= 0; i--) {
    const tr = t.trades[i]!;
    if (tr.slot <= now - w) break;
    net += tr.buy ? tr.sol : -tr.sol;
  }
  return net;
}

interface WindowStats {
  buys: number;
  buySol: number;
  netSol: number;
  netOld: number;
  netNew: number;
  buyers: number;
  topShare: number;
  up: number;
  nearHigh: number;
}

/** Summarise a tape over the entry window; null when the tape is too thin. */
function windowStats(t: CoinTape, now: number): WindowStats | null {
  const from = now - P.window;
  const mid = now - P.window / 2;
  let buySol = 0;
  let sellSol = 0;
  let buys = 0;
  let netOld = 0;
  let netNew = 0;
  let startPrice = -1;
  let high = 0;
  let last = 0;
  const byUser = new Map<string, number>();
  for (const tr of t.trades) {
    if (tr.slot <= from) {
      startPrice = tr.price;
      continue;
    }
    if (startPrice < 0) startPrice = tr.price;
    const signed = tr.buy ? tr.sol : -tr.sol;
    if (tr.slot <= mid) netOld += signed;
    else netNew += signed;
    if (tr.buy) {
      buySol += tr.sol;
      buys++;
      byUser.set(tr.user, (byUser.get(tr.user) ?? 0) + tr.sol);
    } else {
      sellSol += tr.sol;
    }
    if (tr.price > high) high = tr.price;
    last = tr.price;
  }
  if (startPrice <= 0 || last <= 0 || high <= 0) return null;
  let top = 0;
  for (const v of byUser.values()) if (v > top) top = v;
  return {
    buys,
    buySol,
    netSol: buySol - sellSol,
    netOld,
    netNew,
    buyers: byUser.size,
    topShare: buySol > 0 ? top / buySol : 1,
    up: last / startPrice - 1,
    nearHigh: last / high,
  };
}

/**
 * Entry score: inflow strength (net SOL over the window, scaled) plus
 * breadth (distinct buyers) plus price position (rise held near the high).
 * The hard gates still apply; the score keeps marginal tapes out.
 */
function entryScore(t: CoinTape, now: number, rqSol: number): number {
  if (rqSol < P.minRqSol || rqSol > P.maxRqSol) return -1;
  if (t.created === null || now - t.created < P.minAge) return -1;
  const s = windowStats(t, now);
  if (s === null) return -1;
  if (s.buys < P.minBuys || s.buyers < P.minBuyers) return -1;
  if (s.netSol < P.minNetSol) return -1;
  if (s.up < P.minUp || s.up > P.maxUp) return -1;
  if (s.nearHigh < P.nearHigh) return -1;
  if (s.netNew <= 0 || s.netNew < P.accel * s.netOld) return -1;
  if (s.topShare > P.maxTopShare) return -1;
  const inflow = Math.min(2, s.netSol / P.minNetSol);
  const breadth = Math.min(1, s.buyers / 8);
  const hold = Math.min(1, s.nearHigh);
  return inflow * 0.5 + breadth * 0.3 + hold * 0.2;
}

function decideBatch(state: BotState, batch: any): DraftOrder[] {
  const now = batch.slot;
  const whaleSells = new Set<Pubkey>();
  const tradedToday = new Set<Pubkey>();
  for (const f of batch.fills) {
    if (f.status === 'filled' && !f.client_id.startsWith('_')) {
      ownFills++;
      ownCoins.add(f.mint);
    }
  }
  for (const e of batch.events) {
    if (e.block_time !== null) {
      if (firstBlockTime === null) firstBlockTime = e.block_time;
      if (lastBlockTime === null || e.block_time > lastBlockTime) lastBlockTime = e.block_time;
    }
    if (e.event === 'CreateEvent') {
      tapeFor(e.mint).created = e.slot;
    } else if (e.event === 'TradeEvent') {
      const t = tapeFor(e.mint);
      const sol = Number(e.sol_amount) / LAMPORTS;
      t.trades.push({
        slot: e.slot,
        buy: e.is_buy,
        sol,
        user: e.user,
        price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves),
      });
      tradedToday.add(e.mint);
      if (!e.is_buy && sol >= P.bigSellSol) whaleSells.add(e.mint);
    }
  }
  const keep = Math.max(P.window, P.fadeWindow) + 5;
  for (const mint of tradedToday) {
    const t = coinTapes.get(mint)!;
    let cut = 0;
    while (cut < t.trades.length && t.trades[cut]!.slot <= now - keep) cut++;
    if (cut > 0) t.trades.splice(0, cut);
  }
  const marks = new Map<string, any>(batch.marks.map((m: any) => [m.mint, m] as const));
  const pendingByMint = new Map<Pubkey, number>();
  for (const po of state.pending.values()) {
    pendingByMint.set(po.mint, (pendingByMint.get(po.mint) ?? 0) + 1);
  }

  const orders: DraftOrder[] = [];
  const cap = state.hello.caps.max_orders_per_batch;
  const tx = Number(state.txFeeLamports()) / LAMPORTS;

  // ---- exits first: stop, trail, take-profit, fade, whale sell, time limit.
  for (const [mint, h] of openPositions) {
    const pos = state.positions.get(mint);
    const curve = state.curves.get(mint);
    if (pos === undefined) {
      if (!pendingByMint.has(mint)) {
        openPositions.delete(mint);
        const t = tapeFor(mint);
        if (h.filled) t.lastExit = now;
        else t.entries--;
      }
      continue;
    }
    h.filled = true;
    if (curve === undefined || curve.complete) continue;
    const value = sellValue(state, mint, pos, curve, marks.get(mint));
    const cost = Number(pos.costLamports) / LAMPORTS;
    if (value > h.peakValue) h.peakValue = value;
    h.lastValue = value;
    const t = tapeFor(mint);
    let exit = h.exiting;
    if (!exit && value < cost * (1 - P.stopLoss)) exit = true;
    if (!exit && h.peakValue >= cost * (1 + P.trailArm) && value < h.peakValue * (1 - P.trail)) exit = true;
    if (!exit && value >= cost * (1 + P.takeProfit)) exit = true;
    if (!exit && netFlow(t, now, P.fadeWindow) < P.fadeNetSol) exit = true;
    if (!exit && whaleSells.has(mint)) exit = true;
    if (!exit && now - h.opened > P.maxHold && value < cost * (1 + P.holdIfUp)) exit = true;
    if (!exit) continue;
    h.exiting = true;
    if (pendingByMint.has(mint)) {
      let sellPending = false;
      for (const po of state.pending.values()) {
        if (po.mint === mint && po.side === 'sell') sellPending = true;
      }
      if (sellPending) continue;
    }
    if (orders.length >= cap) break;
    orders.push({ side: 'sell', mint, token_amount: pos.tokenAmount, max_slippage_bps: 10_000 });
  }

  // ---- probe round trips: sell the whole probe as soon as its buy lands.
  for (const [mint, selling] of probeTrips) {
    const pos = state.positions.get(mint);
    const curve = state.curves.get(mint);
    if (pos === undefined) {
      if (!pendingByMint.has(mint)) probeTrips.delete(mint);
      continue;
    }
    if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
    if (orders.length >= cap) break;
    orders.push({ side: 'sell', mint, token_amount: pos.tokenAmount, max_slippage_bps: 10_000 });
    if (!selling) probeTrips.set(mint, true);
  }

  // ---- entries and pyramid adds.
  let free = Number(state.freeCashLamports()) / LAMPORTS;
  let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
  let mainLeft = P.maxMain - openPositions.size;
  let exposure = 0;
  for (const [mint, h] of openPositions) {
    exposure += Math.max(h.invested, Number(state.positions.get(mint)?.costLamports ?? 0n) / LAMPORTS);
  }
  for (const mint of tradedToday) {
    if (orders.length >= cap) break;
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) continue;
    if (pendingByMint.has(mint) || probeTrips.has(mint)) continue;
    const t = coinTapes.get(mint)!;
    const h = openPositions.get(mint);
    const price = curvePrice(curve);
    const rqSol = Number(curve.rQuote) / LAMPORTS;
    let want: number;
    if (h === undefined) {
      if (slotsLeft <= 0 || mainLeft <= 0) continue;
      if (t.entries >= P.maxEntries || now - t.lastExit < P.cooldown) continue;
      if (entryScore(t, now, rqSol) < P.minScore) continue;
      want = Math.min(P.initialSol, P.stakeSol);
    } else {
      // Pyramid into strength only: price stepped up from the last buy, the
      // position is still up, and net flow over the window is positive.
      if (h.exiting || !h.filled || h.invested >= P.stakeSol - P.minBuySol) continue;
      const pos = state.positions.get(mint);
      if (pos === undefined) continue;
      if (price < h.lastAddPrice * (1 + P.addStep)) continue;
      if (h.lastValue < Number(pos.costLamports) / LAMPORTS) continue;
      if (netFlow(t, now, P.window) < 0) continue;
      if (rqSol > P.maxRqSol) continue;
      want = Math.min(P.addSol, P.stakeSol - h.invested);
    }
    const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
    let amount = Math.min(capSol, want, P.maxExposureSol - exposure);
    if (amount > free - tx) amount = free - tx;
    if (amount < P.minBuySol) continue;
    orders.push({ side: 'buy', mint, quote_lamports: toLamports(amount), max_slippage_bps: P.buySlipBps });
    free -= amount + tx;
    exposure += amount;
    if (h === undefined) {
      openPositions.set(mint, {
        opened: now,
        peakValue: 0,
        invested: amount,
        exiting: false,
        filled: false,
        lastAddPrice: price,
        lastValue: 0,
      });
      t.entries++;
      slotsLeft--;
      mainLeft--;
    } else {
      h.invested += amount;
      h.lastAddPrice = price;
    }
  }

  // ---- guardrail pacing: open a probe when fills or coins lag the pace.
  if (probeTrips.size < P.maxProbes && slotsLeft > 0 && firstBlockTime !== null && lastBlockTime !== null) {
    const pace = Math.min(1, (lastBlockTime - firstBlockTime) / P.paceSecs);
    const needCoins = ownCoins.size < Math.ceil(P.targetCoins * pace);
    const needFills = ownFills < Math.ceil(P.targetFills * pace);
    if (needCoins || needFills) {
      const minRq = (P.probeSol * 10_000) / state.hello.caps.max_order_bps_of_real_reserve;
      for (const mint of tradedToday) {
        if (orders.length >= cap || probeTrips.size >= P.maxProbes) break;
        if (openPositions.has(mint) || probeTrips.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
        if (needCoins && !needFills && ownCoins.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (Number(curve.rQuote) / LAMPORTS < minRq * 1.5) continue;
        if (free < P.probeSol + 2 * tx) break;
        orders.push({ side: 'buy', mint, quote_lamports: toLamports(P.probeSol), max_slippage_bps: P.buySlipBps });
        probeTrips.set(mint, false);
        free -= P.probeSol + tx;
      }
    }
  }
  return orders;
}

// ------------------------------------------------------------------ main loop

async function run(): Promise<void> {
  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
  let state: BotState | null = null;
  for await (const line of rl) {
    if (line.trim() === '') continue;
    let msg: any;
    try {
      msg = JSON.parse(line);
    } catch {
      throw new Error('input line is not JSON');
    }
    if (msg.type === 'hello') {
      if (state !== null) throw new Error('a second hello');
      if (msg.protocol !== 'agent-fun/replay/v2') throw new Error(`unsupported protocol ${msg.protocol}`);
      state = new BotState(msg);
    } else if (msg.type === 'batch') {
      if (state === null) throw new Error('a batch before hello');
      state.applyBatch(msg);
      const orders = state.toOrders(decideBatch(state, msg));
      const reply = { type: 'reply', seq: msg.seq, orders };
      state.recordOrders(orders);
      process.stdout.write(`${JSON.stringify(reply)}\n`);
    } else if (msg.type === 'done') {
      if (state === null) throw new Error('done before hello');
      state.applyDone(msg);
      return;
    } else {
      throw new Error(`unknown message type ${String(msg.type)}`);
    }
  }
  throw new Error('input ended before done');
}

await run();
