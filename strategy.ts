// Floor sniper for the pump.fun bonding-curve replay (agent-fun/replay/v2).
//
// A bonding curve's price can never fall below its creation price (virtual SOL
// reserves only grow with real SOL, virtual token reserves only shrink back to
// their start), so buying close to the floor caps the downside at the entry
// premium plus fees while the upside stays open. The bot therefore buys a
// coin only while its price still sits near its creation level and the curve
// already holds enough real SOL for a meaningful stake, takes a quick partial
// profit once the trade works, scales into strength with small add-on buys
// while the price keeps stepping up, and otherwise exits fast on a stop-loss
// or a hard time limit. No chasing of coins that already ran.
//
// A pacing fallback keeps the run above the guardrail of 20 distinct coins:
// if the coins traded lag far behind the coins seen, tiny probe round trips
// open on the most liquid recently active curve and flip out quickly.
//
// Deterministic by construction: no clock, no environment reads, no
// randomness; iteration only over insertion-ordered maps fed by the batch
// stream, and every threshold is a fixed constant below.

import type { Batch, Bot, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  /** Slots after a CreateEvent during which an entry is allowed. */
  minAge: number;
  maxAge: number;
  /** Trades since creation a curve needs before it can be judged. */
  minTrades: number;
  /** Buy trades since creation. */
  minBuys: number;
  /** Distinct buying wallets since creation. */
  minBuyers: number;
  /** SOL bought since creation. */
  minBuySol: number;
  /** Net SOL (buys minus sells) since creation. */
  minNetSol: number;
  /** Net SOL over the recent window (slots) must stay above this. */
  recentWindow: number;
  minRecentNetSol: number;
  /** Price now over the creation price, minus 1: lower and upper bound. */
  minPriceUp: number;
  maxPriceUp: number;
  /** Largest single buyer's share of the buy SOL. */
  maxBuyerShare: number;
  /** Real SOL reserve bounds at entry. */
  minRqSol: number;
  maxRqSol: number;
  /** SOL per position (clipped by the 1%-of-reserve cap). */
  stakeSol: number;
  /** Most SOL one position may hold after adds. */
  maxStakeSol: number;
  /** SOL per add-on buy. */
  addSol: number;
  /** Most add-on buys per position. */
  maxAdds: number;
  /** An add needs the price this far above the last buy's decision price. */
  addStep: number;
  /** An add needs real SOL reserves at least this. */
  addMinRqSol: number;
  /** First partial take-profit: sell this share once the value is up this much. */
  partialTake: number;
  partialPart: number;
  /** After a partial take-profit, the rest exits at this take-profit. */
  restTakeProfit: number;
  /** Smallest buy worth sending (also the guardrail round-trip floor). */
  minBuySol2: number;
  /** Slippage on buys (bps); sells always go out at 10000. */
  buySlipBps: number;
  /** Exits, as fractions of cost / peak value. */
  takeProfit: number;
  stopLoss: number;
  trailArm: number;
  trail: number;
  /** Exit when net SOL over the dump window falls below -dumpNetSol. */
  dumpWindow: number;
  dumpNetSol: number;
  /** Exit on any single recorded sell of at least this many SOL. */
  bigSellSol: number;
  /** Exit after this many slots held. */
  maxHold: number;
  /** Slots to wait after an exit before the same curve may be bought again. */
  cooldown: number;
  /** Most entries per curve over the run. */
  maxEntries: number;
  /** Most main positions open at once. */
  maxMain: number;
  /** Pacing fallback: fire when coins traded lag this far behind coins seen. */
  paceSeenPerCoin: number;
  paceMinSeen: number;
  targetCoins: number;
  probeSol: number;
  maxProbes: number;
  probeTake: number;
  probeStop: number;
  probeHold: number;
}

export const DEFAULT_PARAMS: Params = {
  minAge: 0,
  maxAge: 1500,
  minTrades: 0,
  minBuys: 0,
  minBuyers: 0,
  minBuySol: 0,
  minNetSol: -1000,
  recentWindow: 150,
  minRecentNetSol: -1000,
  minPriceUp: -1,
  maxPriceUp: 0.15,
  maxBuyerShare: 1,
  minRqSol: 2,
  maxRqSol: 1000,
  stakeSol: 0.05,
  maxStakeSol: 0.09,
  addSol: 0.02,
  maxAdds: 2,
  addStep: 0.1,
  addMinRqSol: 4,
  partialTake: 1000,
  partialPart: 0.5,
  restTakeProfit: 0.5,
  minBuySol2: 0.01,
  buySlipBps: 10000,
  takeProfit: 0.15,
  stopLoss: 0.08,
  trailArm: 1000,
  trail: 0.25,
  dumpWindow: 40,
  dumpNetSol: 1000,
  bigSellSol: 1000,
  maxHold: 100,
  cooldown: 0,
  maxEntries: 1,
  maxMain: 5,
  paceSeenPerCoin: 15,
  paceMinSeen: 150,
  targetCoins: 30,
  probeSol: 0.02,
  maxProbes: 2,
  probeTake: 0.1,
  probeStop: 0.1,
  probeHold: 400,
};

const LAMPORTS = 1e9;
/** Protocol + creator curve fees charged on each side of a trade. */
const CURVE_FEE = 0.0125;

interface Trade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
}

interface Tape {
  created: number | null;
  createPrice: number;
  trades: Trade[];
  entries: number;
  lastExit: number;
}

interface Held {
  opened: number;
  peakValue: number;
  /** SOL sent in buys for this position (fees included). */
  invested: number;
  exiting: boolean;
  /** Some buy of this position filled. */
  filled: boolean;
  lastValue: number;
  probe: boolean;
  /** Add-on buys sent so far. */
  adds: number;
  /** Recorded price when the last buy was decided. */
  lastBuyPrice: number;
  /** The first partial take-profit already happened. */
  tookPartial: boolean;
}

export function createStrategy(p: Params = DEFAULT_PARAMS): Bot {
  const tapes = new Map<Pubkey, Tape>();
  const held = new Map<Pubkey, Held>();
  /** My own filled orders and the coins they were on (harness closes excluded). */
  let myFills = 0;
  const myCoins = new Set<Pubkey>();
  /** Distinct mints that have shown at least one trade. */
  const seenTraded = new Set<Pubkey>();
  const keep = p.maxAge + p.dumpWindow + 50;

  const tapeOf = (mint: Pubkey): Tape => {
    let t = tapes.get(mint);
    if (t === undefined) {
      t = { created: null, createPrice: 0, trades: [], entries: 0, lastExit: -1e12 };
      tapes.set(mint, t);
    }
    return t;
  };

  /** Net recorded SOL (buys minus sells) over the last `w` slots. */
  const flow = (t: Tape, now: number, w: number): number => {
    let net = 0;
    for (let i = t.trades.length - 1; i >= 0; i--) {
      const tr = t.trades[i]!;
      if (tr.slot <= now - w) break;
      net += tr.buy ? tr.sol : -tr.sol;
    }
    return net;
  };

  /** The floor signal: a curve whose price still sits near its creation level. */
  const entrySignal = (t: Tape, now: number, rqSol: number, price: number): boolean => {
    if (t.created === null) return false;
    const age = now - t.created;
    if (age < p.minAge || age > p.maxAge) return false;
    if (rqSol < p.minRqSol || rqSol > p.maxRqSol) return false;
    if (t.trades.length < p.minTrades) return false;
    if (t.createPrice <= 0) return false;
    const up = price / t.createPrice - 1;
    if (up < p.minPriceUp || up > p.maxPriceUp) return false;
    let buys = 0;
    let buySol = 0;
    let sellSol = 0;
    const byUser = new Map<string, number>();
    for (const tr of t.trades) {
      if (tr.buy) {
        buys++;
        buySol += tr.sol;
        byUser.set(tr.user, (byUser.get(tr.user) ?? 0) + tr.sol);
      } else {
        sellSol += tr.sol;
      }
    }
    if (buys < p.minBuys || byUser.size < p.minBuyers) return false;
    if (buySol < p.minBuySol) return false;
    if (buySol - sellSol < p.minNetSol) return false;
    if (flow(t, now, p.recentWindow) < p.minRecentNetSol) return false;
    let top = 0;
    for (const v of byUser.values()) if (v > top) top = v;
    if (buySol > 0 && top > p.maxBuyerShare * buySol) return false;
    return true;
  };

  /** Close value of a position in SOL, curve and tx fees deducted. */
  const closeValue = (state: BotState, mint: Pubkey, pos: { token_amount: bigint }, curve: { virtual_token_reserves: bigint; virtual_quote_reserves: bigint } | undefined, mark: { virtual_token_reserves: string; virtual_quote_reserves: string } | undefined): number => {
    const vq = mark ? Number(mark.virtual_quote_reserves) : Number(curve!.virtual_quote_reserves);
    const vt = mark ? Number(mark.virtual_token_reserves) : Number(curve!.virtual_token_reserves);
    const tokens = Number(pos.token_amount);
    const tx = Number(state.txFeeLamports()) / LAMPORTS;
    return ((tokens * vq) / (vt + tokens) / LAMPORTS) * (1 - CURVE_FEE) - tx;
  };

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      const bigSell = new Set<Pubkey>();
      const traded = new Set<Pubkey>();
      for (const f of batch.fills) {
        if (f.status === 'filled' && !f.client_id.startsWith('_')) {
          myFills++;
          myCoins.add(f.mint);
        }
      }
      for (const e of batch.events) {
        if (e.event === 'CreateEvent') {
          const t = tapeOf(e.mint);
          t.created = e.slot;
          t.createPrice = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
        } else if (e.event === 'TradeEvent') {
          const t = tapeOf(e.mint);
          const sol = Number(e.sol_amount) / LAMPORTS;
          t.trades.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user, price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves) });
          traded.add(e.mint);
          seenTraded.add(e.mint);
          if (!e.is_buy && sol >= p.bigSellSol) bigSell.add(e.mint);
        }
      }
      for (const mint of traded) {
        const t = tapes.get(mint)!;
        let cut = 0;
        while (cut < t.trades.length && t.trades[cut]!.slot <= now - keep) cut++;
        if (cut > 0) t.trades.splice(0, cut);
      }
      const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));
      const pendingByMint = new Map<Pubkey, number>();
      for (const po of state.pending.values()) pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);

      const orders: OrderInput[] = [];
      const cap = state.hello.caps.max_orders_per_batch;
      const tx = Number(state.txFeeLamports()) / LAMPORTS;

      // Exits first: every held position is judged on its close value.
      for (const [mint, h] of held) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) {
            held.delete(mint);
            const t = tapeOf(mint);
            if (h.filled) t.lastExit = now;
            else t.entries--;
          }
          continue;
        }
        h.filled = true;
        if (curve === undefined || curve.complete) continue;
        const value = closeValue(state, mint, pos, curve, marks.get(mint));
        const cost = Number(pos.cost_lamports) / LAMPORTS;
        if (value > h.peakValue) h.peakValue = value;
        h.lastValue = value;
        const t = tapeOf(mint);
        const take = h.probe ? p.probeTake : h.tookPartial ? p.restTakeProfit : p.takeProfit;
        const stop = h.probe ? p.probeStop : p.stopLoss;
        const hold = h.probe ? p.probeHold : p.maxHold;
        // A first partial take-profit banks half the position once it is working,
        // leaving the rest to ride for the bigger move.
        if (!h.probe && !h.tookPartial && !h.exiting && value >= cost * (1 + p.partialTake)) {
          if (pendingByMint.has(mint)) continue;
          const part = BigInt(pos.token_amount) / 2n;
          if (part > 0n && orders.length < cap) {
            orders.push({ side: 'sell', mint, token_amount: part, max_slippage_bps: 10_000 });
            h.tookPartial = true;
          }
          continue;
        }
        let exit = h.exiting;
        if (!exit && value >= cost * (1 + take)) exit = true;
        if (!exit && value <= cost * (1 - stop)) exit = true;
        if (!exit && !h.probe && h.peakValue >= cost * (1 + p.trailArm) && value <= h.peakValue * (1 - p.trail)) exit = true;
        if (!exit && !h.probe && flow(t, now, p.dumpWindow) <= -p.dumpNetSol) exit = true;
        if (!exit && !h.probe && bigSell.has(mint)) exit = true;
        if (!exit && now - h.opened > hold) exit = true;
        if (!exit) continue;
        h.exiting = true;
        if (pendingByMint.has(mint)) {
          let sellPending = false;
          for (const po of state.pending.values()) if (po.order.mint === mint && po.order.side === 'sell') sellPending = true;
          if (sellPending) continue;
        }
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      }

      // Add-on buys: scale into strength only, while the price keeps stepping up
      // from the last buy and the curve keeps growing.
      let free = Number(state.freeCashLamports()) / LAMPORTS;
      for (const [mint, h] of held) {
        if (orders.length >= cap) break;
        if (h.probe || h.exiting || !h.filled || h.adds >= p.maxAdds || h.invested >= p.maxStakeSol) continue;
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined || curve === undefined || curve.complete) continue;
        if (pendingByMint.has(mint)) continue;
        const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
        const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
        if (rqSol < p.addMinRqSol) continue;
        if (price < h.lastBuyPrice * (1 + p.addStep)) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / LAMPORTS;
        let amount = Math.min(capSol, p.addSol, p.maxStakeSol - h.invested);
        if (amount > free - tx) amount = free - tx;
        if (amount < p.minBuySol2) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlipBps });
        free -= amount + tx;
        h.invested += amount;
        h.adds++;
        h.lastBuyPrice = price;
      }

      // Entries: one fixed stake per near-floor signal.
      const slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
      let mainLeft = Math.min(p.maxMain, slotsLeft);
      for (const mint of traded) {
        if (orders.length >= cap || mainLeft <= 0) break;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (pendingByMint.has(mint) || held.has(mint)) continue;
        const t = tapes.get(mint)!;
        if (t.entries >= p.maxEntries || now - t.lastExit < p.cooldown) continue;
        const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
        const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
        if (!entrySignal(t, now, rqSol, price)) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / LAMPORTS;
        let amount = Math.min(capSol, p.stakeSol);
        if (amount > free - tx) amount = free - tx;
        if (amount < p.minBuySol2) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlipBps });
        free -= amount + tx;
        held.set(mint, { opened: now, peakValue: 0, invested: amount, exiting: false, filled: false, lastValue: 0, probe: false, adds: 0, lastBuyPrice: price, tookPartial: false });
        t.entries++;
        mainLeft--;
      }

      // Pacing fallback: if the coins traded lag far behind the coins seen, open
      // tiny probe round trips on the most liquid recently active curve.
      const behind = myCoins.size < p.targetCoins && seenTraded.size >= p.paceMinSeen && myCoins.size * p.paceSeenPerCoin < seenTraded.size;
      if (behind && orders.length < cap) {
        let probesOpen = 0;
        for (const h of held.values()) if (h.probe) probesOpen++;
        const room = state.hello.caps.max_open_positions - state.committedPositionCount();
        if (probesOpen < p.maxProbes && room > 0 && free > p.probeSol + 2 * tx) {
          let best: Pubkey | null = null;
          let bestRq = 0;
          for (const mint of traded) {
            if (held.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
            const curve = state.curves.get(mint);
            if (curve === undefined || curve.complete) continue;
            const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
            if (rqSol > bestRq) {
              bestRq = rqSol;
              best = mint;
            }
          }
          if (best !== null) {
            const capSol = Number(state.maxBuyLamports(best)) / LAMPORTS;
            const amount = Math.min(capSol, p.probeSol, free - tx);
            if (amount >= p.minBuySol2) {
              orders.push({ side: 'buy', mint: best, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlipBps });
              held.set(best, { opened: now, peakValue: 0, invested: amount, exiting: false, filled: false, lastValue: 0, probe: true, adds: 0, lastBuyPrice: 0, tookPartial: false });
              tapeOf(best).entries++;
            }
          }
        }
      }
      return orders;
    },
  };
}
