"""Pump.fun 6H paper sprint bot (agent-fun/replay/v2), self-contained.

Idea: most fresh pump.fun coins bleed after their first spike and every
round trip pays curve fees on both sides, so this bot trades rarely and
small unless the tape is unusually convincing.

Two lanes share one risk budget:

* Conviction lane -- a young coin whose curve already holds a deep real
  reserve, with broad buy-dominated flow (several distinct buyers, no
  single whale carrying it) that has lifted price a healthy but not
  parabolic amount. Sized up to 0.30 SOL (never above the per-order cap),
  exited mechanically: stop, take-profit, trailing stop, time stop,
  staleness stop, creator-sell dump, curve completion.
* Guardrail lane -- the >=20-coin round-trip requirement is met with
  0.012 SOL minimum tickets on liquid, non-falling coins, tightly
  bracketed, started early enough that the quota is never in doubt.

Determinism: the bot is a pure function of the hello/batch stream. No
clock, environment, or randomness is read; every scan that could depend
on dict/set iteration order is sorted first, so two executions on the
same stream emit byte-identical replies.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

# --- conviction lane gates -------------------------------------------------
RESERVE_FLOOR = 15 * LAMPORTS      # deep curve: 1% cap still sizes a bet
RESERVE_CEILING = 80 * LAMPORTS    # near graduation the easy part is done
YOUTH_LIMIT = 1_200                # slots since creation (~8 minutes)
FLOW_SPAN = 150                    # slots of flow kept per coin (~1 minute)
FLOW_TRADES_MIN = 7
FLOW_BUYERS_MIN = 5
BUY_SHARE_MIN = 0.58               # buy lamports / all lamports in span
FLOW_LAMPORTS_MIN = 4 * LAMPORTS
RISE_MIN = 0.15                    # price gain across the span, at least
RISE_MAX = 0.55                    # ...and at most, before it is parabolic
WHALE_SHARE_MAX = 0.28             # biggest buyer / all buy flow
TICKET_FLOOR = 20_000_000          # 0.02 SOL, safely over the round-trip bar
TICKET_TARGET = 300_000_000        # 0.30 SOL max per conviction bet
BUY_SLIPPAGE_BPS = 1_500
SELL_SLIPPAGE_BPS = 10_000         # exits must fill even in a fast dump

# --- exits -------------------------------------------------------------------
STOP = -0.07
TAKE_PROFIT = 0.22
RUNNER_GAIN = 0.70                 # unconditional exit at this gain
TRAIL_TRIGGER = 0.10               # trailing stop arms at this gain
TRAIL_DROP = 0.07                  # ...and fires this far below the peak
HOLD_LIMIT = 270                   # slots (~1.8 minutes)
QUIET_LIMIT = 200                  # slots without a trade before leaving
COOLDOWN = 1_200                   # slots before a sold coin is reconsidered

# --- guardrail lane ------------------------------------------------------------
ROUND_TRIPS_WANTED = 26            # distinct coins, margin over the 20 bar
FILLER_DELAY = 3_000               # slots before filler trades begin
FILLER_SIZE = 12_000_000           # 0.012 SOL, just over the 0.01 bar
FILLER_TAKE = 0.05
FILLER_STOP = -0.05
FILLER_HOLD = 240
FILLER_URGENT_AFTER = 36_000       # slots in (~4h): quota pace doubles
# Equity drawdown brake: shrink, then stop, conviction bets while losing.
DD_HALVE = 0.08
DD_STOP = 0.15


class Curve:
    __slots__ = ("real_quote", "complete")

    def __init__(self):
        self.real_quote = 0
        self.complete = False


class Coin:
    __slots__ = ("mint", "born_slot", "creator", "flow", "prices",
                 "last_trade", "spot", "peak", "basis", "bought_slot",
                 "cooldown_until", "creator_sold", "filler")

    def __init__(self, mint):
        self.mint = mint
        self.born_slot = None
        self.creator = None
        self.flow = deque()        # (slot, is_buy, lamports, user)
        self.prices = deque()      # (slot, price), one entry per trade
        self.last_trade = -1
        self.spot = 0.0
        self.peak = 0.0
        self.basis = 0.0           # entry price from the fill itself
        self.bought_slot = -1
        self.cooldown_until = -1
        self.creator_sold = False
        self.filler = False


class Bot:
    def __init__(self, hello):
        self.hello = hello
        self.caps = hello["caps"]
        fees = hello["fees"]
        self.tx_fee = int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])
        self.cash = int(hello["capital"]["lamports"])
        self.positions = {}        # mint -> token_amount
        self.curves = {}           # mint -> Curve
        self.coins = {}            # mint -> Coin
        self.pending = {}          # client_id -> order dict
        self.opening_slot = None
        self.ever_bought = set()
        self.round_tripped = set()
        self.sell_in_flight = set()
        self.next_id = 1
        self.last_sweep = -1
        self.start_cash = self.cash
        self.peak_equity = float(self.cash)

    # -- bookkeeping ---------------------------------------------------------
    def coin(self, mint):
        found = self.coins.get(mint)
        if found is None:
            found = self.coins[mint] = Coin(mint)
        return found

    def curve(self, mint):
        found = self.curves.get(mint)
        if found is None:
            found = self.curves[mint] = Curve()
        return found

    def absorb(self, batch):
        slot = batch["slot"]
        if self.opening_slot is None:
            self.opening_slot = slot
        for fill in batch["fills"]:
            self.pending.pop(fill["client_id"], None)
            self.sell_in_flight.discard(fill["mint"])
            if fill["status"] != "filled":
                continue
            if fill["side"] == "buy":
                tokens = int(fill["token_amount"])
                if tokens > 0:
                    coin = self.coin(fill["mint"])
                    coin.basis = int(fill["quote_lamports"]) / tokens
                    coin.bought_slot = fill["decided_slot"]
                    coin.peak = max(coin.peak, coin.basis)
            elif fill["side"] == "sell":
                if fill["mint"] in self.ever_bought:
                    self.round_tripped.add(fill["mint"])
                coin = self.coins.get(fill["mint"])
                if coin is not None:
                    coin.cooldown_until = slot + COOLDOWN
                    coin.basis = 0.0
        account = batch["account"]
        self.cash = int(account["cash_lamports"])
        self.positions = {}
        for pos in account["positions"]:
            tokens = int(pos["token_amount"])
            if tokens > 0:
                self.positions[pos["mint"]] = tokens
        for mark in batch["marks"]:
            self.curve(mark["mint"]).real_quote = int(mark["real_quote_reserves"])
        touched = []
        for event in batch["events"]:
            mint = event["mint"]
            coin = self.coin(mint)
            kind = event["event"]
            if kind == "CreateEvent":
                coin.born_slot = event["slot"]
                coin.creator = event.get("creator")
                self.curve(mint).real_quote = 0
            elif kind == "TradeEvent":
                quote = int(event["virtual_quote_reserves"])
                token = int(event["virtual_token_reserves"])
                if token > 0:
                    coin.spot = quote / token
                    coin.prices.append((event["slot"], coin.spot))
                coin.flow.append((event["slot"], bool(event["is_buy"]),
                                  int(event["sol_amount"]), event["user"]))
                coin.last_trade = event["slot"]
                if (coin.creator is not None and event["user"] == coin.creator
                        and not event["is_buy"]):
                    coin.creator_sold = True
                self.curve(mint).real_quote = int(event["real_quote_reserves"])
                horizon = event["slot"] - FLOW_SPAN
                while coin.flow and coin.flow[0][0] < horizon:
                    coin.flow.popleft()
                while coin.prices and coin.prices[0][0] < horizon:
                    coin.prices.popleft()
                touched.append(mint)
            else:  # CompleteEvent or anything terminal
                self.curve(mint).complete = True
        return touched

    def sweep(self, slot):
        if slot - self.last_sweep < 4_000:
            return
        self.last_sweep = slot
        stale = [mint for mint, coin in self.coins.items()
                 if mint not in self.positions and slot - coin.last_trade > 6_000]
        for mint in stale:
            del self.coins[mint]
            self.curves.pop(mint, None)

    def free_cash(self):
        free = self.cash
        for order in self.pending.values():
            free -= self.tx_fee
            if order["side"] == "buy":
                free -= int(order["quote_lamports"])
        return free

    def committed_count(self):
        mints = set(self.positions)
        for order in self.pending.values():
            if order["side"] == "buy":
                mints.add(order["mint"])
        return len(mints)

    def max_buy(self, mint):
        curve = self.curves.get(mint)
        if curve is None or curve.complete:
            return 0
        return curve.real_quote * self.caps["max_order_bps_of_real_reserve"] // 10_000

    # -- entry scoring ---------------------------------------------------------
    def score(self, coin, slot, filler):
        """Positive = buyable (larger is stronger); zero = pass."""
        curve = self.curves.get(coin.mint)
        if curve is None or curve.complete or coin.creator_sold:
            return 0.0
        if coin.spot <= 0 or slot < coin.cooldown_until:
            return 0.0
        if coin.mint in self.positions:
            return 0.0
        for order in self.pending.values():
            if order["side"] == "buy" and order["mint"] == coin.mint:
                return 0.0
        reserve = curve.real_quote
        floor = 13 * LAMPORTS // 10 if filler else RESERVE_FLOOR
        if reserve < floor or reserve > RESERVE_CEILING:
            return 0.0
        if (not filler and coin.born_slot is not None
                and slot - coin.born_slot > YOUTH_LIMIT):
            return 0.0
        if len(coin.flow) < (3 if filler else FLOW_TRADES_MIN):
            return 0.0
        buys = sells = biggest = 0
        buyers = set()
        for _slot, is_buy, lamports, user in coin.flow:
            if is_buy:
                buys += lamports
                buyers.add(user)
                biggest = max(biggest, lamports)
            else:
                sells += lamports
        total = buys + sells
        if total < (LAMPORTS // 5 if filler else FLOW_LAMPORTS_MIN):
            return 0.0
        share = buys / total
        if share < (0.35 if filler else BUY_SHARE_MIN):
            return 0.0
        if len(buyers) < (2 if filler else FLOW_BUYERS_MIN):
            return 0.0
        if not filler and buys and biggest / buys > WHALE_SHARE_MAX:
            return 0.0
        if len(coin.prices) < 4 or coin.prices[0][1] <= 0:
            return 0.0
        rise = coin.spot / coin.prices[0][1] - 1.0
        if rise < (-0.20 if filler else RISE_MIN) or rise > RISE_MAX:
            return 0.0
        if not filler:
            # Momentum must still be alive at the short scale: reject a
            # coin whose price already rolled over in the last ~30 slots,
            # even if the whole-span rise still looks healthy.
            recent = [p for s, p in coin.prices if s >= slot - 30]
            if len(recent) >= 3 and coin.spot < recent[0] * 0.98:
                return 0.0
        # Breadth and dominance of flow first, rise second: a rise that
        # already happened is worth less than steady broad buying.
        return (share * 2.0
                + min(len(buyers), 20) / 20.0
                + min(rise, 0.8)
                + min(total / (10 * LAMPORTS), 0.5))

    # -- exits -------------------------------------------------------------------
    def exits(self, slot):
        orders = []
        for mint in sorted(self.positions):
            if mint in self.sell_in_flight:
                continue
            coin = self.coins.get(mint)
            curve = self.curves.get(mint)
            price = coin.spot if coin is not None else 0.0
            if coin is not None and price > coin.peak:
                coin.peak = price
            leave = False
            if curve is not None and curve.complete:
                leave = True
            elif coin is not None and coin.creator_sold:
                leave = True
            elif coin is not None and coin.basis > 0 and price > 0:
                gain = price / coin.basis - 1.0
                held_for = slot - coin.bought_slot
                if coin.filler:
                    take, stop, hold = FILLER_TAKE, FILLER_STOP, FILLER_HOLD
                else:
                    take, stop, hold = TAKE_PROFIT, STOP, HOLD_LIMIT
                if gain <= stop or gain >= RUNNER_GAIN or gain >= take:
                    leave = True
                elif (not coin.filler and coin.peak > 0
                        and gain >= TRAIL_TRIGGER
                        and price <= coin.peak * (1.0 - TRAIL_DROP)):
                    leave = True
                elif held_for >= hold:
                    leave = True
                elif slot - coin.last_trade >= QUIET_LIMIT and held_for > 200:
                    leave = True
            elif (coin is not None and coin.bought_slot > 0
                    and slot - coin.bought_slot >= HOLD_LIMIT):
                leave = True
            if not leave:
                continue
            orders.append({"side": "sell", "mint": mint,
                           "token_amount": str(self.positions[mint]),
                           "max_slippage_bps": SELL_SLIPPAGE_BPS})
            self.sell_in_flight.add(mint)
        return orders

    # -- main callback -------------------------------------------------------------
    def on_batch(self, batch):
        slot = batch["slot"]
        touched = self.absorb(batch)
        self.sweep(slot)
        order_cap = self.caps["max_orders_per_batch"]
        orders = self.exits(slot)

        for mint in sorted(self.positions):
            coin = self.coin(mint)
            if coin.basis <= 0 and coin.spot > 0:
                coin.basis = coin.spot
                coin.bought_slot = slot
                coin.peak = coin.spot

        room = self.caps["max_open_positions"] - self.committed_count()
        if room <= 0 or len(orders) >= order_cap:
            return orders[:order_cap]

        elapsed = slot - (self.opening_slot or slot)
        covered = len(self.round_tripped | set(self.positions) | self.ever_bought)
        want_filler = covered < ROUND_TRIPS_WANTED and elapsed > FILLER_DELAY
        filler_per_batch = 2 if elapsed > FILLER_URGENT_AFTER else 1

        # Mark equity to spot and update the drawdown brake.
        equity = float(self.cash)
        for mint, tokens in self.positions.items():
            held = self.coins.get(mint)
            if held is not None and held.spot > 0:
                equity += tokens * held.spot
        self.peak_equity = max(self.peak_equity, equity)
        drawdown = 1.0 - equity / self.peak_equity if self.peak_equity > 0 else 0.0
        conviction_open = drawdown < DD_STOP
        ticket_target = TICKET_TARGET // 2 if drawdown >= DD_HALVE else TICKET_TARGET

        candidates = []            # (sort key, mint, is_filler)
        seen = set()
        for mint in touched:
            if mint in seen:
                continue
            seen.add(mint)
            coin = self.coins.get(mint)
            if coin is None:
                continue
            value = self.score(coin, slot, filler=False) if conviction_open else 0.0
            if value > 0:
                candidates.append((-value, mint, False))
            elif want_filler and mint not in self.ever_bought:
                value = self.score(coin, slot, filler=True)
                if value > 0:
                    candidates.append((10.0 - value, mint, True))
        if want_filler and not any(flag for _k, _m, flag in candidates):
            # Quiet stretch: scan recently active coins so the 20-coin
            # bar is never left to chance.
            for mint in sorted(self.coins):
                if mint in seen or mint in self.ever_bought:
                    continue
                coin = self.coins[mint]
                if slot - coin.last_trade > 600:
                    continue
                value = self.score(coin, slot, filler=True)
                if value > 0:
                    candidates.append((10.0 - value, mint, True))
        candidates.sort()

        cash = self.free_cash()
        fillers_sent = 0
        for _key, mint, is_filler in candidates:
            if room <= 0 or len(orders) >= order_cap:
                break
            if is_filler and fillers_sent >= filler_per_batch:
                continue
            cap = self.max_buy(mint)
            if is_filler:
                ticket = min(FILLER_SIZE, cap)
                if ticket < FILLER_SIZE:
                    continue
            else:
                ticket = min(ticket_target, cap)
                if ticket < TICKET_FLOOR:
                    continue
            if cash < ticket + self.tx_fee:
                continue
            orders.append({"side": "buy", "mint": mint,
                           "quote_lamports": str(ticket),
                           "max_slippage_bps": BUY_SLIPPAGE_BPS})
            self.ever_bought.add(mint)
            if is_filler:
                fillers_sent += 1
            coin = self.coins[mint]
            coin.filler = is_filler
            coin.basis = 0.0       # set from the fill itself
            coin.bought_slot = slot
            coin.peak = 0.0
            cash -= ticket + self.tx_fee
            room -= 1
        return orders

    def reply(self, batch):
        orders = self.on_batch(batch)
        wire = []
        for order in orders:
            cid = "o%d" % self.next_id
            self.next_id += 1
            if order["side"] == "buy":
                wire_order = {"side": "buy", "client_id": cid, "mint": order["mint"],
                              "quote_lamports": order["quote_lamports"],
                              "max_slippage_bps": order["max_slippage_bps"]}
            else:
                wire_order = {"side": "sell", "client_id": cid, "mint": order["mint"],
                              "token_amount": order["token_amount"],
                              "max_slippage_bps": order["max_slippage_bps"]}
            self.pending[cid] = wire_order
            wire.append(wire_order)
        return {"type": "reply", "seq": batch["seq"], "orders": wire}


def main():
    bot = None
    out = sys.stdout
    for line in sys.stdin:
        if not line.strip():
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            bot = Bot(msg)
        elif kind == "batch":
            reply = bot.reply(msg)
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            return


if __name__ == "__main__":
    main()
