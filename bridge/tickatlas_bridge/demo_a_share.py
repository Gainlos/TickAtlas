"""Realistic A-share SZSE & SSE dual-table CSV generator.

Generates authentic order + trade CSV pairs featuring:
  - 09:15-09:25 Opening call auction + 09:25:00 uncrossing trades -> real 09:30 book
  - 22+ active price levels per side (so >Ask10 / <Bid10 far-depth radar is genuinely populated!)
  - Four authentic event-driven microstructure regimes (NOT mocked arrays):
      1. Iceberg Sell Absorption (09:45-09:56): thin visible ask tip repeatedly refilled against aggressive buys
      2. Spoofing Bid Wall (10:25-10:33): huge tail-of-queue fake bids canceled via ExecType='4' / OrderType='D'
      3. Market-Maker Far-Depth Synchronized Pull (13:12-13:15): levels 12-20 canceled across both sides -> vacuum drop
      4. Institutional TWAP & VWAP Slicing (13:45-14:35): periodic equal buys, then volume-proportional buys
  - 14:57-15:00 Closing call auction
"""

from __future__ import annotations

import csv
from pathlib import Path
import random

from .engine.clock import SECOND, format_session_us


def _fmt_szse_time(t_us: int, date_prefix: str = "20261226") -> str:
    s = format_session_us(t_us, decimals=3)
    return date_prefix + s.replace(":", "").replace(".", "")


def _fmt_sse_time(t_us: int) -> str:
    return format_session_us(t_us, decimals=3)


def generate_a_share_dual_csv(
    out_dir: str | Path,
    exchange: str = "SZSE",
    symbol: str | None = None,
    seed: int = 20261226,
    density: str = "standard",
) -> tuple[Path, Path, dict[str, str]]:
    """Write genuine SZSE or SSE (order.csv, trade.csv) dual tables and return their paths."""
    ex = exchange.upper()
    assert ex in ("SZSE", "SSE")
    sym = symbol or ("000001.SZ" if ex == "SZSE" else "688981.SH")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    order_path = out / f"{sym}_{ex.lower()}_orders.csv"
    trade_path = out / f"{sym}_{ex.lower()}_trades.csv"

    rng = random.Random(seed + (1 if ex == "SZSE" else 97))
    base_tick = 2536 if ex == "SZSE" else 4844  # ¥25.36 / ¥48.44
    best_bid = base_tick
    # Track resting queues per (side, tick): list of [oid, rem_qty]
    book: dict[tuple[int, int], list[list[int]]] = {}

    orders_rows: list[list[object]] = []
    trades_rows: list[list[object]] = []
    seq = 0
    channel = 2011 if ex == "SZSE" else 1

    def next_seq() -> int:
        nonlocal seq
        seq += 1
        return seq

    def emit_add(t_us: int, sd: int, tk: int, qty: int) -> int:
        oid = next_seq()
        book.setdefault((sd, tk), []).append([oid, qty])
        if ex == "SZSE":
            orders_rows.append([
                channel, oid, sym, f"{tk / 100:.2f}", qty, "1" if sd == 1 else "2", "2", _fmt_szse_time(t_us)
            ])
        else:
            orders_rows.append([
                oid, channel, sym, _fmt_sse_time(t_us), "A", oid, f"{tk / 100:.2f}", qty, "B" if sd == 1 else "S"
            ])
        return oid

    def emit_cancel(t_us: int, sd: int, tk: int, idx_in_q: int = -1, cancel_qty: int | None = None) -> int:
        qlist = book.get((sd, tk))
        if not qlist:
            return 0
        pos = idx_in_q if idx_in_q >= 0 else len(qlist) - 1
        if pos >= len(qlist):
            pos = len(qlist) - 1
        oid, rem = qlist[pos]
        cq = rem if (cancel_qty is None or cancel_qty >= rem) else cancel_qty
        if cq <= 0:
            return 0
        qlist[pos][1] -= cq
        if qlist[pos][1] <= 0:
            qlist.pop(pos)
        if not qlist:
            book.pop((sd, tk), None)

        sq = next_seq()
        if ex == "SZSE":
            # SZSE cancels live in the trade table with ExecType='4'
            trades_rows.append([
                channel, sq, sym,
                oid if sd == 1 else 0,
                oid if sd == -1 else 0,
                "0.00", cq, "4", _fmt_szse_time(t_us),
            ])
        else:
            # SSE cancels live in the order table with OrderType='D'
            orders_rows.append([
                sq, channel, sym, _fmt_sse_time(t_us), "D", oid, f"{tk / 100:.2f}", cq, "B" if sd == 1 else "S"
            ])
        return cq

    def emit_aggressive_fill(t_us: int, agg_sd: int, tk: int, qty: int) -> int:
        """Consume FIFO head of passive resting orders at (passive_sd, tk)."""
        passive_sd = -agg_sd
        qlist = book.get((passive_sd, tk))
        if not qlist:
            return 0

        # For SZSE: aggressor order arrives first in orders table;
        # For SSE: immediate fills omit aggressor order in orders table ~65% of the time (authentic SSE behavior!)
        agg_oid = next_seq()
        emit_agg_order = ex == "SZSE" or rng.random() < 0.35
        if emit_agg_order:
            if ex == "SZSE":
                orders_rows.append([
                    channel, agg_oid, sym, f"{tk / 100:.2f}", qty, "1" if agg_sd == 1 else "2", "2", _fmt_szse_time(t_us)
                ])
            else:
                orders_rows.append([
                    agg_oid, channel, sym, _fmt_sse_time(t_us), "A", agg_oid, f"{tk / 100:.2f}", qty, "B" if agg_sd == 1 else "S"
                ])

        filled = 0
        rem_need = qty
        while rem_need > 0 and qlist:
            p_oid, p_rem = qlist[0]
            take = min(rem_need, p_rem)
            qlist[0][1] -= take
            if qlist[0][1] <= 0:
                qlist.pop(0)
            rem_need -= take
            filled += take

            sq = next_seq()
            bid_oid = agg_oid if agg_sd == 1 else p_oid
            ask_oid = p_oid if agg_sd == 1 else agg_oid
            if ex == "SZSE":
                trades_rows.append([
                    channel, sq, sym, bid_oid, ask_oid, f"{tk / 100:.2f}", take, "F", _fmt_szse_time(t_us)
                ])
            else:
                trades_rows.append([
                    sq, channel, sym, _fmt_sse_time(t_us), f"{tk / 100:.2f}", take, bid_oid, ask_oid,
                    "B" if agg_sd == 1 else "S",
                ])

        if not qlist:
            book.pop((passive_sd, tk), None)

        # If SZSE aggressor had leftover (shouldn't happen if qty <= available), cancel remainder cleanly
        if emit_agg_order and rem_need > 0:
            sq = next_seq()
            if ex == "SZSE":
                trades_rows.append([
                    channel, sq, sym,
                    agg_oid if agg_sd == 1 else 0,
                    agg_oid if agg_sd == -1 else 0,
                    "0.00", rem_need, "4", _fmt_szse_time(t_us),
                ])
            else:
                orders_rows.append([
                    sq, channel, sym, _fmt_sse_time(t_us), "D", agg_oid, f"{tk / 100:.2f}", rem_need,
                    "B" if agg_sd == 1 else "S",
                ])
        return filled

    # =========================================================================
    # Phase 1: 09:15:00 - 09:25:00 Opening Call Auction (populate 22 levels/side)
    # =========================================================================
    for lv in range(22):
        # 2-4 orders per level across bid and ask -> realistic FIFO brick variety
        for k in range(rng.randint(2, 4)):
            t_b = int((10 + lv * 18 + k * 7 + rng.random() * 5) * SECOND)
            q_b = rng.randint(40, 220) if k > 0 else rng.randint(220, 650)
            emit_add(t_b, 1, best_bid - lv, q_b)
            t_a = int((12 + lv * 18 + k * 7 + rng.random() * 5) * SECOND)
            q_a = rng.randint(40, 220) if k > 0 else rng.randint(220, 650)
            emit_add(t_a, -1, best_bid + 1 + lv, q_a)

    # Crossing orders during 09:20-09:24 matched at 09:25:00.050
    auc_pairs: list[tuple[int, int, int]] = []
    for k in range(18):
        t_o = int((320 + k * 12) * SECOND)
        q_m = rng.randint(100, 450)
        b_id = emit_add(t_o, 1, best_bid + 1, q_m)
        a_id = emit_add(t_o + 200_000, -1, best_bid + 1, q_m)
        auc_pairs.append((b_id, a_id, q_m))

    # 09:25:00.050 Opening auction uncrossing fills
    t_uncross = 600 * SECOND + 50_000
    for idx_m, (b_id, a_id, q_m) in enumerate(auc_pairs):
        for sd_u, oid_u in ((1, b_id), (-1, a_id)):
            ql = book.get((sd_u, best_bid + 1), [])
            for p_i, item in enumerate(ql):
                if item[0] == oid_u:
                    ql.pop(p_i)
                    break
        sq = next_seq()
        t_m = t_uncross + idx_m * 1_000
        if ex == "SZSE":
            trades_rows.append([channel, sq, sym, b_id, a_id, f"{(best_bid + 1) / 100:.2f}", q_m, "F", _fmt_szse_time(t_m)])
        else:
            trades_rows.append([sq, channel, sym, _fmt_sse_time(t_m), f"{(best_bid + 1) / 100:.2f}", q_m, b_id, a_id, "N"])

    # Helper to shift best_bid cleanly by 1 tick while preserving 22 levels
    def shift_mid(t_us: int, delta: int) -> None:
        nonlocal best_bid
        if delta > 0:
            # Lift current Ask1 (best_bid + 1)
            ask1_tk = best_bid + 1
            ql = book.get((-1, ask1_tk))
            if ql:
                tot_a1 = sum(x[1] for x in ql)
                emit_aggressive_fill(t_us, 1, ask1_tk, tot_a1)
            # Clear far bid edge (best_bid - 21)
            far_b = best_bid - 21
            while book.get((1, far_b)):
                emit_cancel(t_us + 200, 1, far_b)
            best_bid += 1
            emit_add(t_us + 400, 1, best_bid, rng.randint(150, 480))
            emit_add(t_us + 600, -1, best_bid + 22, rng.randint(120, 420))
        elif delta < 0:
            # Hit current Bid1 (best_bid)
            bid1_tk = best_bid
            ql = book.get((1, bid1_tk))
            if ql:
                tot_b1 = sum(x[1] for x in ql)
                emit_aggressive_fill(t_us, -1, bid1_tk, tot_b1)
            far_a = best_bid + 22
            while book.get((-1, far_a)):
                emit_cancel(t_us + 200, -1, far_a)
            best_bid -= 1
            emit_add(t_us + 400, -1, best_bid + 1, rng.randint(150, 480))
            emit_add(t_us + 600, 1, best_bid - 21, rng.randint(120, 420))

    # =========================================================================
    # Phase 2: 09:30:00 (900s) - 14:57:00 (15120s) Continuous Trading
    # =========================================================================
    # Regimes in session seconds (900s = 09:30, 8100s = 11:30/13:00):
    #   Iceberg sell:   1800s..2460s (09:45 - 09:56)
    #   Spoofing bid:   4200s..4680s (10:25 - 10:33)
    #   MM far pull:    8820s..9000s (13:12 - 13:15)
    #   TWAP slicing:  10800s..12300s (13:45 - 14:10)
    #   VWAP slicing:  12300s..13800s (14:10 - 14:35)
    base_events_per_sec = 4 if density == "compact" else 14
    iceberg_tick = 0
    spoof_tick = 0
    spoof_oids: list[int] = []
    mm_pulled = False

    for sec in range(900, 15120):
        t_base = sec * SECOND
        in_iceberg = 1800 <= sec <= 2460
        in_spoof = 4200 <= sec <= 4680
        in_mm_pull = 8820 <= sec <= 8940
        in_twap = 10800 <= sec < 12300
        in_vwap = 12300 <= sec <= 13800

        # --- Regime 1: Authentic Iceberg Sell Absorption ---
        if sec == 1800:
            iceberg_tick = best_bid + 1
            # Keep Ask1 visibly thin (~110 lots)
            while book.get((-1, iceberg_tick)):
                emit_cancel(t_base + 1_000, -1, iceberg_tick)
            emit_add(t_base + 5_000, -1, iceberg_tick, 120)
        if in_iceberg and sec % 6 == 0:
            # Aggressive buyer sweeps visible Ask1 + iceberg auto-refills silently
            for burst in range(3):
                tb = t_base + 80_000 + burst * 180_000
                ql = book.get((-1, iceberg_tick))
                avail = sum(x[1] for x in ql) if ql else 0
                if avail < 100:
                    emit_add(tb - 20_000, -1, iceberg_tick, 120)
                    avail += 120
                emit_aggressive_fill(tb, 1, iceberg_tick, min(avail, 115))
                # Instant iceberg replenishment
                emit_add(tb + 15_000, -1, iceberg_tick, rng.randint(105, 135))
        if sec == 2461:
            # Buyer exhausts -> price drops 4 ticks after iceberg resistance
            for k in range(4):
                shift_mid(t_base + k * 90_000, -1)

        # --- Regime 2: Authentic Spoofing Bid Wall (tail of FIFO queue!) ---
        if sec == 4200:
            spoof_tick = best_bid - 2
            # Small retail orders at head, huge fake bid order at tail
            emit_add(t_base + 10_000, 1, spoof_tick, 65)
            emit_add(t_base + 20_000, 1, spoof_tick, 90)
            spoof_oids.append(emit_add(t_base + 30_000, 1, spoof_tick, 13_600))
            spoof_oids.append(emit_add(t_base + 35_000, 1, spoof_tick - 1, 5_400))
        if 4230 <= sec <= 4500 and sec % 45 == 0:
            # Price lured upward while fake bid wall sits below
            shift_mid(t_base + 40_000, 1)
        if 4560 <= sec <= 4675 and sec % 22 == 0 and best_bid > spoof_tick + 1:
            # Price retreats toward spoof wall
            shift_mid(t_base + 40_000, -1)
        if sec == 4678:
            # Cliff cancellation right before price touches spoof wall!
            while book.get((1, spoof_tick)) and len(book[(1, spoof_tick)]) > 2:
                emit_cancel(t_base + 120_000, 1, spoof_tick, -1)
            while book.get((1, spoof_tick - 1)) and sum(x[1] for x in book[(1, spoof_tick - 1)]) > 1000:
                emit_cancel(t_base + 140_000, 1, spoof_tick - 1, -1)
        if sec == 4680:
            # Price crashes straight through vacated price
            for k in range(5):
                shift_mid(t_base + k * 80_000, -1)

        # --- Regime 3: Authentic Market-Maker Far-Depth Synchronized Pull (>Ask10 / <Bid10) ---
        if sec == 8820:
            # Pre-load heavy market-maker quotes at depths 11..19 on both sides
            for lv in range(11, 20):
                emit_add(t_base + lv * 10_000, -1, best_bid + 1 + lv, rng.randint(1200, 2600))
                emit_add(t_base + lv * 10_000 + 5_000, 1, best_bid - lv, rng.randint(1400, 2900))
        if sec == 8880 and not mm_pulled:
            mm_pulled = True
            # Synchronized defensive pull across depths 11..19 on BOTH sides (no replenishment -> passes Quote-Shift filter!)
            for lv in range(11, 20):
                emit_cancel(t_base + lv * 4_000, -1, best_bid + 1 + lv, -1)
                emit_cancel(t_base + lv * 4_000 + 2_000, 1, best_bid - lv, -1)
            # Also thin inner book slightly -> liquidity vacuum drop
            for lv in range(1, 7):
                emit_cancel(t_base + 180_000 + lv * 3_000, 1, best_bid - lv, -1)
        if 8883 <= sec <= 8892 and sec % 2 == 0:
            shift_mid(t_base + 250_000, -1)

        # --- Regime 4: Institutional TWAP & VWAP Slicing ---
        if in_twap and (sec - 10800) % 15 == 0:
            a1 = best_bid + 1
            if not book.get((-1, a1)) or sum(x[1] for x in book[(-1, a1)]) < 320:
                emit_add(t_base + 10_000, -1, a1, 450)
            emit_aggressive_fill(t_base + 50_000, 1, a1, rng.randint(270, 295))
            if (sec - 10800) % 180 == 0:
                shift_mid(t_base + 200_000, 1)
        if in_vwap:
            prog = (sec - 12300) / 1500.0
            interval = 12 if prog < 0.45 else (7 if prog < 0.78 else 4)
            if (sec - 12300) % interval == 0:
                a1 = best_bid + 1
                sz = int(150 + 240 * (prog ** 1.4))
                if not book.get((-1, a1)) or sum(x[1] for x in book[(-1, a1)]) < sz + 80:
                    emit_add(t_base + 10_000, -1, a1, sz + 220)
                emit_aggressive_fill(t_base + 60_000, 1, a1, sz)
                if (sec - 12300) % 210 == 0:
                    shift_mid(t_base + 220_000, 1)

        # --- Organic background order flow across 22 levels ---
        u_mult = 1.6 if (sec < 1800 or sec > 14220) else 1.0
        n_ev = max(2, int(base_events_per_sec * u_mult))
        for k in range(n_ev):
            tk_t = t_base + int((k + 0.2 + 0.6 * rng.random()) * (SECOND / n_ev))
            sd = 1 if rng.random() < 0.5 else -1
            lv = 0 if rng.random() < 0.38 else (rng.randint(1, 9) if rng.random() < 0.78 else rng.randint(10, 21))
            tk = (best_bid - lv) if sd == 1 else (best_bid + 1 + lv)
            if in_iceberg and sd == -1 and tk == iceberg_tick:
                continue
            ql = book.get((sd, tk), [])
            if len(ql) < 2 or (len(ql) < 7 and rng.random() < 0.48):
                # Occasional legitimate big order (>10,000 lots)
                big = rng.random() < 0.00045
                q_add = rng.randint(10_500, 16_000) if big else rng.randint(15, 380)
                emit_add(tk_t, sd, tk, q_add)
            elif lv == 0 and rng.random() < 0.55:
                avail = ql[0][1]
                fill_q = avail if (avail <= 20 or rng.random() < 0.65) else rng.randint(10, avail - 1)
                emit_aggressive_fill(tk_t, -sd, tk, fill_q)
            else:
                emit_cancel(tk_t, sd, tk, rng.randrange(len(ql)))

        # Mild organic price walk outside pinned regimes
        if not in_iceberg and not in_spoof and not in_mm_pull and rng.random() < 0.022:
            drift = 0.50 + (base_tick - best_bid) * 0.004
            shift_mid(t_base + 880_000, 1 if rng.random() < drift else -1)

    # =========================================================================
    # Phase 3: 14:57:00 - 15:00:00 Closing Call Auction
    # =========================================================================
    close_pairs: list[tuple[int, int, int]] = []
    for k in range(15):
        t_c = (15125 + k * 10) * SECOND
        q_c = rng.randint(120, 500)
        b_id = emit_add(t_c, 1, best_bid, q_c)
        a_id = emit_add(t_c + 100_000, -1, best_bid, q_c)
        close_pairs.append((b_id, a_id, q_c))
    t_close_match = 15300 * SECOND + 20_000
    for idx_m, (b_id, a_id, q_c) in enumerate(close_pairs):
        sq = next_seq()
        t_m = t_close_match + idx_m * 1_000
        if ex == "SZSE":
            trades_rows.append([channel, sq, sym, b_id, a_id, f"{best_bid / 100:.2f}", q_c, "F", _fmt_szse_time(t_m)])
        else:
            trades_rows.append([sq, channel, sym, _fmt_sse_time(t_m), f"{best_bid / 100:.2f}", q_c, b_id, a_id, "N"])

    # Write CSV files
    if ex == "SZSE":
        order_header = ["ChannelNo", "ApplSeqNum", "SecurityID", "Price", "OrderQty", "Side", "OrdType", "TransactTime"]
        trade_header = ["ChannelNo", "ApplSeqNum", "SecurityID", "BidApplSeqNum", "OfferApplSeqNum", "LastPx", "LastQty", "ExecType", "TransactTime"]
    else:
        order_header = ["BizIndex", "Channel", "SecurityID", "TickTime", "OrderType", "OrderNo", "Price", "OrderQty", "Side"]
        trade_header = ["BizIndex", "Channel", "SecurityID", "TickTime", "TradePrice", "TradeQty", "BuyOrderNo", "SellOrderNo", "TradeBSFlag"]

    with order_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(order_header)
        w.writerows(orders_rows)
    with trade_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(trade_header)
        w.writerows(trades_rows)

    regimes = {
        "iceberg": "09:45:00 – 09:56:00",
        "spoofing": "10:25:00 – 10:33:00",
        "mmpull": "13:12:00 – 13:15:00",
        "algo": "13:45:00 – 14:35:00",
    }
    return order_path, trade_path, regimes
