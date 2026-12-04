#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把一个手动/外部开出来的真实仓位，补录成本地的托管周期（默认 owner=manual）。

为什么需要：策略只认自己记过账的周期，手动开的仓在本地是“未托管持仓”，
策略永远不会替你平，也不会出现在成交/绩效数据里。这个脚本只做**记账**：
读交易所官方 positionRisk + userTrades，反推出当前这笔仓位的开仓成交，
写成本地 position / order / fills。它不下单、不平仓、不改交易所任何状态。

owner=manual 的含义：
    - 没有任何策略循环扫描它，不会被止盈止损自动平掉
    - 不参与连亏熔断、不占策略名额上限
    - 但对账仍在跑：你以后平掉这仓，下一分钟自动识别为 closed 并结算入账
    - 会占用该 symbol/side 的托管名额，防止策略再开一笔同向仓把持仓混在一起

用法:
    python3 scripts/import_external_open.py BTCUSDT --side SHORT               # 干跑
    python3 scripts/import_external_open.py BTCUSDT --side SHORT --apply       # 写库
    python3 scripts/import_external_open.py ETHUSDT --side LONG --owner manual --days 21 --apply
"""
import argparse
import hashlib
import hmac
import json
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONF_PATH = os.path.join(ROOT, "conf", "app.conf")
BASE = "https://fapi.binance.com"
ALLOWED_OWNERS = ("manual", "auto_strategy", "new_coin_rush", "funding_rate", "notice_auto_order")


def load_conf():
    text = open(CONF_PATH, encoding="utf-8").read()

    def pick(name, default=""):
        m = re.search(r"^\s*%s\s*=\s*(.+)$" % re.escape(name), text, re.M)
        return m.group(1).strip().strip('"').strip() if m else default

    db_rel = pick("path", "db/coin.db").split("?")[0]
    db_path = db_rel if os.path.isabs(db_rel) else os.path.normpath(os.path.join(ROOT, db_rel))
    return pick("api_key"), pick("api_secret"), db_path


class Client:
    def __init__(self, key, secret):
        self.key, self.secret = key, secret

    def get(self, path, params):
        params = dict(params)
        params["timestamp"] = int(time.time() * 1000)
        params.setdefault("recvWindow", 10000)
        q = urllib.parse.urlencode(params)
        sig = hmac.new(self.secret.encode(), q.encode(), hashlib.sha256).hexdigest()
        req = urllib.request.Request("%s%s?%s&signature=%s" % (BASE, path, q, sig),
                                     headers={"X-MBX-APIKEY": self.key})
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=25) as resp:
                    return json.load(resp)
            except Exception as exc:
                if attempt == 2:
                    raise SystemExit("币安接口失败 %s: %s" % (path, exc))
                time.sleep(1.5)


def fetch_trades(client, symbol, start_ms, end_ms):
    """币安 userTrades 单个时间窗最多 7 天，这里按 6 天切片并用 fromId 翻页。"""
    out, seen, step = [], set(), 6 * 86400_000
    cursor = start_ms
    while cursor < end_ms:
        window_end = min(cursor + step, end_ms)
        batch = client.get("/fapi/v1/userTrades",
                           {"symbol": symbol, "startTime": cursor, "endTime": window_end, "limit": 1000})
        while True:
            for t in batch:
                if t["id"] not in seen:
                    seen.add(t["id"])
                    out.append(t)
            if len(batch) < 1000:
                break
            batch = client.get("/fapi/v1/userTrades",
                               {"symbol": symbol, "fromId": batch[-1]["id"] + 1,
                                "endTime": window_end, "limit": 1000})
            if not batch:
                break
        cursor = window_end + 1
    return out


def reconstruct_cycle(trades, side, live_qty):
    """从最新成交往回累计，找出产生当前仓位的那一段开仓成交。"""
    open_side = "BUY" if side == "LONG" else "SELL"
    usable = [t for t in trades
              if (t.get("positionSide") in ("", "BOTH") or t.get("positionSide") == side)]
    usable.sort(key=lambda t: (t["time"], t["id"]))
    acc, picked = 0.0, []
    for t in reversed(usable):
        qty = float(t["qty"])
        acc += qty if t["side"] == open_side else -qty
        picked.append(t)
        if acc >= live_qty - 1e-12:
            break
    picked.reverse()
    return acc, picked, open_side


def main():
    ap = argparse.ArgumentParser(description="把外部开仓补录为本地托管周期")
    ap.add_argument("symbol")
    ap.add_argument("--side", required=True, choices=["LONG", "SHORT"])
    ap.add_argument("--owner", default="manual", choices=ALLOWED_OWNERS)
    ap.add_argument("--days", type=int, default=14, help="向前回溯天数，默认 14")
    ap.add_argument("--apply", action="store_true", help="实际写库（默认干跑）")
    args = ap.parse_args()

    symbol = args.symbol.upper().strip()
    key, secret, db_path = load_conf()
    if not key or not secret:
        raise SystemExit("conf/app.conf 缺少 api_key / api_secret")
    db = sqlite3.connect(db_path, timeout=15)
    client = Client(key, secret)

    # 1) 本地already托管？绝不重复记账
    row = db.execute(
        "SELECT id,owner,managed_qty,status FROM futures_managed_positions "
        "WHERE symbol=? AND position_side=? AND status IN ('active','suspended','reconcile_required')",
        (symbol, args.side)).fetchone()
    if row:
        raise SystemExit("本地已有同向托管周期 #%s（owner=%s, qty=%s, status=%s），拒绝重复补录"
                         % (row[0], row[1], row[2], row[3]))

    # 2) 交易所真实持仓
    risks = client.get("/fapi/v2/positionRisk", {"symbol": symbol})
    live = None
    for r in risks:
        amt = float(r.get("positionAmt") or 0)
        pside = r.get("positionSide") or "BOTH"
        if abs(amt) <= 0:
            continue
        if pside not in ("BOTH", args.side):
            continue
        signed_side = "LONG" if amt > 0 else "SHORT"
        if signed_side == args.side:
            live = r
            break
    if not live:
        raise SystemExit("交易所当前没有 %s %s 的持仓，无需补录" % (symbol, args.side))
    live_qty = abs(float(live["positionAmt"]))
    live_entry = float(live.get("entryPrice") or 0)
    leverage = live.get("leverage")

    # 3) 反推开仓成交
    end_ms = int(time.time() * 1000)
    start_ms = end_ms - args.days * 86400_000
    trades = fetch_trades(client, symbol, start_ms, end_ms)
    acc, picked, open_side = reconstruct_cycle(trades, args.side, live_qty)
    if not picked:
        raise SystemExit("回溯范围内没有可用成交，无法反推开仓明细")
    if abs(acc - live_qty) > max(1e-12, live_qty * 1e-9):
        raise SystemExit(
            "成交累计 %.12f 与交易所持仓 %.12f 不一致（可能开仓早于 %d 天或含转账/ADL），"
            "请加大 --days 后重试" % (acc, live_qty, args.days))

    notional = sum(float(t["qty"]) * float(t["price"]) for t in picked)
    total_qty = sum(float(t["qty"]) for t in picked)
    avg_price = notional / total_qty if total_qty else 0.0
    if live_entry > 0 and abs(avg_price - live_entry) / live_entry > 0.005:
        print("! 警告：反推均价 %.8f 与交易所 entryPrice %.8f 偏差超过 0.5%%" % (avg_price, live_entry))

    groups = {}
    for t in picked:
        groups.setdefault(str(t["orderId"]), []).append(t)
    order_ids = sorted(groups, key=lambda oid: min(t["time"] for t in groups[oid]))

    print("标的 %s %s  owner=%s  杠杆=%s" % (symbol, args.side, args.owner, leverage))
    print("交易所持仓 %.12f @ %.8f" % (live_qty, live_entry))
    print("反推开仓 %.12f @ %.8f（%d 笔成交 / %d 个订单）" % (
        total_qty, avg_price, len(picked), len(order_ids)))
    for oid in order_ids:
        g = groups[oid]
        print("  + 开仓订单 %s  %s  张=%s @%s" % (
            oid, time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(g[0]["time"] / 1000)),
            sum(float(t["qty"]) for t in g),
            sum(float(t["qty"]) * float(t["price"]) for t in g) / sum(float(t["qty"]) for t in g)))

    if not args.apply:
        print("\n[干跑] 未写库。确认无误后加 --apply 执行。")
        return

    now_ms = int(time.time() * 1000)
    opened_at = int(picked[0]["time"])
    source_ref = "external_open:%s:%d" % (symbol, opened_at)
    cur = db.cursor()
    cur.execute("BEGIN")
    cur.execute(
        "INSERT INTO futures_managed_positions(account_id,owner,symbol,position_side,managed_qty,"
        "entry_price,status,source_ref,created_at,updated_at,closed_at,last_reconciled_at,"
        "settlement_status,settlement_processed_at,settlement_pnl_sign) "
        "VALUES('main',?,?,?,?,?,'active',?,?,?,0,0,'open',0,0)",
        (args.owner, symbol, args.side, total_qty, avg_price, source_ref, opened_at, now_ms))
    position_id = cur.lastrowid
    for oid in order_ids:
        g = groups[oid]
        qty = sum(float(t["qty"]) for t in g)
        # 账本里可能已有这条订单（例如提交成功但建仓失败），此时复用它而不是造重复行
        existing = db.execute(
            "SELECT client_order_id FROM futures_managed_orders WHERE exchange_order_id=? "
            "ORDER BY id DESC LIMIT 1", (oid,)).fetchone()
        if existing:
            client_id = existing[0]
            cur.execute("UPDATE futures_managed_orders SET position_id=?, updated_at=? WHERE client_order_id=?",
                        (position_id, now_ms, client_id))
        else:
            # 交易所订单号可能与本进程的单号冲突，这里统一用可追溯的本地前缀
            client_id = "extm_%s_%s" % (oid[-8:], hashlib.sha256(source_ref.encode()).hexdigest()[:6])
            cur.execute(
                "INSERT INTO futures_managed_orders(account_id,owner,symbol,position_side,intent,"
                "client_order_id,exchange_order_id,requested_qty,filled_qty,order_type,status,"
                "source_ref,created_at,updated_at,last_reconciled_at,position_id) "
                "VALUES('main',?,?,?,'open',?,?,?,?,'MARKET','filled',?,?,?,?,?)",
                (args.owner, symbol, args.side, client_id, oid, qty, qty,
                 source_ref, int(g[0]["time"]), now_ms, now_ms, position_id))
        for t in g:
            # 成交可能已被 REST 校验写入但没归属周期，这里按主键回填归属而不是新插一行
            cur.execute(
                "INSERT INTO futures_trade_fills(market,account_id,symbol,order_id,trade_id,position_id,"
                "client_order_id,intent,position_side,qty,price,commission,commission_asset,"
                "realized_pnl,pnl_asset,trade_time,rest_verified) "
                "VALUES('USDM','main',?,?,?,?,?,'open',?,?,?,?,?,?,'USDT',?,1) "
                "ON CONFLICT(market,account_id,symbol,order_id,trade_id) DO UPDATE SET "
                "position_id=excluded.position_id, client_order_id=excluded.client_order_id, "
                "intent=excluded.intent, position_side=excluded.position_side, rest_verified=1",
                (symbol, oid, str(t["id"]), position_id, client_id, args.side,
                 float(t["qty"]), float(t["price"]), float(t["commission"]),
                 t["commissionAsset"], float(t["realizedPnl"]), int(t["time"])))
    db.commit()

    print("\n已写库：周期 #%d，订单 %d 条，成交 %d 条，source_ref=%s" % (
        position_id, len(order_ids), len(picked), source_ref))
    print("该周期不会被执行任何策略开平；你平掉仓位后，下一次对账会自动结算入账。")


if __name__ == "__main__":
    main()
