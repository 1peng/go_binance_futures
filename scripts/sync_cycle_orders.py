#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""按周期 ID 从币安官方 userTrades 回填本地订单/成交台账。

背景：托管周期平仓时若走的是外部单（clientOrderId 非 aut_/rush_/notice_/fund_/agt_），
或成交行在 REST 对账时丢失，本地只有开仓单，结算会一直停在 incomplete
（日志：both opening and closing execution are required）。本脚本只做
“从交易所读事实 -> 补本地账本”，不下单、不平仓、不改仓位数量。

用法:
    python3 scripts/sync_cycle_orders.py 17            # 干跑，只打印计划
    python3 scripts/sync_cycle_orders.py 17 --apply    # 落库并等待结算
    python3 scripts/sync_cycle_orders.py --pending     # 列出未结算周期
    python3 scripts/sync_cycle_orders.py 17 --kind coinm --apply

安全约束:
    - 只处理时间窗 [created_at - slack, closed_at + slack] 内的成交
    - 订单号已绑定到别的周期则跳过，绝不抢占
    - 已存在的 order/trade 记录不改数值，只补缺失字段
    - 开仓/平仓数量不一致时只告警，仍写库交由结算逻辑判定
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

USDM_BASE = "https://fapi.binance.com"
COINM_BASE = "https://dapi.binance.com"
ALGO_TYPES = {"STOP", "TAKE_PROFIT", "STOP_MARKET", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}


# ---------------------------------------------------------------- 配置 / 数据库

def load_conf():
    text = open(CONF_PATH, encoding="utf-8").read()

    def pick(name, default=""):
        m = re.search(r"^\s*%s\s*=\s*(.+)$" % re.escape(name), text, re.M)
        return m.group(1).strip().strip('"').strip() if m else default

    db_rel = pick("path", "db/coin.db").split("?")[0]  # 去掉 DSN 里的 _journal_mode 等参数
    db_path = db_rel if os.path.isabs(db_rel) else os.path.normpath(os.path.join(ROOT, db_rel))
    return pick("api_key"), pick("api_secret"), db_path


class SignedClient:
    def __init__(self, key, secret, base):
        self.key, self.secret, self.base = key, secret, base

    def get(self, path, params):
        params = dict(params)
        params["timestamp"] = int(time.time() * 1000)
        params.setdefault("recvWindow", 10000)
        query = urllib.parse.urlencode(params)
        sig = hmac.new(self.secret.encode(), query.encode(), hashlib.sha256).hexdigest()
        url = "%s%s?%s&signature=%s" % (self.base, path, query, sig)
        req = urllib.request.Request(url, headers={"X-MBX-APIKEY": self.key})
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=25) as resp:
                    return json.load(resp)
            except Exception as exc:  # 网络抖动重试一次
                if attempt == 2:
                    raise SystemExit("币安接口请求失败: %s (%s)" % (path, exc))
                time.sleep(1.5)


# ---------------------------------------------------------------- 周期与台账

def fetch_position(db, kind, pid):
    if kind == "usdm":
        row = db.execute(
            "SELECT id,account_id,owner,symbol,position_side,entry_price,managed_qty,status,"
            "created_at,closed_at,settlement_status FROM futures_managed_positions WHERE id=?",
            (pid,)).fetchone()
        if not row:
            return None
        keys = ["id", "account_id", "owner", "symbol", "position_side", "entry_price",
                "managed_qty", "status", "created_at", "closed_at", "settlement_status"]
    else:
        row = db.execute(
            "SELECT id,'main',symbol,symbol,position_side,entry_price,opened_contracts,"
            "status,created_at,closed_at,status FROM coin_m_managed_positions WHERE id=?",
            (pid,)).fetchone()
        if not row:
            return None
        keys = ["id", "account_id", "owner", "symbol", "position_side", "entry_price",
                "managed_qty", "status", "created_at", "closed_at", "settlement_status"]
    return dict(zip(keys, row))


def fetch_orders(db, kind, pid):
    if kind == "usdm":
        cols = ("id,position_id,intent,client_order_id,COALESCE(exchange_order_id,''),"
                "requested_qty,filled_qty,order_type,status,source_ref")
        rows = db.execute("SELECT %s FROM futures_managed_orders WHERE position_id=? ORDER BY id" % cols,
                          (pid,)).fetchall()
        keys = ["id", "position_id", "intent", "client_order_id", "exchange_order_id",
                "requested_qty", "filled_qty", "order_type", "status", "source_ref"]
    else:
        cols = ("id,position_id,intent,client_order_id,COALESCE(exchange_order_id,''),"
                "requested_contracts,filled_contracts,order_type,status,''")
        rows = db.execute("SELECT %s FROM coin_m_managed_orders WHERE position_id=? ORDER BY id" % cols,
                          (pid,)).fetchall()
        keys = ["id", "position_id", "intent", "client_order_id", "exchange_order_id",
                "requested_qty", "filled_qty", "order_type", "status", "source_ref"]
    return [dict(zip(keys, r)) for r in rows]


def fetch_fills(db, kind, pid):
    if kind == "usdm":
        rows = db.execute(
            "SELECT order_id,trade_id,COALESCE(position_id,0),COALESCE(intent,''),qty,"
            "rest_verified FROM futures_trade_fills WHERE position_id=? OR "
            "(position_id IS NULL AND symbol=(SELECT symbol FROM futures_managed_positions WHERE id=?))",
            (pid, pid)).fetchall()
        return [{"order_id": r[0], "trade_id": r[1], "position_id": r[2],
                 "intent": r[3], "qty": float(r[4]), "rest_verified": r[5]} for r in rows]
    rows = db.execute(
        "SELECT CAST(order_id AS TEXT),trade_id,COALESCE(position_id,0),COALESCE(intent,''),"
        "contracts,1 FROM coin_m_trade_fills WHERE position_id=? OR "
        "(position_id IS NULL AND symbol=(SELECT symbol FROM coin_m_managed_positions WHERE id=?))",
        (pid, pid)).fetchall()
    return [{"order_id": r[0], "trade_id": r[1], "position_id": r[2],
             "intent": r[3], "qty": float(r[4]), "rest_verified": r[5]} for r in rows]


def order_bound_elsewhere(db, kind, exchange_order_id, pid):
    table = "futures_managed_orders" if kind == "usdm" else "coin_m_managed_orders"
    row = db.execute("SELECT position_id FROM %s WHERE exchange_order_id=?" % table,
                     (str(exchange_order_id),)).fetchone()
    return bool(row) and row[0] not in (None, pid)


# ---------------------------------------------------------------- 交易所数据

def fetch_trades(client, kind, symbol, start_ms, end_ms):
    path = "/fapi/v1/userTrades" if kind == "usdm" else "/dapi/v1/userTrades"
    out, cursor = [], start_ms
    while True:
        batch = client.get(path, {"symbol": symbol, "startTime": cursor,
                                  "endTime": end_ms, "limit": 1000})
        if not batch:
            break
        out.extend(batch)
        if len(batch) < 1000:
            break
        cursor = batch[-1]["time"] + 1
        if cursor >= end_ms:
            break
    return out


def fetch_order(client, kind, symbol, order_id):
    path = "/fapi/v1/order" if kind == "usdm" else "/dapi/v1/order"
    try:
        return client.get(path, {"symbol": symbol, "orderId": order_id})
    except SystemExit:
        return None


def derive_intent(order_detail, trade, position_side):
    """close 优先看 reduceOnly/closePosition，其次看与持仓方向的反向。"""
    side = (trade.get("side") or "").upper()
    if order_detail:
        if order_detail.get("reduceOnly") or order_detail.get("closePosition"):
            return "close"
        side = (order_detail.get("side") or side).upper()
    if position_side == "LONG":
        return "open" if side == "BUY" else "close"
    return "open" if side == "SELL" else "close"


# ---------------------------------------------------------------- 主流程

def print_pending(db):
    rows = db.execute(
        "SELECT id,symbol,position_side,settlement_status,"
        "datetime(closed_at/1000,'unixepoch','+8 hours') FROM futures_managed_positions "
        "WHERE status='closed' AND settlement_status!='settled' ORDER BY id").fetchall()
    if not rows:
        print("没有未结算的 USD-M 周期。")
        return
    print("%-5s %-10s %-6s %-12s %s" % ("ID", "SYMBOL", "SIDE", "结算状态", "平仓时间"))
    for r in rows:
        print("%-5s %-10s %-6s %-12s %s" % r)


def build_plan(db, client, kind, pos, slack_ms):
    symbol = pos["symbol"]
    end_ms = (pos["closed_at"] or int(time.time() * 1000)) + slack_ms
    start_ms = pos["created_at"] - slack_ms
    trades = fetch_trades(client, kind, symbol, start_ms, end_ms)
    if not trades:
        return {"trades": [], "new_orders": [], "new_fills": [], "adopt": [], "skipped": []}

    local_orders = fetch_orders(db, kind, pos["id"])
    by_exchange = {o["exchange_order_id"]: o for o in local_orders if o["exchange_order_id"]}
    local_fills = fetch_fills(db, kind, pos["id"])
    known_trades = {(f["order_id"], f["trade_id"]) for f in local_fills}

    plan = {"trades": trades, "new_orders": [], "new_fills": [], "adopt": [], "skipped": []}
    detail_cache = {}
    grouped = {}
    for t in trades:
        grouped.setdefault(str(t["orderId"]), []).append(t)

    src_ref = next((o["source_ref"] for o in local_orders if o["intent"] == "open" and o["source_ref"]),
                   "%s:%s" % (pos["owner"] or "auto_strategy", symbol))

    for oid, group in sorted(grouped.items(), key=lambda kv: min(t["time"] for t in kv[1])):
        first = min(group, key=lambda t: t["time"])
        if oid not in detail_cache:
            detail_cache[oid] = fetch_order(client, kind, symbol, int(oid))
        detail = detail_cache[oid]
        intent = derive_intent(detail, first, pos["position_side"])
        local = by_exchange.get(oid)

        if local is None:
            if order_bound_elsewhere(db, kind, oid, pos["id"]):
                plan["skipped"].append((oid, "该交易所订单已绑定其它周期"))
                continue
            client_id = (detail or {}).get("clientOrderId") or first.get("clientOrderId") or ("ext_" + oid[-14:])
            exists = db.execute(
                "SELECT position_id FROM %s WHERE client_order_id=?" %
                ("futures_managed_orders" if kind == "usdm" else "coin_m_managed_orders"),
                (client_id,)).fetchone()
            if exists:
                client_id = "ext_%s_%s" % (oid[-10:], hashlib.sha256(client_id.encode()).hexdigest()[:8])
            order_type = ((detail or {}).get("type") or "MARKET").upper()
            plan["new_orders"].append({
                "exchange_order_id": oid,
                "client_order_id": client_id,
                "intent": intent,
                "order_type": order_type,
                "qty": sum(float(t["qty"]) for t in group),
                "created_at": min(t["time"] for t in group),
                "source_ref": src_ref,
                "detail": detail or {},
            })

        for t in group:
            if (oid, str(t["id"])) in known_trades:
                continue
            plan["new_fills"].append({
                "order_id": oid,
                "trade_id": str(t["id"]),
                "intent": intent,
                "qty": float(t["qty"]),
                "price": float(t["price"]),
                "commission": float(t["commission"]),
                "commission_asset": t["commissionAsset"],
                "realized_pnl": float(t["realizedPnl"]),
                "trade_time": t["time"],
            })
    return plan


def describe(pos, plan):
    print("周期 #%s  %s %s  状态=%s  结算=%s" % (
        pos["id"], pos["symbol"], pos["position_side"], pos["status"], pos["settlement_status"]))
    print("交易所成交 %d 笔，新增订单 %d 条，新增成交 %d 条" % (
        len(plan["trades"]), len(plan["new_orders"]), len(plan["new_fills"])))
    for o in plan["new_orders"]:
        print("  + 订单 %s  %s/%s  %s  %s  张=%s" % (
            o["exchange_order_id"], o["intent"], o["order_type"],
            o["created_at"], o["client_order_id"], o["qty"]))
    for f in plan["new_fills"]:
        print("  + 成交 %s trade=%s %s 张=%s @%s pnl=%s fee=%s %s" % (
            f["order_id"], f["trade_id"], f["intent"], f["qty"], f["price"],
            f["realized_pnl"], f["commission"], f["commission_asset"]))
    for oid, why in plan["skipped"]:
        print("  ! 跳过 %s：%s" % (oid, why))
    opened = sum(f["qty"] for f in plan["new_fills"] if f["intent"] == "open")
    closed = sum(f["qty"] for f in plan["new_fills"] if f["intent"] == "close")
    if opened or closed:
        print("  · 本批开仓 %s / 平仓 %s" % (opened, closed))


def apply_plan(db, kind, pos, plan, now_ms):
    cur = db.cursor()
    inserted_orders = 0
    for o in plan["new_orders"]:
        ref = o["source_ref"]
        if kind == "usdm":
            cur.execute(
                "INSERT INTO futures_managed_orders(account_id,owner,symbol,position_side,intent,"
                "client_order_id,exchange_order_id,requested_qty,filled_qty,order_type,status,"
                "source_ref,created_at,updated_at,last_reconciled_at,position_id,actual_order_id) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,'filled',?,?,?,?,?,?)",
                (pos["account_id"], pos["owner"], pos["symbol"], pos["position_side"], o["intent"],
                 o["client_order_id"], o["exchange_order_id"], o["qty"], o["qty"], o["order_type"],
                 ref, o["created_at"], now_ms, now_ms, pos["id"],
                 o["exchange_order_id"] if o["order_type"] in ALGO_TYPES else None))
        else:
            cur.execute(
                "INSERT INTO coin_m_managed_orders(position_id,symbol,position_side,intent,side,"
                "order_type,client_order_id,exchange_order_id,requested_contracts,filled_contracts,"
                "status,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,'FILLED',?,?)",
                (pos["id"], pos["symbol"], pos["position_side"], o["intent"].upper(),
                 "BUY" if o["intent"] == "open" else "SELL", o["order_type"],
                 o["client_order_id"], o["exchange_order_id"], o["qty"], o["qty"],
                 o["created_at"], now_ms))
        inserted_orders += 1

    inserted_fills, adopted = 0, 0
    for f in plan["new_fills"]:
        key = (f["order_id"], f["trade_id"])
        pid, intent = None, f["intent"]
        if kind == "usdm":
            row = cur.execute(
                "SELECT position_id FROM futures_trade_fills WHERE market='USDM' AND account_id=? "
                "AND symbol=? AND order_id=? AND trade_id=?",
                (pos["account_id"], pos["symbol"], key[0], key[1])).fetchone()
            if row and row[0] in (None, pos["id"]):
                cur.execute(
                    "UPDATE futures_trade_fills SET position_id=?,intent=?,client_order_id=?,"
                    "pnl_asset=?,rest_verified=1 WHERE market='USDM' AND account_id=? AND symbol=? "
                    "AND order_id=? AND trade_id=?",
                    (pos["id"], intent, next((o["client_order_id"] for o in plan["new_orders"]
                                              if o["exchange_order_id"] == f["order_id"]), None),
                     f["commission_asset"], pos["account_id"], pos["symbol"], key[0], key[1]))
                adopted += 1
                continue
            cur.execute(
                "INSERT INTO futures_trade_fills(market,account_id,symbol,order_id,trade_id,position_id,"
                "client_order_id,intent,position_side,qty,price,commission,commission_asset,realized_pnl,"
                "pnl_asset,trade_time,rest_verified) "
                "VALUES('USDM',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)",
                (pos["account_id"], pos["symbol"], key[0], key[1], pos["id"],
                 next((o["client_order_id"] for o in plan["new_orders"]
                       if o["exchange_order_id"] == f["order_id"]), None),
                 intent, pos["position_side"], f["qty"], f["price"], f["commission"],
                 f["commission_asset"], f["realized_pnl"], f["commission_asset"], f["trade_time"]))
        else:
            cur.execute(
                "INSERT INTO coin_m_trade_fills(position_id,order_id,symbol,position_side,side,"
                "exchange_order_id,trade_id,contracts,price,realized_pnl,pnl_asset,commission,"
                "commission_asset,trade_time) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (pos["id"], int(f["order_id"]), pos["symbol"], pos["position_side"],
                 "BUY" if f["intent"] == "open" else "SELL", f["order_id"], f["trade_id"],
                 f["qty"], f["price"], f["realized_pnl"], f["commission_asset"],
                 f["commission"], f["commission_asset"], f["trade_time"]))
        inserted_fills += 1
    return inserted_orders, inserted_fills, adopted


def main():
    ap = argparse.ArgumentParser(description="按周期 ID 从币安回填订单/成交数据")
    ap.add_argument("position_id", nargs="?", type=int, help="托管周期 ID")
    ap.add_argument("--kind", choices=["usdm", "coinm"], default="usdm", help="合约类型，默认 usdm")
    ap.add_argument("--apply", action="store_true", help="实际写库（默认只干跑）")
    ap.add_argument("--pending", action="store_true", help="列出未结算周期")
    ap.add_argument("--slack-min", type=int, default=15, help="时间窗前后放宽分钟数，默认 15")
    ap.add_argument("--wait", type=int, default=120, help="写库后等待结算秒数，默认 120")
    args = ap.parse_args()

    key, secret, db_path = load_conf()
    if not key or not secret:
        raise SystemExit("conf/app.conf 缺少 api_key / api_secret")
    db = sqlite3.connect(db_path, timeout=15)
    db.row_factory = None

    if args.pending:
        print_pending(db)
        return
    if not args.position_id:
        ap.error("需要周期 ID，或用 --pending 查看未结算周期")

    pos = fetch_position(db, args.kind, args.position_id)
    if not pos:
        raise SystemExit("找不到 %s 周期 #%s" % (args.kind.upper(), args.position_id))

    base = USDM_BASE if args.kind == "usdm" else COINM_BASE
    client = SignedClient(key, secret, base)
    plan = build_plan(db, client, args.kind, pos, args.slack_min * 60 * 1000)
    describe(pos, plan)

    if not plan["new_orders"] and not plan["new_fills"]:
        print("本地账本已与交易所一致，无需补录。")
        return
    if not args.apply:
        print("\n[干跑] 未写库。确认无误后加 --apply 执行。")
        return

    now_ms = int(time.time() * 1000)
    orders, fills, adopted = apply_plan(db, args.kind, pos, plan, now_ms)
    db.commit()
    print("\n已写库：新增订单 %d 条，成交 %d 条，归属孤儿成交 %d 条" % (orders, fills, adopted))

    if args.kind != "usdm":
        print("COIN-M 由调度器下一轮 refreshManagedCycle 接管，无需等待结算。")
        return

    print("等待 ownership 对账结算（最多 %d 秒）…" % args.wait)
    deadline = time.time() + args.wait
    while time.time() < deadline:
        row = db.execute("SELECT settlement_status FROM futures_managed_positions WHERE id=?",
                         (pos["id"],)).fetchone()
        if row and row[0] == "settled":
            pnl = db.execute(
                "SELECT settlement_pnl_sign FROM futures_managed_positions WHERE id=?", (pos["id"],)).fetchone()
            print("结算完成：settlement_status=settled，盈亏方向=%s" % (
                "盈利" if pnl and pnl[0] > 0 else "亏损" if pnl and pnl[0] < 0 else "持平"))
            return
        time.sleep(5)
    print("尚未结算（status=%s）。可查看日志确认原因，或稍后重跑。" % (row[0] if row else "?"))


if __name__ == "__main__":
    main()
