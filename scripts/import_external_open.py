#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把一个手动/外部开出来的真实仓位，补录成本地的托管周期账本。

================================ 它做什么 ================================
策略只认自己记过账的周期。你在 App/网页/别的工具手动开的仓，本地是“未托管持仓”：
策略不会替你平，也不进成交与绩效数据。这个脚本只做**记账**：
    1. 读 GET /fapi/v2/positionRisk?symbol= 确认真实持仓（数量、开仓均价、杠杆）
    2. 读 GET /fapi/v1/userTrades 的成交，从最新往前累计有符号数量，
       停在“累计量 == 当前持仓量”的那一刻，得到这一段开仓成交
    3. 写一行 futures_managed_positions + 每个交易所订单一行 futures_managed_orders
       + 每笔成交一行 futures_trade_fills（rest_verified=1）
它**不下单、不平仓、不挂止盈止损、不改交易所任何状态**。删掉本地这几行就等于撤回。

================================ 必填参数 ================================
  symbol                 交易对，不带下划线，例如 BTCUSDT / ETHUSDT（脚本自动转大写）

  --side LONG|SHORT      **必填**。这是持仓方向，不是下单方向。
                         SHORT 的反推逻辑是：SELL 计正（开仓）、BUY 计负（平仓）；
                         LONG 相反。填错会直接报“累计量对不上”而中止。

================================ 可选参数 ================================
  --owner NAME           这笔仓在账本里归谁，默认 manual。可选：
                         manual            只记账：不被任何策略扫描、不自动开平、
                                           不占连亏熔断名额；但你平仓后会自动结算入账
                         auto_strategy     交给主策略托管：会自动补止盈止损、按策略止损平掉，
                                           结算会影响连亏/缩放计数
                         new_coin_rush     新币策略托管（同 auto_strategy 的托管语义）
                         funding_rate      资金费策略托管
                         notice_auto_order 通知自动下单托管
                         （agent_trade 故意不开放：那是 agent 提案专用通道）

  --days N               往前回溯多少天找开仓成交，默认 14。
                         开仓超过 N 天会因“累计量对不上”中止，此时加大 N 重试。
                         userTrades 单窗口上限 7 天，脚本内部按 6 天切片 + fromId 翻页。

  --apply                真正写库。**不加就是干跑**：只打印将写入的持仓与开仓订单，
                         一行都不落库。建议永远先干跑看一眼。

================================ 退出与拒绝条件 ================================
以下情况脚本主动中止、绝不写库（都是为了防止账本被污染）：
  - 本地已有同 symbol + 同方向的活动周期（active/suspended/reconcile_required）
    → 拒绝重复记账，提示已有周期 ID
  - 交易所当前没有该方向持仓（数量为 0）
  - 回溯窗口内的成交累计量 ≠ 交易所持仓量（开仓太早 / 有转账 / 有 ADL）
  - 反推均价与交易所 entryPrice 偏差 > 0.5%（只告警，不中止）

================================ 写库细节（幂等） ================================
  - 新周期：status=active、settlement_status=open（这样以后平仓才会被判 closed 并结算）、
    source_ref=external_open:<SYMBOL>:<开仓毫秒>
  - 订单：若账本里已有同一 exchange_order_id（例如提交成功但建仓失败的孤儿单），
    复用它并把 position_id 指过来，不造重复行；否则新建 client_order_id=extm_<orderId后8位>_<hash6>
  - 成交：按主键 (market,account_id,symbol,order_id,trade_id) ON CONFLICT 回填归属，
    已存在的孤儿成交不会被插成两条

================================ 已知限制 ================================
  - 只支持 **U 本位合约**（fapi.binance.com，market='USDM'）。币本位还没做：
    要用得先加 --kind coinm（换 dapi.binance.com、写 coin_m_* 表、张数/手续费口径不同）
  - 只做“整段开仓”：不处理部分平仓后剩余仓位的归属，也认不出同一方向多次建仓的批次
  - /orders/performance 页硬编码 owner='auto_strategy'，所以 manual 周期不会出现在绩效页

================================ 用法 ================================
  cd /Users/wangyipeng/Work/go_binance_futures        # 必须在项目根，脚本靠它找 conf/app.conf

  # 1) 干跑：只看会写入什么
  python3 scripts/import_external_open.py BTCUSDT --side SHORT

  # 2) 确认无误后写库（记账，不归策略）
  python3 scripts/import_external_open.py BTCUSDT --side SHORT --apply

  # 3) 回溯 21 天 + 交给主策略托管
  python3 scripts/import_external_open.py ETHUSDT --side LONG --days 21 --owner auto_strategy --apply

  # 4) 写库后核对
  sqlite3 db/coin.db "select id,owner,symbol,position_side,managed_qty,entry_price,status,
                      settlement_status from futures_managed_positions order by id desc limit 3;"

  # 5) 撤回（只删本地记账，交易所仓位不受影响）
  sqlite3 db/coin.db "delete from futures_trade_fills where position_id=<ID>;
                      delete from futures_managed_orders where position_id=<ID>;
                      delete from futures_managed_positions where id=<ID>;"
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
    ap = argparse.ArgumentParser(
        description="把外部/手动开出的真实仓位，补录成本地托管周期账本（只记账，不下单不平仓）。"
                    "完整参数说明见本文件顶部注释。",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="示例:\n"
               "  干跑    python3 scripts/import_external_open.py BTCUSDT --side SHORT\n"
               "  写库    python3 scripts/import_external_open.py BTCUSDT --side SHORT --apply\n"
               "  托管    python3 scripts/import_external_open.py ETHUSDT --side LONG --owner auto_strategy --apply\n"
               "\n只在 U 本位生效；币本位（COIN-M）暂不支持。")
    ap.add_argument("symbol", help="交易对，例如 BTCUSDT")
    ap.add_argument("--side", required=True, choices=["LONG", "SHORT"],
                    help="持仓方向（不是下单方向）：LONG 多 / SHORT 空")
    ap.add_argument("--owner", default="manual", choices=ALLOWED_OWNERS,
                    help="账本归属，默认 manual（只记账、不会被策略开平）；"
                         "auto_strategy/new_coin_rush/funding_rate/notice_auto_order 会交给对应策略托管")
    ap.add_argument("--days", type=int, default=14,
                    help="往前回溯多少天找开仓成交，默认 14；开仓更早时报“累计量对不上”就加大它")
    ap.add_argument("--apply", action="store_true",
                    help="真正写库；不加则只干跑打印，不落任何数据")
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
