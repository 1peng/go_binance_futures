package coinmexecution

import (
	"testing"
)

// Acknowledged-FILLED order whose fill rows never landed (SQLite write
// conflict at reconciliation time) must stay recoverable: comparing
// filled_contracts against the fills sum left it at 0 > 0 and the cycle
// froze in PENDING_OPEN without any stop protection.
func TestUnsettledRetriesFilledOrderWithoutFills(t *testing.T) {
	db := cm5Fixture(t)
	if _, err := db.Raw("INSERT INTO coin_m_managed_positions(id,symbol,position_side,margin_asset,contract_size,entry_price,opened_contracts,remaining_contracts,realized_pnl,status,created_at,updated_at) VALUES(1,'BTCUSD_PERP','LONG','BTC',100,0,0,0,0,'PENDING_OPEN',0,0)").Exec(); err != nil {
		t.Fatalf("seed position: %v", err)
	}
	if _, err := db.Raw("INSERT INTO coin_m_managed_orders(id,position_id,symbol,position_side,intent,side,order_type,client_order_id,exchange_order_id,requested_contracts,filled_contracts,status,created_at,updated_at) VALUES(1,1,'BTCUSD_PERP','LONG','OPEN','BUY','MARKET','cm-open-1','241752226997',3,0,'FILLED',0,0)").Exec(); err != nil {
		t.Fatalf("seed order: %v", err)
	}
	r := &CoinMRunner{db: db}
	orders, err := r.unsettled()
	if err != nil {
		t.Fatalf("unsettled: %v", err)
	}
	if len(orders) != 1 || orders[0].ID != 1 {
		t.Fatalf("expected the fill-less FILLED order to be retried, got %+v", orders)
	}

	// Once the fills are recorded the order stops being unsettled.
	if _, err := db.Raw("INSERT INTO coin_m_trade_fills(position_id,order_id,symbol,position_side,side,exchange_order_id,trade_id,contracts,price,realized_pnl,pnl_asset,commission,commission_asset,trade_time) VALUES(1,1,'BTCUSD_PERP','LONG','BUY','241752226997','t1',3,60108.2,0,'BTC',0,'BTC',0)").Exec(); err != nil {
		t.Fatalf("seed fill: %v", err)
	}
	orders, err = r.unsettled()
	if err != nil {
		t.Fatalf("unsettled after fill: %v", err)
	}
	if len(orders) != 0 {
		t.Fatalf("settled order must leave the recovery queue, got %+v", orders)
	}
}

// A cycle an operator took over manually must never be auto-reconciled or
// auto-closed behind their back.
func TestUnsettledSkipsManualPosition(t *testing.T) {
	db := cm5Fixture(t)
	if _, err := db.Raw("INSERT INTO coin_m_managed_positions(id,symbol,position_side,margin_asset,contract_size,entry_price,opened_contracts,remaining_contracts,realized_pnl,status,created_at,updated_at) VALUES(1,'BTCUSD_PERP','LONG','BTC',100,0,0,0,0,'MANUAL',0,0)").Exec(); err != nil {
		t.Fatalf("seed position: %v", err)
	}
	if _, err := db.Raw("INSERT INTO coin_m_managed_orders(id,position_id,symbol,position_side,intent,side,order_type,client_order_id,exchange_order_id,requested_contracts,filled_contracts,status,created_at,updated_at) VALUES(1,1,'BTCUSD_PERP','LONG','OPEN','BUY','MARKET','cm-open-1','241752226997',3,0,'FILLED',0,0)").Exec(); err != nil {
		t.Fatalf("seed order: %v", err)
	}
	r := &CoinMRunner{db: db}
	orders, err := r.unsettled()
	if err != nil {
		t.Fatalf("unsettled: %v", err)
	}
	if len(orders) != 0 {
		t.Fatalf("manual cycle must be excluded from recovery, got %+v", orders)
	}
	var rows int64
	if err := db.Raw("SELECT COUNT(*) FROM coin_m_managed_orders WHERE (" + coinMUnsettledPredicate + ") AND position_id NOT IN (SELECT id FROM coin_m_managed_positions WHERE status='MANUAL')").QueryRow(&rows); err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != 0 {
		t.Fatalf("runtime gate must also ignore manual cycles, counted %d", rows)
	}
}
