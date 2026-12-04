package coinmledger

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/beego/beego/v2/client/orm"
	_ "github.com/mattn/go-sqlite3"

	"go_binance_futures/feature/api/binance"
)

var cmTestOnce sync.Once

func testDB(t *testing.T) orm.Ormer {
	t.Helper()
	_ = orm.RegisterDriver("sqlite3", orm.DRSqlite)
	_ = orm.RegisterDataBase("default", "sqlite3", "file:coinmledger_default?mode=memory&cache=shared")
	alias := fmt.Sprintf("coinmledger_%d", testDBSeq.Add(1))
	if err := orm.RegisterDataBase(alias, "sqlite3", filepath.Join(t.TempDir(), "ledger.db")); err != nil {
		t.Fatal(err)
	}
	db := orm.NewOrmUsingDB(alias)
	for _, sql := range []string{
		`CREATE TABLE coin_m_managed_positions (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol VARCHAR(32) NOT NULL,
		 position_side VARCHAR(8) NOT NULL, margin_asset VARCHAR(32) NOT NULL, contract_size DECIMAL(36,18) NOT NULL DEFAULT 0,
		 entry_price DECIMAL(36,18) NOT NULL DEFAULT 0, opened_contracts DECIMAL(36,18) NOT NULL DEFAULT 0,
		 remaining_contracts DECIMAL(36,18) NOT NULL DEFAULT 0, realized_pnl DECIMAL(36,18) NOT NULL DEFAULT 0,
		 status VARCHAR(32) NOT NULL, created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, closed_at BIGINT NOT NULL DEFAULT 0)`,
		`CREATE TABLE coin_m_managed_orders (id INTEGER PRIMARY KEY AUTOINCREMENT, position_id BIGINT NOT NULL,
		 symbol VARCHAR(32) NOT NULL, position_side VARCHAR(8) NOT NULL, intent VARCHAR(16) NOT NULL,
		 side VARCHAR(4) NOT NULL, order_type VARCHAR(32) NOT NULL, client_order_id VARCHAR(64) NOT NULL UNIQUE,
		 exchange_order_id VARCHAR(64) NULL, requested_contracts DECIMAL(36,18) NOT NULL DEFAULT 0,
		 filled_contracts DECIMAL(36,18) NOT NULL DEFAULT 0, status VARCHAR(32) NOT NULL,
		 created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL)`,
		`CREATE TABLE coin_m_trade_fills (id INTEGER PRIMARY KEY AUTOINCREMENT, position_id BIGINT NOT NULL,
		 order_id BIGINT NOT NULL, symbol VARCHAR(32) NOT NULL, position_side VARCHAR(8) NOT NULL,
		 side VARCHAR(4) NOT NULL, exchange_order_id VARCHAR(64) NOT NULL, trade_id VARCHAR(64) NOT NULL,
		 contracts DECIMAL(36,18) NOT NULL, price DECIMAL(36,18) NOT NULL,
		 realized_pnl DECIMAL(36,18) NOT NULL DEFAULT 0, pnl_asset VARCHAR(32) NOT NULL,
		 commission DECIMAL(36,18) NOT NULL DEFAULT 0, commission_asset VARCHAR(32) NOT NULL, trade_time BIGINT NOT NULL)`,
	} {
		if _, err := db.Raw(sql).Exec(); err != nil {
			t.Fatal(sql, err)
		}
	}
	return db
}

var testDBSeq = newSeq()

func newSeq() *seq { return &seq{} }

type seq struct {
	mu sync.Mutex
	n  int
}

func (s *seq) Add(i int) int { s.mu.Lock(); defer s.mu.Unlock(); s.n += i; return s.n }

type fakeSource struct {
	positions []binance.CoinMPosition
	trades    []binance.CoinMTrade
	size      float64
}

func (f fakeSource) Positions(context.Context, string) ([]binance.CoinMPosition, error) {
	return f.positions, nil
}

func (f fakeSource) Trades(context.Context, string, int64, int64) ([]binance.CoinMTrade, error) {
	return f.trades, nil
}

func (f fakeSource) ContractSize(context.Context, string) (float64, error) { return f.size, nil }

func trade(id, orderID int64, side, qty, price string) binance.CoinMTrade {
	return binance.CoinMTrade{Symbol: "BTCUSD_PERP", TradeID: id, OrderID: orderID, Side: side,
		PositionSide: "LONG", Price: price, Quantity: qty, MarginAsset: "BTC",
		Commission: "0.00001", CommissionAsset: "BTC", Time: baseMs + id*1000}
}

const baseMs = int64(1_800_000_000_000)

func serviceUnderTest(t *testing.T, src fakeSource) (Service, orm.Ormer) {
	t.Helper()
	db := testDB(t)
	cmTestOnce.Do(func() {})
	return Service{DB: db, Src: src, Now: func() int64 { return baseMs }}, db
}

func TestImportDryRunReconstructsContracts(t *testing.T) {
	src := fakeSource{size: 100, positions: []binance.CoinMPosition{
		{Symbol: "BTCUSD_PERP", PositionSide: "LONG", PositionAmt: "3", EntryPrice: "100", MarginAsset: "BTC"},
	}, trades: []binance.CoinMTrade{
		trade(1, 9001, "BUY", "1", "99"),
		trade(2, 9002, "BUY", "2", "101"),
	}}
	s, db := serviceUnderTest(t, src)
	plan, err := s.Import(context.Background(), Request{Symbol: "BTCUSD_PERP", PositionSide: "LONG", Days: 14})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Applied || plan.Contracts != 3 || plan.Fills != 2 || len(plan.Orders) != 2 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if plan.NotionalUSD != 300 || plan.MarginAsset != "BTC" {
		t.Fatalf("notional/asset wrong: %+v", plan)
	}
	var count int
	if err := db.Raw("SELECT COUNT(*) FROM coin_m_managed_positions").QueryRow(&count); err != nil || count != 0 {
		t.Fatalf("dry run wrote rows: %d err=%v", count, err)
	}
}

func TestImportApplyBooksManualCoinMCycle(t *testing.T) {
	src := fakeSource{size: 100, positions: []binance.CoinMPosition{
		{Symbol: "BTCUSD_PERP", PositionSide: "SHORT", PositionAmt: "-3", EntryPrice: "60000", MarginAsset: "BTC"},
	}, trades: []binance.CoinMTrade{
		{Symbol: "BTCUSD_PERP", TradeID: 11, OrderID: 9101, Side: "SELL", PositionSide: "SHORT",
			Quantity: "3", Price: "60000", MarginAsset: "BTC", Commission: "0.00002", CommissionAsset: "BTC", Time: baseMs - 5000},
	}}
	s, db := serviceUnderTest(t, src)
	plan, err := s.Import(context.Background(), Request{Symbol: "BTCUSD_PERP", PositionSide: "SHORT",
		Days: 14, Apply: true, ExpectedQty: 3})
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Applied || plan.PositionID == 0 {
		t.Fatalf("not booked: %+v", plan)
	}
	var status, side string
	var opened, remaining float64
	if err := db.Raw(`SELECT status, position_side, opened_contracts, remaining_contracts
		FROM coin_m_managed_positions WHERE id=?`, plan.PositionID).
		QueryRow(&status, &side, &opened, &remaining); err != nil {
		t.Fatal(err)
	}
	if status != statusManual || side != "SHORT" || opened != 3 || remaining != 3 {
		t.Fatalf("cycle state wrong: %s %s %v %v", status, side, opened, remaining)
	}
	var fills, orders int
	if err := db.Raw("SELECT COUNT(*) FROM coin_m_trade_fills WHERE position_id=?", plan.PositionID).QueryRow(&fills); err != nil || fills != 1 {
		t.Fatalf("fills=%d err=%v", fills, err)
	}
	if err := db.Raw("SELECT COUNT(*) FROM coin_m_managed_orders WHERE position_id=?", plan.PositionID).QueryRow(&orders); err != nil || orders != 1 {
		t.Fatalf("orders=%d err=%v", orders, err)
	}
	// A second import must refuse instead of double booking.
	if _, err := s.Import(context.Background(), Request{Symbol: "BTCUSD_PERP", PositionSide: "SHORT", Days: 14}); !errors.Is(err, ErrAlreadyManaged) {
		t.Fatalf("duplicate import not blocked: %v", err)
	}
}

func TestImportRejectsQuantityMismatch(t *testing.T) {
	src := fakeSource{size: 100, positions: []binance.CoinMPosition{
		{Symbol: "BTCUSD_PERP", PositionSide: "LONG", PositionAmt: "3", EntryPrice: "100", MarginAsset: "BTC"},
	}, trades: []binance.CoinMTrade{trade(1, 9001, "BUY", "1", "100")}}
	s, _ := serviceUnderTest(t, src)
	if _, err := s.Import(context.Background(), Request{Symbol: "BTCUSD_PERP", PositionSide: "LONG", Days: 14}); !errors.Is(err, ErrQuantityMismatch) {
		t.Fatalf("partial reconstruction must be rejected: %v", err)
	}
}

func TestCandidatesListsUnmanagedCoinMPositions(t *testing.T) {
	src := fakeSource{size: 100, positions: []binance.CoinMPosition{
		{Symbol: "BTCUSD_PERP", PositionSide: "BOTH", PositionAmt: "3", EntryPrice: "50000", MarginAsset: "BTC"},
		{Symbol: "ETHUSD_PERP", PositionSide: "BOTH", PositionAmt: "0", EntryPrice: "3000", MarginAsset: "ETH"},
	}}
	s, _ := serviceUnderTest(t, src)
	list, err := s.Candidates(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Symbol != "BTCUSD_PERP" || list[0].Owner != "unmanaged" {
		t.Fatalf("candidate list wrong: %+v", list)
	}
	if list[0].PositionSide != "LONG" || list[0].NotionalUSD != 300 {
		t.Fatalf("candidate fields wrong: %+v", list[0])
	}
}
