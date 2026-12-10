package futuresownership

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/adshao/go-binance/v2/futures"
	"github.com/beego/beego/v2/client/orm"

	"go_binance_futures/models"
)

// windowBroker serves official userTrades by symbol+time window and fails on
// anything the adoption path must never do (submit/cancel).
type windowBroker struct {
	trades []*futures.AccountTrade
	err    error
}

func (b *windowBroker) Submit(context.Context, OrderRequest, string) (ExchangeOrder, error) {
	return ExchangeOrder{}, errors.New("adoption must never submit")
}
func (b *windowBroker) Lookup(context.Context, string, string, string) (ExchangeOrder, error) {
	return ExchangeOrder{}, errors.New("adoption must not look up by client id")
}
func (b *windowBroker) Cancel(context.Context, string, int64, string) error {
	return errors.New("adoption must never cancel")
}
func (b *windowBroker) ListAccountTradesByWindow(_ context.Context, symbol string, startTime, endTime, fromID int64, limit int) ([]*futures.AccountTrade, error) {
	if b.err != nil {
		return nil, b.err
	}
	out := make([]*futures.AccountTrade, 0, len(b.trades))
	for _, t := range b.trades {
		if t.Symbol == symbol && t.Time >= startTime && t.Time <= endTime {
			out = append(out, t)
		}
	}
	return out, nil
}

const adoptBaseMs = int64(1_800_000_000_000)

func seedClosedCycle(t *testing.T, side string, openedQty float64) models.FuturesManagedPosition {
	t.Helper()
	o := orm.NewOrm()
	pos := models.FuturesManagedPosition{
		AccountID: "main", Owner: OwnerAutoStrategy, Symbol: "BTCUSDT", PositionSide: side,
		ManagedQty: 0, EntryPrice: 100, Status: PositionClosed,
		CreatedAt: adoptBaseMs, UpdatedAt: adoptBaseMs + 3_600_000, ClosedAt: adoptBaseMs + 3_600_000,
		SettlementStatus: "pending",
	}
	posID, err := o.Insert(&pos)
	if err != nil {
		t.Fatal(err)
	}
	pos.ID = posID
	openOrder := models.FuturesManagedOrder{
		AccountID: "main", Owner: OwnerAutoStrategy, Symbol: "BTCUSDT", PositionSide: side,
		Intent: IntentOpen, ClientOrderID: "adopt_seed_open", ExchangeOrderID: "900001",
		PositionID: &pos.ID, RequestedQty: openedQty, FilledQty: openedQty,
		OrderType: "MARKET", Status: OrderFilled, SourceRef: "test:adopt",
		CreatedAt: adoptBaseMs, UpdatedAt: adoptBaseMs,
	}
	if _, err := o.Insert(&openOrder); err != nil {
		t.Fatal(err)
	}
	if _, err := o.Raw(`INSERT INTO futures_trade_fills
        (market,account_id,symbol,order_id,trade_id,position_id,client_order_id,intent,position_side,
         qty,price,commission,commission_asset,realized_pnl,pnl_asset,trade_time,rest_verified)
        VALUES('USDM','main','BTCUSDT','900001','1',?,'adopt_seed_open','open',?,
         ?,100,0.01,'USDT',0,'USDT',?,1)`,
		pos.ID, side, openedQty, adoptBaseMs).Exec(); err != nil {
		t.Fatal(err)
	}
	return pos
}

func closeTrades(orderID int64, side futures.SideType, positionSide string, qtyPerTrade float64, count int, at int64) []*futures.AccountTrade {
	out := make([]*futures.AccountTrade, 0, count)
	for i := 0; i < count; i++ {
		out = append(out, &futures.AccountTrade{
			ID: int64(5000 + i), OrderID: orderID, Symbol: "BTCUSDT", Side: side,
			PositionSide: futures.PositionSideType(positionSide),
			Quantity:     formatQty(qtyPerTrade), Price: "110", Commission: "0.01",
			CommissionAsset: "USDT", RealizedPnl: "20", Time: at + int64(i),
		})
	}
	return out
}

func formatQty(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func adoptReconciler(s Service, b *windowBroker) Reconciler {
	return Reconciler{Ownership: s, Executor: Executor{Ownership: s, Broker: b}, Account: fakeAccountPositionSource{}}
}

func TestAdoptExternalCloseExecutionAdoptsManualClose(t *testing.T) {
	prepareOwnershipDB(t)
	pos := seedClosedCycle(t, "LONG", 2)
	broker := &windowBroker{trades: closeTrades(900222, futures.SideTypeSell, "LONG", 1, 2, adoptBaseMs+3_500_000)}
	r := adoptReconciler(testService(), broker)

	adopted, err := r.adoptExternalCloseExecution(context.Background(), pos)
	if err != nil || !adopted {
		t.Fatalf("expected adoption, adopted=%v err=%v", adopted, err)
	}
	var closeOrder models.FuturesManagedOrder
	if err := orm.NewOrm().QueryTable(new(models.FuturesManagedOrder)).
		Filter("position_id", pos.ID).Filter("intent", IntentClose).One(&closeOrder); err != nil {
		t.Fatalf("adopted close order missing: %v", err)
	}
	if closeOrder.ExchangeOrderID != "900222" || closeOrder.Status != OrderFilled || closeOrder.FilledQty != 2 {
		t.Fatalf("adopted order shape: %+v", closeOrder)
	}
	var fills int64
	if err := orm.NewOrm().Raw(`SELECT COUNT(*) FROM futures_trade_fills WHERE position_id=? AND intent='close' AND rest_verified=1`,
		pos.ID).QueryRow(&fills); err != nil || fills != 2 {
		t.Fatalf("adopted fills=%d err=%v", fills, err)
	}

	// Idempotent: a second pass must not duplicate anything.
	again, err := r.adoptExternalCloseExecution(context.Background(), pos)
	if err != nil || again {
		t.Fatalf("second adoption must be a no-op, adopted=%v err=%v", again, err)
	}
	var orders int64
	if err := orm.NewOrm().Raw(`SELECT COUNT(*) FROM futures_managed_orders WHERE position_id=?`, pos.ID).QueryRow(&orders); err != nil || orders != 2 {
		t.Fatalf("order count after re-run=%d err=%v", orders, err)
	}
}

func TestAdoptExternalCloseExecutionRejectsPartialClose(t *testing.T) {
	prepareOwnershipDB(t)
	pos := seedClosedCycle(t, "LONG", 2)
	// Only half the opening volume was closed externally; settlement must not
	// be faked with a partial execution.
	broker := &windowBroker{trades: closeTrades(900333, futures.SideTypeSell, "LONG", 1, 1, adoptBaseMs+3_500_000)}
	r := adoptReconciler(testService(), broker)

	adopted, err := r.adoptExternalCloseExecution(context.Background(), pos)
	if err != nil || adopted {
		t.Fatalf("partial close must not be adopted, adopted=%v err=%v", adopted, err)
	}
	var orders int64
	if err := orm.NewOrm().Raw(`SELECT COUNT(*) FROM futures_managed_orders WHERE position_id=?`, pos.ID).QueryRow(&orders); err != nil || orders != 1 {
		t.Fatalf("no order may be created, count=%d err=%v", orders, err)
	}
}

func TestAdoptExternalCloseExecutionIgnoresSameSideTrades(t *testing.T) {
	prepareOwnershipDB(t)
	pos := seedClosedCycle(t, "SHORT", 2)
	// SHORT is reduced by BUY only; a SELL in the window is an opening trade
	// of another cycle and must never be adopted as this close.
	broker := &windowBroker{trades: closeTrades(900444, futures.SideTypeSell, "SHORT", 2, 1, adoptBaseMs+3_500_000)}
	adopted, err := adoptReconciler(testService(), broker).adoptExternalCloseExecution(context.Background(), pos)
	if err != nil || adopted {
		t.Fatalf("same-side trades must not be adopted, adopted=%v err=%v", adopted, err)
	}
}

func TestAdoptExternalCloseExecutionSkipsWhenCloseAlreadyRecorded(t *testing.T) {
	prepareOwnershipDB(t)
	pos := seedClosedCycle(t, "LONG", 2)
	o := orm.NewOrm()
	recorded := models.FuturesManagedOrder{
		AccountID: "main", Owner: OwnerAutoStrategy, Symbol: "BTCUSDT", PositionSide: "LONG",
		Intent: IntentClose, ClientOrderID: "auto_recorded_close", ExchangeOrderID: "900555",
		PositionID: &pos.ID, RequestedQty: 2, FilledQty: 2, OrderType: "MARKET",
		Status: OrderFilled, CreatedAt: adoptBaseMs + 3_500_000, UpdatedAt: adoptBaseMs + 3_500_000,
	}
	if _, err := o.Insert(&recorded); err != nil {
		t.Fatal(err)
	}
	broker := &windowBroker{trades: closeTrades(900666, futures.SideTypeSell, "LONG", 1, 2, adoptBaseMs+3_500_000)}
	adopted, err := adoptReconciler(testService(), broker).adoptExternalCloseExecution(context.Background(), pos)
	if err != nil || adopted {
		t.Fatalf("existing close must disable adoption, adopted=%v err=%v", adopted, err)
	}
}

func TestAdoptExternalCloseExecutionSkipsAgentTradeOwner(t *testing.T) {
	prepareOwnershipDB(t)
	pos := seedClosedCycle(t, "LONG", 2)
	pos.Owner = OwnerAgentTrade
	broker := &windowBroker{trades: closeTrades(900777, futures.SideTypeSell, "LONG", 1, 2, adoptBaseMs+3_500_000)}
	adopted, err := adoptReconciler(testService(), broker).adoptExternalCloseExecution(context.Background(), pos)
	if err != nil || adopted {
		t.Fatalf("agent_trade cycles keep their own lifecycle, adopted=%v err=%v", adopted, err)
	}
}

// A close that belongs to the neighbouring cycle falls inside the widened
// window. It must be dropped from the candidate set instead of inflating the
// volume, otherwise adoption is blocked forever with candidate > opening.
func TestAdoptExternalCloseExecutionIgnoresNeighbourCycleClose(t *testing.T) {
	prepareOwnershipDB(t)
	pos := seedClosedCycle(t, "LONG", 2)

	neighbour := models.FuturesManagedPosition{
		AccountID: "main", Owner: OwnerAutoStrategy, Symbol: "BTCUSDT", PositionSide: "LONG",
		Status: PositionClosed, CreatedAt: adoptBaseMs - 10_000, UpdatedAt: adoptBaseMs,
		ClosedAt: adoptBaseMs, SettlementStatus: "settled",
	}
	neighbourID, err := orm.NewOrm().Insert(&neighbour)
	if err != nil {
		t.Fatal(err)
	}
	neighbourClose := models.FuturesManagedOrder{
		AccountID: "main", Owner: OwnerAutoStrategy, Symbol: "BTCUSDT", PositionSide: "LONG",
		Intent: IntentClose, ClientOrderID: "adopt_900111", ExchangeOrderID: "900111",
		PositionID: &neighbourID, RequestedQty: 1, FilledQty: 1,
		OrderType: "MARKET", Status: OrderFilled, CreatedAt: adoptBaseMs - 8_000, UpdatedAt: adoptBaseMs,
	}
	if _, err := orm.NewOrm().Insert(&neighbourClose); err != nil {
		t.Fatal(err)
	}

	trades := closeTrades(900111, futures.SideTypeSell, "LONG", 1, 1, adoptBaseMs-8_000)
	trades = append(trades, closeTrades(900222, futures.SideTypeSell, "LONG", 1, 2, adoptBaseMs+3_500_000)...)
	r := adoptReconciler(testService(), &windowBroker{trades: trades})

	adopted, err := r.adoptExternalCloseExecution(context.Background(), pos)
	if err != nil || !adopted {
		t.Fatalf("neighbour close must not block adoption, adopted=%v err=%v", adopted, err)
	}
	var closeOrder models.FuturesManagedOrder
	if err := orm.NewOrm().QueryTable(new(models.FuturesManagedOrder)).
		Filter("position_id", pos.ID).Filter("intent", IntentClose).One(&closeOrder); err != nil {
		t.Fatalf("adopted close order missing: %v", err)
	}
	if closeOrder.ExchangeOrderID != "900222" || closeOrder.FilledQty != 2 {
		t.Fatalf("adopted the wrong order: %+v", closeOrder)
	}
}
