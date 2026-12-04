package futuresownership

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/beego/beego/v2/client/orm"

	"go_binance_futures/models"
	"go_binance_futures/service/tradefills"
)

// manualFilled drives one ledger order for the given owner, mirroring
// settlementFilled but parameterised so ownership semantics can be checked.
func manualFilled(t *testing.T, s Service, owner, intent, clientID, exchangeOrderID string, qty, price float64, pnl, fee string) models.FuturesManagedPosition {
	t.Helper()
	ctx := context.Background()
	if intent == IntentOpen {
		if _, err := s.ClaimOrder(ctx, ClaimOrderInput{Owner: owner, Symbol: "BTCUSDT", PositionSide: "LONG",
			Intent: IntentOpen, ClientOrderID: clientID, RequestedQty: qty, OrderType: "MARKET"}); err != nil {
			t.Fatal(err)
		}
	} else if _, err := s.ClaimOrder(ctx, ClaimOrderInput{Owner: owner, Symbol: "BTCUSDT", PositionSide: "LONG",
		Intent: intent, ClientOrderID: clientID, RequestedQty: qty, OrderType: "MARKET"}); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkOrderSubmitted(ctx, clientID, exchangeOrderID); err != nil {
		t.Fatal(err)
	}
	pos, err := s.ApplyFill(ctx, clientID, qty, price)
	if err != nil {
		t.Fatal(err)
	}
	fill := models.FuturesTradeFill{
		Market: tradefills.MarketUSDM, AccountID: "main", Symbol: "BTCUSDT",
		OrderID: exchangeOrderID, TradeID: strings.TrimPrefix(exchangeOrderID, "4"),
		PositionSide: "LONG", Qty: fmt.Sprintf("%.8f", qty), Price: fmt.Sprintf("%.8f", price),
		Commission: fee, CommissionAsset: "USDT", RealizedPnL: pnl,
		TradeTime: 1800000000000, RESTVerified: true,
	}
	if err := tradefills.Insert(orm.NewOrm(), fill); err != nil {
		t.Fatal(err)
	}
	return pos
}

func TestManualOwnerIsAcceptedAndBooked(t *testing.T) {
	prepareOwnershipDB(t)
	s := testService()
	pos := manualFilled(t, s, OwnerManual, IntentOpen, "manual_open_1", "4401", 2, 100, "0", "0.02")
	if pos.Status != PositionActive || pos.ManagedQty != 2 {
		t.Fatalf("manual cycle not active: %+v", pos)
	}
	var order models.FuturesManagedOrder
	if err := orm.NewOrm().QueryTable(new(models.FuturesManagedOrder)).
		Filter("client_order_id", "manual_open_1").One(&order); err != nil || order.Owner != OwnerManual {
		t.Fatalf("manual order owner: %+v err=%v", order, err)
	}
}

// A manually booked cycle must settle its accounting but never touch the
// automatic loss-streak / scale counters that gate strategy entries.
func TestManualOwnerSettlementDoesNotMoveRiskCounters(t *testing.T) {
	prepareOwnershipDB(t)
	settlementConfig(t, 1, 2)
	s := testService()
	ctx := context.Background()
	pos := manualFilled(t, s, OwnerManual, IntentOpen, "manual_open_2", "4402", 2, 100, "0", "0.02")
	closed := manualFilled(t, s, OwnerManual, IntentClose, "manual_close_2", "4403", 2, 90, "-20", "0.02")
	if closed.Status != PositionClosed || closed.SettlementStatus != SettlementIncomplete {
		t.Fatalf("manual cycle did not close into incomplete: %+v", closed)
	}
	before := loadSettlementConfig(t)
	result, err := s.settleVerifiedFlat(ctx, pos.ID, "USDT")
	if err != nil || result.Status != SettlementSettled {
		t.Fatalf("manual settlement failed: %+v err=%v", result, err)
	}
	after := loadSettlementPosition(t, pos.ID)
	if after.SettlementStatus != SettlementSettled || after.SettlementPNLSign != -1 {
		t.Fatalf("manual settlement not persisted: %+v", after)
	}
	cfg := loadSettlementConfig(t)
	if cfg.SettlementScaleBalance != before.SettlementScaleBalance ||
		cfg.SettlementConsecutiveLosses != before.SettlementConsecutiveLosses ||
		cfg.FutureAllowLong != 1 || cfg.FutureAllowShort != 1 {
		t.Fatalf("manual settlement must not move strategy risk counters: before=%+v after=%+v", before, cfg)
	}
}

// The exchange going flat must close a manual cycle; nothing else may happen.
func TestManualOwnerIsReconciledClosedWhenExchangeFlat(t *testing.T) {
	prepareOwnershipDB(t)
	nowMs := int64(1_800_000_000_000)
	s := Service{Now: func() time.Time { return time.UnixMilli(nowMs).UTC() }}
	pos := manualFilled(t, s, OwnerManual, IntentOpen, "manual_open_3", "4404", 1, 100, "0", "0.01")
	flat := Reconciler{
		Ownership: s,
		Executor:  Executor{Ownership: s, Broker: &windowBroker{}},
		Account: fakeAccountPositionSource{positions: []AccountPosition{
			{Symbol: "BTCUSDT", PositionSide: "LONG", Quantity: 0},
		}},
	}
	// A single zero snapshot only reserves the cycle; it needs a second
	// verification at least 10s later before it may be closed.
	if _, err := flat.ReconcileOwner(context.Background(), OwnerManual); err != nil {
		t.Fatal(err)
	}
	var reserved models.FuturesManagedPosition
	if err := orm.NewOrm().QueryTable(new(models.FuturesManagedPosition)).Filter("id", pos.ID).One(&reserved); err != nil {
		t.Fatal(err)
	}
	if reserved.Status != PositionReconcileRequired || reserved.ManagedQty != 1 {
		t.Fatalf("first zero must only reserve the cycle: %+v", reserved)
	}
	nowMs += 11_000
	summary, err := flat.ReconcileOwner(context.Background(), OwnerManual)
	if err != nil {
		t.Fatal(err)
	}
	if summary.PositionsClosed != 1 {
		t.Fatalf("manual cycle should close on the second verified zero: %+v", summary)
	}
	var after models.FuturesManagedPosition
	if err := orm.NewOrm().QueryTable(new(models.FuturesManagedPosition)).Filter("id", pos.ID).One(&after); err != nil {
		t.Fatal(err)
	}
	if after.Status != PositionClosed || after.ManagedQty != 0 {
		t.Fatalf("manual cycle not closed: %+v", after)
	}
}
