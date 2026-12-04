package futuresownership

import (
	"context"
	"errors"
	"testing"

	"github.com/adshao/go-binance/v2/futures"
	"github.com/beego/beego/v2/client/orm"

	"go_binance_futures/models"
)

func externalTradeRow(id, orderID int64, side, qty, price string) *futures.AccountTrade {
	return &futures.AccountTrade{
		Symbol: "BTCUSDT", ID: id, OrderID: orderID, Side: futures.SideType(side),
		PositionSide: futures.PositionSideTypeLong, Quantity: qty, Price: price,
		Commission: "0.02", CommissionAsset: "USDT", RealizedPnl: "0", Time: adoptBaseMs - 60_000 + id*1000,
	}
}

func externalReconciler(s Service, qty, entry float64, trades ...*futures.AccountTrade) Reconciler {
	return Reconciler{
		Ownership: s,
		Executor:  Executor{Ownership: s, Broker: &windowBroker{trades: trades}},
		Account: fakeAccountPositionSource{positions: []AccountPosition{
			{Symbol: "BTCUSDT", PositionSide: "LONG", Quantity: qty, EntryPrice: entry},
		}},
	}
}

func TestExternalImportDryRunReconstructsWithoutWriting(t *testing.T) {
	prepareOwnershipDB(t)
	s := testService()
	r := externalReconciler(s, 2, 100,
		externalTradeRow(1, 5001, "BUY", "1", "99"),
		externalTradeRow(2, 5002, "BUY", "1", "101"))

	plan, err := r.ImportExternalOpen(context.Background(), ExternalImportRequest{
		Symbol: "BTCUSDT", PositionSide: "LONG", Days: 14,
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Applied || plan.RecoveredQty != 2 || plan.Fills != 2 || len(plan.Orders) != 2 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if plan.Owner != OwnerManual {
		t.Fatalf("default owner must be manual: %+v", plan)
	}
	if plan.RecoveredAvgPrice < 99.9 || plan.RecoveredAvgPrice > 100.1 {
		t.Fatalf("weighted entry not reconstructed: %v", plan.RecoveredAvgPrice)
	}
	var count int
	if err := orm.NewOrm().Raw("SELECT COUNT(*) FROM futures_managed_positions").QueryRow(&count); err != nil || count != 0 {
		t.Fatalf("dry run wrote rows: %d err=%v", count, err)
	}
}

func TestExternalImportApplyBooksManualCycle(t *testing.T) {
	prepareOwnershipDB(t)
	settlementConfig(t, 1, 2)
	s := testService()
	ctx := context.Background()
	r := externalReconciler(s, 2, 100,
		externalTradeRow(1, 5001, "BUY", "1", "99"),
		externalTradeRow(2, 5002, "BUY", "1", "101"))

	result, err := r.ImportExternalOpen(ctx, ExternalImportRequest{
		Symbol: "BTCUSDT", PositionSide: "LONG", Days: 14, Apply: true, ExpectedAccountQty: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Applied || result.PositionID == 0 {
		t.Fatalf("no cycle written: %+v", result)
	}
	var pos models.FuturesManagedPosition
	if err := orm.NewOrm().QueryTable(new(models.FuturesManagedPosition)).Filter("id", result.PositionID).One(&pos); err != nil {
		t.Fatal(err)
	}
	if pos.Owner != OwnerManual || pos.Status != PositionActive || pos.SettlementStatus != SettlementOpen {
		t.Fatalf("manual cycle state wrong: %+v", pos)
	}
	if pos.ManagedQty != 2 || pos.SourceRef != result.SourceRef {
		t.Fatalf("manual cycle quantity/source wrong: %+v", pos)
	}
	var fills int
	if err := orm.NewOrm().Raw("SELECT COUNT(*) FROM futures_trade_fills WHERE position_id=?", pos.ID).QueryRow(&fills); err != nil || fills != 2 {
		t.Fatalf("fills not bound to cycle: %d err=%v", fills, err)
	}
	var orders int
	if err := orm.NewOrm().Raw("SELECT COUNT(*) FROM futures_managed_orders WHERE position_id=? AND intent='open'", pos.ID).QueryRow(&orders); err != nil || orders != 1 {
		t.Fatalf("orders not bound to cycle: %d err=%v", orders, err)
	}
	// A second import must refuse instead of double booking.
	if _, err = r.ImportExternalOpen(ctx, ExternalImportRequest{Symbol: "BTCUSDT", PositionSide: "LONG", Days: 14}); !errors.Is(err, ErrExternalAlreadyManaged) {
		if err == nil || !errors.Is(err, ErrExternalAlreadyManaged) {
			t.Fatalf("duplicate import not blocked: %v", err)
		}
	}
}

func TestExternalImportRejectsMismatchedTrades(t *testing.T) {
	prepareOwnershipDB(t)
	r := externalReconciler(testService(), 2, 100,
		externalTradeRow(1, 5001, "BUY", "1", "99"))
	if _, err := r.ImportExternalOpen(context.Background(), ExternalImportRequest{
		Symbol: "BTCUSDT", PositionSide: "LONG", Days: 14,
	}); !errors.Is(err, ErrExternalQuantityMismatch) {
		t.Fatalf("partial reconstruction must be rejected: %v", err)
	}
}

func TestExternalImportRejectsStaleConfirmation(t *testing.T) {
	prepareOwnershipDB(t)
	r := externalReconciler(testService(), 2, 100,
		externalTradeRow(1, 5001, "BUY", "2", "100"))
	if _, err := r.ImportExternalOpen(context.Background(), ExternalImportRequest{
		Symbol: "BTCUSDT", PositionSide: "LONG", Days: 14, Apply: true, ExpectedAccountQty: 3,
	}); !errors.Is(err, ErrExternalQuantityChanged) {
		t.Fatalf("stale quantity confirmation must be rejected: %v", err)
	}
}

func TestExternalCandidatesSkipsManagedSides(t *testing.T) {
	prepareOwnershipDB(t)
	s := testService()
	manualFilled(t, s, OwnerManual, IntentOpen, "cand_manual", "7701", 1, 100, "0", "0.01")
	r := Reconciler{
		Ownership: s,
		Executor:  Executor{Ownership: s, Broker: &windowBroker{}},
		Account: fakeAccountPositionSource{positions: []AccountPosition{
			{Symbol: "BTCUSDT", PositionSide: "LONG", Quantity: 1, EntryPrice: 100},
			{Symbol: "ETHUSDT", PositionSide: "SHORT", Quantity: 3, EntryPrice: 3000},
		}},
	}
	list, err := r.ExternalCandidates(context.Background(), 14)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Symbol != "ETHUSDT" {
		t.Fatalf("candidate filter wrong: %+v", list)
	}
}

// The existing UI "manual repair" dialog must produce a cycle that can be
// settled later, so the official opening fills are attached on claim.
func TestManualClaimBackfillsOpeningFills(t *testing.T) {
	prepareOwnershipDB(t)
	s := testService()
	r := externalReconciler(s, 1, 100, externalTradeRow(1, 5001, "BUY", "1", "100"))
	pos, err := r.ManualClaimPosition(context.Background(), ManualClaimInput{
		Symbol: "BTCUSDT", PositionSide: "LONG", Owner: OwnerManual,
		Quantity: 1, ExpectedAccountQty: 1, Reason: "手动开的仓补录测试", Operator: "tester",
	})
	if err != nil {
		t.Fatal(err)
	}
	var fills int
	if err := orm.NewOrm().Raw("SELECT COUNT(*) FROM futures_trade_fills WHERE position_id=?", pos.ID).QueryRow(&fills); err != nil || fills != 1 {
		t.Fatalf("opening fills not attached on claim: %d err=%v", fills, err)
	}
	var orders int
	if err := orm.NewOrm().Raw("SELECT COUNT(*) FROM futures_managed_orders WHERE position_id=? AND intent='open' AND status='filled'", pos.ID).QueryRow(&orders); err != nil || orders != 1 {
		t.Fatalf("opening order not attached on claim: %d err=%v", orders, err)
	}
}
