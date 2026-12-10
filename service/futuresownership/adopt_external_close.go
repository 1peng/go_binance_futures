package futuresownership

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/adshao/go-binance/v2/futures"
	"github.com/beego/beego/v2/client/orm"
	"github.com/beego/beego/v2/core/logs"

	"go_binance_futures/models"
	"go_binance_futures/service/tradefills"
)

// externalCloseSlack widens the official trade window around the cycle so that
// fills timestamped slightly before an open or after the observed close are
// still considered. It never widens beyond this into other cycles' activity.
const externalCloseSlack = 15 * time.Minute

// adoptedOwnerAllowed restricts automatic adoption to ownership types whose
// exits are strategy-driven or operator-driven stop/exit orders. agent_trade
// keeps its own proposal lifecycle and is never adopted here.
func adoptedOwnerAllowed(owner string) bool {
	switch owner {
	case OwnerAutoStrategy, OwnerNewCoinRush, OwnerNoticeAutoOrder, OwnerFundingRate:
		return true
	}
	return false
}

// adoptExternalCloseExecution closes the accounting gap where a managed cycle
// is flat at the exchange but the closing execution never entered the ledger
// (operator closed manually, an external tool closed it, or the fill row was
// lost to a write conflict). Without this the cycle stays PENDING/incomplete
// forever and settlement alarms fire every minute.
//
// Every guard is fail-closed: the official userTrades window must contain
// exactly the cycle's opening volume on the reducing side, from orders not
// already bound to another managed cycle. Nothing is estimated from prices,
// and no exchange order is ever created or cancelled here.
func (r Reconciler) adoptExternalCloseExecution(ctx context.Context, pos models.FuturesManagedPosition) (bool, error) {
	if !adoptedOwnerAllowed(pos.Owner) {
		return false, nil
	}
	reader, ok := r.Executor.Broker.(OrderWindowTradeReader)
	if !ok {
		return false, nil
	}
	account, err := r.Ownership.accountID()
	if err != nil {
		return false, err
	}
	if account != pos.AccountID {
		return false, fmt.Errorf("closed-cycle account binding mismatch")
	}

	o := orm.NewOrm()
	var orders []models.FuturesManagedOrder
	if _, err := o.QueryTable(new(models.FuturesManagedOrder)).
		Filter("account_id", account).Filter("position_id", pos.ID).OrderBy("id").All(&orders); err != nil {
		return false, err
	}
	for _, order := range orders {
		// A recorded close with execution volume is the normal path; the
		// existing fill verification must own it, not adoption.
		if order.Intent != IntentOpen && order.FilledQty > qtyEpsilon {
			return false, nil
		}
	}

	var opening struct {
		Qty string `orm:"column(qty)"`
	}
	if err := o.Raw(`SELECT COALESCE(SUM(qty),0) AS qty FROM futures_trade_fills
        WHERE market='USDM' AND account_id=? AND position_id=? AND intent='open'`,
		account, pos.ID).QueryRow(&opening); err != nil {
		return false, err
	}
	openingQty, ok := new(big.Rat).SetString(strings.TrimSpace(opening.Qty))
	if !ok || openingQty.Sign() <= 0 {
		return false, nil
	}

	endMs := pos.ClosedAt
	if endMs <= 0 {
		endMs = time.Now().UnixMilli()
	}
	startMs := pos.CreatedAt - externalCloseSlack.Milliseconds()
	endMs += externalCloseSlack.Milliseconds()

	trades, err := listTradesInWindow(ctx, reader, pos.Symbol, startMs, endMs)
	if err != nil {
		return false, err
	}
	candidates := filterReducingTrades(trades, pos, startMs, endMs)
	if len(candidates) == 0 {
		return false, nil
	}

	// Greedily take reducing executions in time order until the opening volume
	// is covered, then require an exact match. A partial external close leaves
	// the cycle unexplained, so it is never adopted as if it were complete.
	orderIDs, groups := groupTradesByOrder(candidates)

	// The window intentionally overlaps neighbouring cycles, so a close that
	// already belongs to another managed cycle can appear here. Those orders
	// must be dropped before the volume comparison: counting them would make
	// the opening volume unmatchable and block adoption forever.
	usable := make([]string, 0, len(orderIDs))
	for _, orderID := range orderIDs {
		idNum, err := strconv.ParseInt(orderID, 10, 64)
		if err != nil || idNum <= 0 {
			continue
		}
		consumed, err := orderBoundElsewhere(o, account, pos.Symbol, pos.ID, orderID)
		if err != nil {
			return false, err
		}
		if consumed {
			continue
		}
		usable = append(usable, orderID)
	}
	if len(usable) == 0 {
		return false, nil
	}

	chosen := make([]string, 0, len(usable))
	total := new(big.Rat)
	for _, orderID := range usable {
		for _, trade := range groups[orderID] {
			qty, ok := new(big.Rat).SetString(strings.TrimSpace(trade.Quantity))
			if !ok || qty.Sign() <= 0 {
				return false, fmt.Errorf("invalid exchange trade quantity in window")
			}
			total.Add(total, qty)
		}
		chosen = append(chosen, orderID)
		if total.Cmp(openingQty) >= 0 {
			break
		}
	}
	if !sameRat(total, openingQty) {
		logs.Warning("报警: closed cycle has unverified reducing trades that do not match opening volume; adoption skipped",
			" account=", account, " position_id=", pos.ID, " symbol=", pos.Symbol,
			" opening=", openingQty.FloatString(12), " candidate=", total.FloatString(12))
		return false, nil
	}

	// Everything below this point is already filtered by orderBoundElsewhere,
	// so no candidate can be bound to another managed cycle or attached to
	// another position's fills.

	sourceRef := ""
	for _, order := range orders {
		if order.Intent == IntentOpen && strings.TrimSpace(order.SourceRef) != "" {
			sourceRef = order.SourceRef
			break
		}
	}

	mutationMu.Lock()
	defer mutationMu.Unlock()
	tx, err := o.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var txo orm.QueryExecutor = tx

	now := r.Ownership.nowMillis()
	for _, orderID := range chosen {
		trade := groups[orderID][0]
		// userTrades carries no clientOrderId, so the adopted ledger row gets a
		// deterministic local identity keyed by the exchange order id.
		clientID := "adopt_" + orderID
		if err := ensureAdoptedClientIDFree(txo, account, clientID, orderID); err != nil {
			return false, err
		}
		orderQty := new(big.Rat)
		for _, t := range groups[orderID] {
			qty, _ := new(big.Rat).SetString(strings.TrimSpace(t.Quantity))
			orderQty.Add(orderQty, qty)
		}
		filledQty, _ := orderQty.Float64()
		row := models.FuturesManagedOrder{
			AccountID: account, Owner: pos.Owner, Symbol: pos.Symbol, PositionSide: pos.PositionSide,
			Intent: IntentClose, ClientOrderID: clientID, ExchangeOrderID: orderID,
			PositionID: &pos.ID, RequestedQty: filledQty, FilledQty: filledQty,
			OrderType: "MARKET", Status: OrderFilled, SourceRef: sourceRef,
			CreatedAt: trade.Time, UpdatedAt: now, LastReconciledAt: now,
		}
		if _, err := txo.Insert(&row); err != nil {
			return false, fmt.Errorf("adopt external close order %s: %w", orderID, err)
		}
		for _, t := range groups[orderID] {
			fill, err := tradefills.FromREST(account, t)
			if err != nil {
				return false, fmt.Errorf("adopted trade %d: %w", t.ID, err)
			}
			if err := tradefills.Insert(txo, fill); err != nil {
				return false, fmt.Errorf("adopted fill %d: %w", t.ID, err)
			}
		}
		// Proof: the adopted ledger must already equal the recorded execution.
		got, qtyErr := tradefills.Quantity(txo, row)
		if qtyErr != nil || !sameRat(got, orderQty) {
			return false, fmt.Errorf("adopted close order %s ledger quantity mismatch", orderID)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	logs.Warning("报警: adopted external closing execution into a managed cycle",
		" account=", account, " position_id=", pos.ID, " symbol=", pos.Symbol,
		" position_side=", pos.PositionSide, " exchange_orders=", strings.Join(chosen, ","),
		" closed_qty=", openingQty.FloatString(12))
	return true, nil
}

// orderBoundElsewhere reports whether an exchange order was already absorbed by
// another managed cycle, either as a recorded order or as attributed fills.
func orderBoundElsewhere(o orm.Ormer, account, symbol string, posID int64, orderID string) (bool, error) {
	var bound int64
	if err := o.Raw(`SELECT COUNT(*) FROM futures_managed_orders WHERE account_id=? AND symbol=?
        AND position_id IS NOT NULL AND position_id<>? AND (exchange_order_id=? OR actual_order_id=?)`,
		account, symbol, posID, orderID, orderID).QueryRow(&bound); err != nil {
		return false, err
	}
	if bound > 0 {
		return true, nil
	}
	var attached int64
	if err := o.Raw(`SELECT COUNT(*) FROM futures_trade_fills WHERE market='USDM' AND account_id=?
        AND symbol=? AND order_id=? AND position_id IS NOT NULL AND position_id<>?`,
		account, symbol, orderID, posID).QueryRow(&attached); err != nil {
		return false, err
	}
	return attached > 0, nil
}

func ensureAdoptedClientIDFree(o orm.QueryExecutor, account, clientID, orderID string) error {
	var existing models.FuturesManagedOrder
	err := o.QueryTable(new(models.FuturesManagedOrder)).
		Filter("account_id", account).Filter("client_order_id", clientID).One(&existing)
	if err == orm.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if strings.TrimSpace(existing.ExchangeOrderID) == orderID {
		return fmt.Errorf("adopted order already recorded by %s", clientID)
	}
	return fmt.Errorf("adopted client order id %q already belongs to another managed order", clientID)
}

func listTradesInWindow(ctx context.Context, reader OrderWindowTradeReader, symbol string, startMs, endMs int64) ([]*futures.AccountTrade, error) {
	const pageSize, maxPages = 1000, 12
	var fromID int64
	var all []*futures.AccountTrade
	for page := 0; page < maxPages; page++ {
		batch, err := reader.ListAccountTradesByWindow(ctx, symbol, startMs, endMs, fromID, pageSize)
		if err != nil {
			return nil, fmt.Errorf("official userTrades window lookup: %w", err)
		}
		all = append(all, batch...)
		if len(batch) < pageSize {
			return all, nil
		}
		next := fromID
		for _, t := range batch {
			if t != nil && t.ID >= next {
				next = t.ID + 1
			}
		}
		if next <= fromID {
			return nil, fmt.Errorf("official userTrades pagination did not advance")
		}
		fromID = next
	}
	return nil, fmt.Errorf("official userTrades window pagination exceeds safety limit")
}

// filterReducingTrades keeps only executions that reduce the cycle's side.
func filterReducingTrades(trades []*futures.AccountTrade, pos models.FuturesManagedPosition, startMs, endMs int64) []*futures.AccountTrade {
	reduceSide := futures.SideTypeSell
	if pos.PositionSide == "SHORT" {
		reduceSide = futures.SideTypeBuy
	}
	out := make([]*futures.AccountTrade, 0, len(trades))
	for _, t := range trades {
		if t == nil || t.OrderID <= 0 || t.Time < startMs || t.Time > endMs {
			continue
		}
		if !strings.EqualFold(t.Symbol, pos.Symbol) || t.Side != reduceSide {
			continue
		}
		side := string(t.PositionSide)
		if side != "" && side != "BOTH" && !strings.EqualFold(side, pos.PositionSide) {
			continue
		}
		out = append(out, t)
	}
	return out
}

// groupTradesByOrder groups executions per exchange order and returns the
// order IDs sorted by first execution time, with each group time-ordered.
func groupTradesByOrder(trades []*futures.AccountTrade) ([]string, map[string][]*futures.AccountTrade) {
	groups := make(map[string][]*futures.AccountTrade)
	for _, t := range trades {
		key := strconv.FormatInt(t.OrderID, 10)
		groups[key] = append(groups[key], t)
	}
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.SliceStable(ids, func(i, j int) bool {
		return earliestTime(groups[ids[i]]) < earliestTime(groups[ids[j]])
	})
	for _, id := range ids {
		sort.SliceStable(groups[id], func(i, j int) bool { return groups[id][i].Time < groups[id][j].Time })
	}
	return ids, groups
}

func earliestTime(trades []*futures.AccountTrade) int64 {
	min := int64(^uint64(0) >> 1)
	for _, t := range trades {
		if t.Time < min {
			min = t.Time
		}
	}
	return min
}

func sameRat(a, b *big.Rat) bool {
	if a == nil || b == nil {
		return false
	}
	diff := new(big.Rat).Sub(a, b)
	return new(big.Rat).Abs(diff).Cmp(big.NewRat(1, 100000000)) <= 0
}
