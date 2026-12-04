package futuresownership

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/beego/beego/v2/client/orm"
	"github.com/shopspring/decimal"

	"go_binance_futures/models"
	"go_binance_futures/service/tradefills"
)

// Stable error codes for the UI. Exchange/DB details never leave the server.
var (
	ErrExternalAlreadyManaged   = errors.New("external_open_already_managed")
	ErrExternalPositionNotFound = errors.New("external_open_position_not_found")
	ErrExternalQuantityMismatch = errors.New("external_open_quantity_mismatch")
	ErrExternalQuantityChanged  = errors.New("external_open_account_quantity_changed")
	ErrExternalNoTrades         = errors.New("external_open_no_trades")
	ErrExternalInvalidInput     = errors.New("external_open_invalid_input")
)

// ExternalImportRequest asks the server to rebook an already-open exchange
// position into the local ledger. It never submits, cancels or closes anything.
type ExternalImportRequest struct {
	Symbol             string  `json:"symbol"`
	PositionSide       string  `json:"position_side"`
	Owner              string  `json:"owner"`
	Days               int     `json:"days"`
	Apply              bool    `json:"apply"`
	ExpectedAccountQty float64 `json:"expected_account_qty"`
	Operator           string  `json:"-"`
}

// ExternalImportOrder is one reconstructed opening order of the live position.
type ExternalImportOrder struct {
	ExchangeOrderID string  `json:"exchange_order_id"`
	ClientOrderID   string  `json:"client_order_id"`
	Qty             float64 `json:"qty"`
	AvgPrice        float64 `json:"avg_price"`
	TradedAt        int64   `json:"traded_at"`
}

// ExternalImportResult is what the dry run prints and what --apply returns.
type ExternalImportResult struct {
	Applied           bool                  `json:"applied"`
	Symbol            string                `json:"symbol"`
	PositionSide      string                `json:"position_side"`
	Owner             string                `json:"owner"`
	AccountQty        float64               `json:"account_qty"`
	AccountEntryPrice float64               `json:"account_entry_price"`
	RecoveredQty      float64               `json:"recovered_qty"`
	RecoveredAvgPrice float64               `json:"recovered_avg_price"`
	Fills             int                   `json:"fills"`
	Orders            []ExternalImportOrder `json:"orders"`
	PositionID        int64                 `json:"position_id,omitempty"`
	SourceRef         string                `json:"source_ref,omitempty"`
	Warnings          []string              `json:"warnings,omitempty"`
}

// ExternalCandidate is one live exchange position that has no managed cycle.
type ExternalCandidate struct {
	Symbol             string  `json:"symbol"`
	PositionSide       string  `json:"position_side"`
	Quantity           float64 `json:"quantity"`
	EntryPrice         float64 `json:"entry_price"`
	Notional           float64 `json:"notional"`
	Reconstructable    bool    `json:"reconstructable"`
	Note               string  `json:"note,omitempty"`
	Days               int     `json:"days"`
	SuggestedOwner     string  `json:"suggested_owner"`
	AccountMarkedEmpty bool    `json:"-"`
}

const externalOpenWindowDays = 6

// externalImportOwner limits the import to ownership types whose ledger
// semantics are fully understood by the management loop.
func externalImportOwner(value string) (string, error) {
	switch strings.TrimSpace(value) {
	case "", OwnerManual:
		return OwnerManual, nil
	case OwnerAutoStrategy, OwnerNewCoinRush, OwnerFundingRate:
		return strings.TrimSpace(value), nil
	default:
		return "", fmt.Errorf("%w: owner not importable", ErrExternalInvalidInput)
	}
}

func (r Reconciler) boundReader() (OrderWindowTradeReader, error) {
	if reader, ok := r.Executor.Broker.(OrderWindowTradeReader); ok && reader != nil {
		return reader, nil
	}
	return nil, fmt.Errorf("trade history source unavailable")
}

// ExternalCandidates lists live exchange positions which are not in the ledger.
func (r Reconciler) ExternalCandidates(ctx context.Context, days int) ([]ExternalCandidate, error) {
	if err := r.validateBoundAccount(); err != nil {
		return nil, err
	}
	if r.Account == nil {
		return nil, fmt.Errorf("account position source unavailable")
	}
	if days <= 0 || days > 60 {
		days = 14
	}
	positions, err := r.Account.Positions(ctx)
	if err != nil {
		return nil, err
	}
	managed, err := r.managedSides(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]ExternalCandidate, 0, len(positions))
	seen := map[string]bool{}
	for _, p := range positions {
		if math.Abs(p.Quantity) <= qtyEpsilon || p.Symbol == "" {
			continue
		}
		key := positionKey(p.Symbol, p.PositionSide)
		if seen[key] || managed[key] {
			continue
		}
		seen[key] = true
		out = append(out, ExternalCandidate{
			Symbol: p.Symbol, PositionSide: p.PositionSide, Quantity: math.Abs(p.Quantity),
			EntryPrice: p.EntryPrice, Notional: math.Abs(p.Quantity) * p.EntryPrice,
			Days: days, SuggestedOwner: OwnerManual,
			Note: "交易所存在、本地无周期；补录后只记账，不会被策略平掉",
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Notional > out[j].Notional })
	return out, nil
}

func (r Reconciler) managedSides(ctx context.Context) (map[string]bool, error) {
	owners := []string{OwnerAutoStrategy, OwnerNewCoinRush, OwnerNoticeAutoOrder, OwnerFundingRate, OwnerAgentTrade, OwnerManual}
	out := map[string]bool{}
	for _, owner := range owners {
		rows, err := r.Ownership.ActivePositions(ctx, owner)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			out[positionKey(row.Symbol, row.PositionSide)] = true
		}
	}
	return out, nil
}

// ImportExternalOpen reconstructs the opening fills of one live position from
// official userTrades and (when Apply) books them as a managed cycle.
func (r Reconciler) ImportExternalOpen(ctx context.Context, request ExternalImportRequest) (ExternalImportResult, error) {
	var result ExternalImportResult
	if err := r.validateBoundAccount(); err != nil {
		return result, err
	}
	accountID, err := r.Ownership.accountID()
	if err != nil || accountID != "main" {
		return result, fmt.Errorf("%w: main account only", ErrExternalInvalidInput)
	}
	symbol, err := normalizeSymbol(request.Symbol)
	if err != nil {
		return result, fmt.Errorf("%w: %v", ErrExternalInvalidInput, err)
	}
	side, err := normalizePositionSide(request.PositionSide)
	if err != nil {
		return result, fmt.Errorf("%w: %v", ErrExternalInvalidInput, err)
	}
	owner, err := externalImportOwner(request.Owner)
	if err != nil {
		return result, err
	}
	days := request.Days
	if days <= 0 || days > 60 {
		days = 14
	}

	managed, err := r.managedSides(ctx)
	if err != nil {
		return result, err
	}
	if managed[positionKey(symbol, side)] {
		return result, fmt.Errorf("%w", ErrExternalAlreadyManaged)
	}

	live, err := r.exactPosition(ctx, symbol, side)
	if err != nil {
		return result, err
	}
	if live.Quantity <= qtyEpsilon {
		return result, fmt.Errorf("%w", ErrExternalPositionNotFound)
	}
	if request.Apply && request.ExpectedAccountQty > 0 &&
		math.Abs(request.ExpectedAccountQty-live.Quantity) > qtyEpsilon {
		return result, fmt.Errorf("%w", ErrExternalQuantityChanged)
	}

	reader, err := r.boundReader()
	if err != nil {
		return result, err
	}
	now := r.Ownership.nowMillis()
	recovered, err := reconstructOpenTrades(ctx, reader, symbol, side, live.Quantity, now-int64(days)*86400_000, now)
	if err != nil {
		return result, err
	}

	result.Symbol, result.PositionSide, result.Owner = symbol, side, owner
	result.AccountQty, result.AccountEntryPrice = live.Quantity, live.EntryPrice
	result.RecoveredQty = recovered.qty
	result.RecoveredAvgPrice = recovered.avgPrice
	result.Fills = len(recovered.trades)
	result.Orders = recovered.orders
	if live.EntryPrice > 0 && math.Abs(recovered.avgPrice-live.EntryPrice)/live.EntryPrice > 0.005 {
		result.Warnings = append(result.Warnings, "recovered average price deviates more than 0.5% from the exchange entry price")
	}
	if !request.Apply {
		return result, nil
	}

	positionID, sourceRef, err := r.bookExternalOpen(ctx, owner, symbol, side, recovered)
	if err != nil {
		return result, err
	}
	result.Applied = true
	result.PositionID = positionID
	result.SourceRef = sourceRef
	return result, nil
}

func (r Reconciler) exactPosition(ctx context.Context, symbol, side string) (AccountPosition, error) {
	if exact, ok := r.Account.(ExactPositionSideSource); ok {
		return exact.FreshPositionSide(ctx, symbol, side)
	}
	positions, err := r.Account.Positions(ctx)
	if err != nil {
		return AccountPosition{}, err
	}
	for _, p := range positions {
		if p.Symbol == symbol && p.PositionSide == side {
			return p, nil
		}
	}
	return AccountPosition{Symbol: symbol, PositionSide: side}, nil
}

type externalTrade struct {
	orderID    string
	tradeID    string
	side       string
	qty        float64
	price      float64
	commission float64
	asset      string
	pnl        float64
	time       int64
}

type recoveredOpen struct {
	trades   []externalTrade
	orders   []ExternalImportOrder
	qty      float64
	avgPrice float64
}

// reconstructOpenTrades walks the official trades backwards and keeps the
// contiguous segment whose signed quantity equals the live position.
func reconstructOpenTrades(ctx context.Context, reader OrderWindowTradeReader, symbol, side string, liveQty float64, startMs, endMs int64) (recoveredOpen, error) {
	var out recoveredOpen
	openSide := "BUY"
	if side == "SHORT" {
		openSide = "SELL"
	}
	collected := make([]externalTrade, 0, 64)
	seen := map[string]bool{}
	for cursor := startMs; cursor < endMs; {
		windowEnd := cursor + int64(externalOpenWindowDays)*86400_000
		if windowEnd > endMs {
			windowEnd = endMs
		}
		fromID := int64(0)
		for {
			batch, err := reader.ListAccountTradesByWindow(ctx, symbol, cursor, windowEnd, fromID, 1000)
			if err != nil {
				return out, err
			}
			if len(batch) == 0 {
				break
			}
			lastID := int64(0)
			for _, t := range batch {
				if t == nil || t.ID == 0 || seen[fmt.Sprint(t.ID)] {
					continue
				}
				seen[fmt.Sprint(t.ID)] = true
				if t.PositionSide != "" && t.PositionSide != "BOTH" && string(t.PositionSide) != side {
					continue
				}
				collected = append(collected, externalTrade{
					orderID: fmt.Sprint(t.OrderID), tradeID: fmt.Sprint(t.ID), side: string(t.Side),
				})
				// quantity/price/commission are decimal strings in the SDK struct
				idx := len(collected) - 1
				collected[idx].qty = parseExternalFloat(t.Quantity, 0)
				collected[idx].price = parseExternalFloat(t.Price, 0)
				collected[idx].commission = parseExternalFloat(t.Commission, 0)
				collected[idx].asset = t.CommissionAsset
				collected[idx].pnl = parseExternalFloat(t.RealizedPnl, 0)
				collected[idx].time = t.Time
				if t.ID > lastID {
					lastID = t.ID
				}
			}
			if len(batch) < 1000 {
				break
			}
			fromID = lastID + 1
			if lastID == 0 {
				break
			}
		}
		cursor = windowEnd + 1
	}
	if len(collected) == 0 {
		return out, fmt.Errorf("%w", ErrExternalNoTrades)
	}
	sort.SliceStable(collected, func(i, j int) bool {
		if collected[i].time == collected[j].time {
			return collected[i].tradeID < collected[j].tradeID
		}
		return collected[i].time < collected[j].time
	})
	acc := 0.0
	picked := make([]externalTrade, 0, len(collected))
	for i := len(collected) - 1; i >= 0; i-- {
		t := collected[i]
		if t.side == openSide {
			acc += t.qty
		} else {
			acc -= t.qty
		}
		picked = append(picked, t)
		if acc >= liveQty-qtyEpsilon {
			break
		}
	}
	if math.Abs(acc-liveQty) > math.Max(qtyEpsilon, liveQty*1e-9) {
		return out, fmt.Errorf("%w: recovered %.12f vs exchange %.12f", ErrExternalQuantityMismatch, acc, liveQty)
	}
	for i, j := 0, len(picked)-1; i < j; i, j = i+1, j-1 {
		picked[i], picked[j] = picked[j], picked[i]
	}
	out.trades = picked
	groups := map[string][]externalTrade{}
	orderSeq := make([]string, 0, 8)
	notional, total := 0.0, 0.0
	for _, t := range picked {
		if _, ok := groups[t.orderID]; !ok {
			orderSeq = append(orderSeq, t.orderID)
		}
		groups[t.orderID] = append(groups[t.orderID], t)
		notional += t.qty * t.price
		total += t.qty
	}
	if total <= qtyEpsilon {
		return out, fmt.Errorf("%w", ErrExternalNoTrades)
	}
	out.qty, out.avgPrice = total, notional/total
	for _, orderID := range orderSeq {
		group := groups[orderID]
		q, n := 0.0, 0.0
		for _, t := range group {
			q += t.qty
			n += t.qty * t.price
		}
		out.orders = append(out.orders, ExternalImportOrder{
			ExchangeOrderID: orderID, Qty: q, AvgPrice: n / q, TradedAt: group[0].time,
		})
	}
	return out, nil
}

func parseExternalFloat(value string, fallback float64) float64 {
	d, err := decimal.NewFromString(strings.TrimSpace(value))
	if err != nil {
		return fallback
	}
	f, _ := d.Float64()
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return fallback
	}
	return f
}

// bookExternalOpen writes the cycle through the same ownership APIs the
// strategy uses, so orders/fills keep their normal invariants. Multiple
// exchange fills are aggregated into a single open order because the ledger
// allows only one active cycle per symbol/side.
func (r Reconciler) bookExternalOpen(ctx context.Context, owner, symbol, side string, recovered recoveredOpen) (int64, string, error) {
	openedAt := recovered.trades[0].time
	sourceRef := fmt.Sprintf("external_open:%s:%d", symbol, openedAt)
	clientID := fmt.Sprintf("extm_%s_%d", symbol, openedAt)
	if _, err := r.Ownership.ClaimOrder(ctx, ClaimOrderInput{
		Owner: owner, Symbol: symbol, PositionSide: side, Intent: IntentOpen,
		ClientOrderID: clientID, RequestedQty: recovered.qty, OrderType: "MARKET", SourceRef: sourceRef,
	}); err != nil {
		return 0, "", err
	}
	if err := r.Ownership.MarkOrderSubmitted(ctx, clientID, recovered.orders[0].ExchangeOrderID); err != nil {
		return 0, "", err
	}
	position, err := r.Ownership.ApplyFill(ctx, clientID, recovered.qty, recovered.avgPrice)
	if err != nil {
		return 0, "", err
	}
	if err := r.attachOpeningFills(ctx, position, sourceRef, clientID, recovered); err != nil {
		return 0, "", err
	}
	positionID := position.ID
	now := r.Ownership.nowMillis()
	if _, err := orm.NewOrm().Raw(
		`UPDATE futures_managed_positions SET source_ref=?, settlement_status='open',
		 settlement_processed_at=0, settlement_pnl_sign=0, closed_at=0, updated_at=?
		 WHERE id=? AND status=?`,
		sourceRef, now, positionID, PositionActive).Exec(); err != nil {
		return 0, "", err
	}
	return positionID, sourceRef, nil
}

// attachOpeningFills records the official opening trades of a cycle that was
// created outside the normal submit path (manual claim or external import).
// The ledger keeps one aggregated open order so the existing "one active cycle
// per symbol/side" invariant stays intact.
func (r Reconciler) attachOpeningFills(ctx context.Context, position models.FuturesManagedPosition, sourceRef, clientID string, recovered recoveredOpen) error {
	if len(recovered.trades) == 0 {
		return nil
	}
	var existing int
	if err := orm.NewOrm().Raw("SELECT COUNT(*) FROM futures_managed_orders WHERE client_order_id=?",
		clientID).QueryRow(&existing); err != nil {
		return err
	}
	qty := decimal.NewFromFloat(recovered.qty).String()
	if existing == 0 {
		if _, err := orm.NewOrm().Raw(
			`INSERT INTO futures_managed_orders(account_id,owner,symbol,position_side,intent,client_order_id,
			 exchange_order_id,requested_qty,filled_qty,order_type,status,source_ref,created_at,updated_at,
			 last_reconciled_at,position_id)
			 VALUES(?,?,?,?,'open',?,?,?,?,'MARKET','filled',?,?,?,?,?)`,
			position.AccountID, position.Owner, position.Symbol, position.PositionSide,
			clientID, recovered.orders[0].ExchangeOrderID, qty, qty,
			sourceRef, recovered.trades[0].time, r.Ownership.nowMillis(), r.Ownership.nowMillis(), position.ID).Exec(); err != nil {
			return err
		}
	} else if _, err := orm.NewOrm().Raw(
		`UPDATE futures_managed_orders SET exchange_order_id=?, requested_qty=?, filled_qty=?,
		 status='filled', source_ref=?, position_id=?, updated_at=? WHERE client_order_id=?`,
		recovered.orders[0].ExchangeOrderID, qty, qty, sourceRef, position.ID,
		r.Ownership.nowMillis(), clientID).Exec(); err != nil {
		return err
	}
	for _, t := range recovered.trades {
		fill := models.FuturesTradeFill{
			Market: tradefills.MarketUSDM, AccountID: position.AccountID, Symbol: position.Symbol,
			OrderID: t.orderID, TradeID: t.tradeID, PositionSide: position.PositionSide,
			Qty: decimal.NewFromFloat(t.qty).String(), Price: decimal.NewFromFloat(t.price).String(),
			Commission:      decimal.NewFromFloat(t.commission).String(),
			CommissionAsset: t.asset, RealizedPnL: decimal.NewFromFloat(t.pnl).String(),
			PnLAsset: "USDT", TradeTime: t.time, RESTVerified: true,
		}
		pid := position.ID
		fill.PositionID = &pid
		if err := tradefills.Insert(orm.NewOrm(), fill); err != nil {
			return err
		}
		// An orphan fill may already exist without ownership; bind it to the
		// cycle instead of leaving a second unattributed row behind.
		if _, err := orm.NewOrm().Raw(
			`UPDATE futures_trade_fills SET position_id=?, client_order_id=?, intent=?, position_side=?
			 WHERE market=? AND account_id=? AND symbol=? AND order_id=? AND trade_id=?
			   AND (position_id IS NULL OR position_id=0)`,
			position.ID, clientID, IntentOpen, position.PositionSide,
			tradefills.MarketUSDM, position.AccountID, position.Symbol, t.orderID, t.tradeID).Exec(); err != nil {
			return err
		}
	}
	return nil
}

// BackfillClaimedFills reconstructs the opening trades of a cycle claimed from
// the UI. It is best effort: a missing history must never roll back a claim
// that already verified the exchange position.
func (r Reconciler) BackfillClaimedFills(ctx context.Context, position models.FuturesManagedPosition) error {
	reader, err := r.boundReader()
	if err != nil {
		return err
	}
	now := r.Ownership.nowMillis()
	recovered, err := reconstructOpenTrades(ctx, reader, position.Symbol, position.PositionSide,
		position.ManagedQty, now-14*86400_000, now)
	if err != nil {
		return err
	}
	sourceRef := position.SourceRef
	if sourceRef == "" {
		sourceRef = fmt.Sprintf("external_open:%s:%d", position.Symbol, now)
	}
	clientID := fmt.Sprintf("extm_claim_%d", position.ID)
	return r.attachOpeningFills(ctx, position, sourceRef, clientID, recovered)
}
