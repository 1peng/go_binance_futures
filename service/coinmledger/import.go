package coinmledger

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/beego/beego/v2/client/orm"
	"github.com/shopspring/decimal"

	"go_binance_futures/feature/api/binance"
)

// Package coinmledger only writes COIN-M ledger rows. It never submits,
// cancels or closes an exchange order, and it books cycles with status MANUAL
// so the strategy runner never manages them.

var (
	ErrAlreadyManaged   = errors.New("coinm_external_already_managed")
	ErrPositionNotFound = errors.New("coinm_external_position_not_found")
	ErrQuantityMismatch = errors.New("coinm_external_quantity_mismatch")
	ErrQuantityChanged  = errors.New("coinm_external_account_quantity_changed")
	ErrNoTrades         = errors.New("coinm_external_no_trades")
	ErrInvalidInput     = errors.New("coinm_external_invalid_input")
)

const (
	statusManual = "MANUAL"
	orderFilled  = "FILLED"
	windowDays   = 6
)

// Source is the exchange read surface, injectable for tests.
type Source interface {
	Positions(ctx context.Context, symbol string) ([]binance.CoinMPosition, error)
	Trades(ctx context.Context, symbol string, startMs, endMs int64) ([]binance.CoinMTrade, error)
	ContractSize(ctx context.Context, symbol string) (float64, error)
}

// LiveSource is the production DAPI implementation.
type LiveSource struct{}

func (LiveSource) Positions(ctx context.Context, symbol string) ([]binance.CoinMPosition, error) {
	return binance.CoinMPositionsContext(ctx, symbol)
}

func (LiveSource) Trades(ctx context.Context, symbol string, startMs, endMs int64) ([]binance.CoinMTrade, error) {
	out := make([]binance.CoinMTrade, 0, 64)
	for cursor := startMs; cursor < endMs; {
		windowEnd := cursor + int64(windowDays)*86400_000
		if windowEnd > endMs {
			windowEnd = endMs
		}
		fromID := int64(0)
		for {
			batch, err := binance.CoinMUserTradesWindowContext(ctx, symbol, cursor, windowEnd, fromID, 1000)
			if err != nil {
				return nil, err
			}
			if len(batch) == 0 {
				break
			}
			out = append(out, batch...)
			if len(batch) < 1000 {
				break
			}
			last := batch[len(batch)-1].TradeID
			if last <= fromID {
				break
			}
			fromID = last + 1
		}
		cursor = windowEnd + 1
	}
	return out, nil
}

func (LiveSource) ContractSize(ctx context.Context, symbol string) (float64, error) {
	return binance.CoinMContractSizeContext(ctx, symbol)
}

// Request asks to rebook one live COIN-M position.
type Request struct {
	Symbol       string  `json:"symbol"`
	PositionSide string  `json:"position_side"`
	Days         int     `json:"days"`
	Apply        bool    `json:"apply"`
	ExpectedQty  float64 `json:"expected_account_qty"`
	Reason       string  `json:"reason"`
	Operator     string  `json:"operator"`
}

// Plan is the dry-run/preview result.
type Plan struct {
	Applied      bool     `json:"applied"`
	Market       string   `json:"market"`
	Symbol       string   `json:"symbol"`
	PositionSide string   `json:"position_side"`
	Contracts    float64  `json:"contracts"`
	EntryPrice   float64  `json:"entry_price"`
	MarginAsset  string   `json:"margin_asset"`
	ContractSize float64  `json:"contract_size"`
	NotionalUSD  float64  `json:"notional_usd"`
	Orders       []Order  `json:"orders"`
	Fills        int      `json:"fills"`
	PositionID   int64    `json:"position_id,omitempty"`
	Warnings     []string `json:"warnings,omitempty"`
}

// Order is one reconstructed DAPI order of the live position.
type Order struct {
	ExchangeOrderID string  `json:"exchange_order_id"`
	Contracts       float64 `json:"contracts"`
	AvgPrice        float64 `json:"avg_price"`
	TradedAt        int64   `json:"traded_at"`
}

// Candidate is a live COIN-M position with no local cycle.
type Candidate struct {
	Symbol       string  `json:"symbol"`
	PositionSide string  `json:"position_side"`
	Quantity     float64 `json:"quantity"`
	EntryPrice   float64 `json:"entry_price"`
	MarginAsset  string  `json:"margin_asset"`
	NotionalUSD  float64 `json:"notional_usd"`
	Market       string  `json:"market"`
	Owner        string  `json:"owner"`
	ManagedQty   float64 `json:"managed_qty"`
	ManagedState string  `json:"managed_status"`
}

type Service struct {
	DB  orm.Ormer
	Src Source
	Now func() int64
}

func DefaultService() Service { return Service{Src: LiveSource{}} }

func (s Service) ormer() orm.Ormer {
	if s.DB != nil {
		return s.DB
	}
	return orm.NewOrm()
}

func (s Service) nowMs() int64 {
	if s.Now != nil {
		return s.Now()
	}
	return nowMillis()
}

// Candidates lists live DAPI positions which have no local cycle (or only a
// closed one), so the UI can offer to book them.
func (s Service) Candidates(ctx context.Context) ([]Candidate, error) {
	if s.Src == nil {
		return nil, fmt.Errorf("%w: coin-m source unavailable", ErrInvalidInput)
	}
	live, err := s.Src.Positions(ctx, "")
	if err != nil {
		return nil, err
	}
	managed, err := s.activeCycles(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Candidate, 0, len(live))
	for _, p := range live {
		contracts, err := strconv.ParseFloat(strings.TrimSpace(p.PositionAmt), 64)
		if err != nil || math.Abs(contracts) <= 1e-12 {
			continue
		}
		side := sideOf(contracts, p.PositionSide)
		key := p.Symbol + "|" + side
		c := Candidate{Symbol: p.Symbol, PositionSide: side, Quantity: math.Abs(contracts),
			EntryPrice: parseFloat(p.EntryPrice), MarginAsset: p.MarginAsset, Market: "COINM"}
		if row, ok := managed[key]; ok {
			c.Owner, c.ManagedQty, c.ManagedState = row.owner, row.qty, row.status
		} else {
			c.Owner = "unmanaged"
		}
		if size, err := s.Src.ContractSize(ctx, p.Symbol); err == nil && size > 0 {
			c.NotionalUSD = math.Abs(contracts) * size
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NotionalUSD > out[j].NotionalUSD })
	return out, nil
}

type cycleRow struct {
	owner  string
	qty    float64
	status string
}

func (s Service) activeCycles(ctx context.Context) (map[string]cycleRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var rows []struct {
		Symbol             string
		PositionSide       string
		RemainingContracts decimal.Decimal
		Status             string
	}
	if _, err := s.ormer().Raw(
		`SELECT symbol, position_side, remaining_contracts, status FROM coin_m_managed_positions
		 WHERE status IN ('OPEN','PENDING_OPEN','RECONCILE_REQUIRED','MANUAL')`).QueryRows(&rows); err != nil {
		return nil, err
	}
	out := make(map[string]cycleRow, len(rows))
	for _, row := range rows {
		qty, _ := row.RemainingContracts.Float64()
		owner := "auto_strategy"
		if row.Status == statusManual {
			owner = "manual"
		}
		out[row.Symbol+"|"+row.PositionSide] = cycleRow{owner: owner, qty: qty, status: row.Status}
	}
	return out, nil
}

// Import reconstructs the opening trades of one live COIN-M position and, when
// Apply is set, books it as a MANUAL cycle.
func (s Service) Import(ctx context.Context, req Request) (Plan, error) {
	var plan Plan
	if s.Src == nil {
		return plan, fmt.Errorf("%w: coin-m source unavailable", ErrInvalidInput)
	}
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	side := strings.ToUpper(strings.TrimSpace(req.PositionSide))
	if symbol == "" || (side != "LONG" && side != "SHORT") {
		return plan, fmt.Errorf("%w: symbol and position_side are required", ErrInvalidInput)
	}
	days := req.Days
	if days <= 0 || days > 60 {
		days = 14
	}
	managed, err := s.activeCycles(ctx)
	if err != nil {
		return plan, err
	}
	if row, ok := managed[symbol+"|"+side]; ok {
		return plan, fmt.Errorf("%w: %s %s already booked as %s", ErrAlreadyManaged, symbol, side, row.owner)
	}
	live, err := s.exactPosition(ctx, symbol, side)
	if err != nil {
		return plan, err
	}
	contracts := live.contracts
	if contracts <= 0 {
		return plan, ErrPositionNotFound
	}
	if req.Apply && req.ExpectedQty > 0 && math.Abs(req.ExpectedQty-contracts) > 1e-9 {
		return plan, ErrQuantityChanged
	}
	now := s.nowMs()
	trades, err := s.Src.Trades(ctx, symbol, now-int64(days)*86400_000, now)
	if err != nil {
		return plan, err
	}
	orders, total, avg, picked, err := pickOpeningTrades(trades, side, contracts)
	if err != nil {
		return plan, err
	}
	size, sizeErr := s.Src.ContractSize(ctx, symbol)
	if sizeErr != nil || size <= 0 {
		plan.Warnings = append(plan.Warnings, "contract size unavailable; notional not computed")
		size = 0
	}
	plan.Market, plan.Symbol, plan.PositionSide = "COINM", symbol, side
	plan.Contracts, plan.EntryPrice = total, avg
	plan.MarginAsset = live.marginAsset
	plan.ContractSize, plan.NotionalUSD = size, total*size
	plan.Orders = orders
	plan.Fills = len(picked)
	if live.entryPrice > 0 && math.Abs(avg-live.entryPrice)/live.entryPrice > 0.005 {
		plan.Warnings = append(plan.Warnings, "recovered average price deviates more than 0.5% from the exchange entry price")
	}
	if !req.Apply {
		return plan, nil
	}
	positionID, err := s.book(ctx, symbol, side, live, total, avg, size, picked)
	if err != nil {
		return plan, err
	}
	plan.Applied, plan.PositionID = true, positionID
	return plan, nil
}

type livePosition struct {
	contracts   float64
	entryPrice  float64
	marginAsset string
}

func (s Service) exactPosition(ctx context.Context, symbol, side string) (livePosition, error) {
	positions, err := s.Src.Positions(ctx, symbol)
	if err != nil {
		return livePosition{}, err
	}
	for _, p := range positions {
		if p.Symbol != symbol {
			continue
		}
		amt, err := strconv.ParseFloat(strings.TrimSpace(p.PositionAmt), 64)
		if err != nil || math.Abs(amt) <= 1e-12 {
			continue
		}
		if sideOf(amt, p.PositionSide) != side {
			continue
		}
		asset := p.MarginAsset
		if asset == "" {
			asset = strings.TrimSuffix(symbol, "USD_PERP")
		}
		return livePosition{contracts: math.Abs(amt), entryPrice: parseFloat(p.EntryPrice), marginAsset: asset}, nil
	}
	return livePosition{}, ErrPositionNotFound
}

func sideOf(amount float64, declared string) string {
	if declared == "LONG" || declared == "SHORT" {
		return declared
	}
	if amount > 0 {
		return "LONG"
	}
	return "SHORT"
}

// pickOpeningTrades walks trades backwards and keeps the contiguous segment
// whose signed contracts equal the live position.
func pickOpeningTrades(trades []binance.CoinMTrade, side string, live float64) ([]Order, float64, float64, []binance.CoinMTrade, error) {
	openSide := "BUY"
	if side == "SHORT" {
		openSide = "SELL"
	}
	usable := make([]binance.CoinMTrade, 0, len(trades))
	for _, t := range trades {
		if t.PositionSide != "" && t.PositionSide != "BOTH" && t.PositionSide != side {
			continue
		}
		usable = append(usable, t)
	}
	sort.SliceStable(usable, func(i, j int) bool {
		if usable[i].Time == usable[j].Time {
			return usable[i].TradeID < usable[j].TradeID
		}
		return usable[i].Time < usable[j].Time
	})
	if len(usable) == 0 {
		return nil, 0, 0, nil, ErrNoTrades
	}
	acc := 0.0
	picked := make([]binance.CoinMTrade, 0, len(usable))
	for i := len(usable) - 1; i >= 0; i-- {
		t := usable[i]
		qty := parseFloat(t.Quantity)
		if t.Side == openSide {
			acc += qty
		} else {
			acc -= qty
		}
		picked = append(picked, t)
		if acc >= live-1e-12 {
			break
		}
	}
	if math.Abs(acc-live) > math.Max(1e-9, live*1e-9) {
		return nil, 0, 0, nil, fmt.Errorf("%w: recovered %.12f vs exchange %.12f", ErrQuantityMismatch, acc, live)
	}
	for i, j := 0, len(picked)-1; i < j; i, j = i+1, j-1 {
		picked[i], picked[j] = picked[j], picked[i]
	}
	groups := map[string][]binance.CoinMTrade{}
	orderSeq := make([]string, 0, 4)
	notional, total := 0.0, 0.0
	for _, t := range picked {
		key := strconv.FormatInt(t.OrderID, 10)
		if _, ok := groups[key]; !ok {
			orderSeq = append(orderSeq, key)
		}
		groups[key] = append(groups[key], t)
		qty, price := parseFloat(t.Quantity), parseFloat(t.Price)
		notional += qty * price
		total += qty
	}
	if total <= 1e-12 {
		return nil, 0, 0, nil, ErrNoTrades
	}
	orders := make([]Order, 0, len(orderSeq))
	for _, key := range orderSeq {
		q, n := 0.0, 0.0
		for _, t := range groups[key] {
			qty, price := parseFloat(t.Quantity), parseFloat(t.Price)
			q += qty
			n += qty * price
		}
		orders = append(orders, Order{ExchangeOrderID: key, Contracts: q, AvgPrice: n / q, TradedAt: groups[key][0].Time})
	}
	return orders, total, notional / total, picked, nil
}

func (s Service) book(ctx context.Context, symbol, side string, live livePosition, contracts, avg, contractSize float64, fills []binance.CoinMTrade) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	db := s.ormer()
	now := s.nowMs()
	tx, err := db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	openSide := "BUY"
	if side == "SHORT" {
		openSide = "SELL"
	}
	res, err := tx.Raw(
		`INSERT INTO coin_m_managed_positions
		 (symbol,position_side,margin_asset,contract_size,entry_price,opened_contracts,remaining_contracts,
		  realized_pnl,status,created_at,updated_at,closed_at)
		 VALUES(?,?,?,?,?,?,?,0,?,?,?,0)`,
		symbol, side, live.marginAsset, dec(contractSize), dec(avg), dec(contracts), dec(contracts),
		statusManual, fills[0].Time, now).Exec()
	if err != nil {
		return 0, err
	}
	positionID, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	clientID := fmt.Sprintf("extm%d", fills[0].Time)
	if len(clientID) > 36 {
		clientID = clientID[:36]
	}
	ores, err := tx.Raw(
		`INSERT INTO coin_m_managed_orders
		 (position_id,symbol,position_side,intent,side,order_type,client_order_id,exchange_order_id,
		  requested_contracts,filled_contracts,status,created_at,updated_at)
		 VALUES(?,?,?,'open',?,'MARKET',?,?,?,?,?,?,?)`,
		positionID, symbol, side, openSide, clientID, strconv.FormatInt(fills[0].OrderID, 10),
		dec(contracts), dec(contracts), orderFilled, fills[0].Time, now).Exec()
	if err != nil {
		return 0, err
	}
	orderID, err := ores.LastInsertId()
	if err != nil {
		return 0, err
	}
	for _, fill := range fills {
		asset := fill.CommissionAsset
		if asset == "" {
			asset = live.marginAsset
		}
		pnlAsset := fill.MarginAsset
		if pnlAsset == "" {
			pnlAsset = live.marginAsset
		}
		if _, err := tx.Raw(
			`INSERT INTO coin_m_trade_fills
			 (position_id,order_id,symbol,position_side,side,exchange_order_id,trade_id,contracts,price,
			  realized_pnl,pnl_asset,commission,commission_asset,trade_time)
			 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			positionID, orderID, symbol, side, fill.Side, strconv.FormatInt(fill.OrderID, 10),
			strconv.FormatInt(fill.TradeID, 10), dec(parseFloat(fill.Quantity)), dec(parseFloat(fill.Price)),
			dec(parseFloat(fill.RealizedPnL)), pnlAsset, dec(parseFloat(fill.Commission)), asset,
			fill.Time).Exec(); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return positionID, nil
}

func nowMillis() int64 { return time.Now().UnixMilli() }

func dec(value float64) string { return decimal.NewFromFloat(value).String() }

func parseFloat(value string) float64 {
	f, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0
	}
	return f
}
