package binance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
)

// Read-only COIN-M helpers used to rebook externally opened positions.
// They never submit, cancel or amend an exchange order.

// CoinMPosition is a DAPI position in CONTRACTS (signed: >0 long, <0 short).
type CoinMPosition struct {
	Symbol        string `json:"symbol"`
	PositionSide  string `json:"positionSide"`
	PositionAmt   string `json:"positionAmt"`
	EntryPrice    string `json:"entryPrice"`
	MarkPrice     string `json:"markPrice"`
	MarginAsset   string `json:"marginAsset"`
	UnrealizedPnL string `json:"unRealizedProfit"`
}

// CoinMPositionsContext returns fresh DAPI positions, optionally by symbol.
func CoinMPositionsContext(ctx context.Context, symbol string) ([]CoinMPosition, error) {
	if symbol != "" {
		if err := coinMCheckSymbol(symbol); err != nil {
			return nil, err
		}
	}
	q := url.Values{}
	if symbol != "" {
		q.Set("symbol", symbol)
	}
	var positions []CoinMPosition
	if err := signedCoinMJSON(ctx, http.MethodGet, "/dapi/v1/positionRisk", q, &positions); err != nil {
		return nil, err
	}
	return positions, nil
}

// CoinMUserTradesWindowContext reads official DAPI trades in a time window.
// Binance caps one window at 7 days; callers must slice larger ranges.
func CoinMUserTradesWindowContext(ctx context.Context, symbol string, startTime, endTime, fromID int64, limit int) ([]CoinMTrade, error) {
	if err := coinMCheckSymbol(symbol); err != nil {
		return nil, err
	}
	if startTime <= 0 || endTime <= startTime || endTime-startTime > 7*86400_000 {
		return nil, errors.New("COIN-M userTrades window must be positive and at most 7 days")
	}
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	q := url.Values{
		"symbol":    {symbol},
		"startTime": {strconv.FormatInt(startTime, 10)},
		"endTime":   {strconv.FormatInt(endTime, 10)},
		"limit":     {strconv.Itoa(limit)},
	}
	if fromID > 0 {
		q.Set("fromId", strconv.FormatInt(fromID, 10))
	}
	var trades []CoinMTrade
	if err := signedCoinMJSON(ctx, http.MethodGet, "/dapi/v1/userTrades", q, &trades); err != nil {
		return nil, err
	}
	return trades, nil
}

var coinMContractSizeCache sync.Map // symbol -> float64

// CoinMContractSizeContext returns the USD face value of one contract.
// Public exchangeInfo is used; results are cached per process.
func CoinMContractSizeContext(ctx context.Context, symbol string) (float64, error) {
	if err := coinMCheckSymbol(symbol); err != nil {
		return 0, err
	}
	if cached, ok := coinMContractSizeCache.Load(symbol); ok {
		return cached.(float64), nil
	}
	if deliveryClient.HTTPClient == nil {
		return 0, errors.New("COIN-M transport unavailable")
	}
	endpoint := coinMRuntime.RESTURL + "/dapi/v1/exchangeInfo"
	var payload struct {
		Symbols []struct {
			Symbol       string `json:"symbol"`
			ContractSize string `json:"contractSize"`
			MarginAsset  string `json:"marginAsset"`
		} `json:"symbols"`
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	resp, err := deliveryClient.HTTPClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("COIN-M exchangeInfo HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return 0, err
	}
	for _, item := range payload.Symbols {
		size, err := strconv.ParseFloat(item.ContractSize, 64)
		if err != nil || size <= 0 {
			continue
		}
		coinMContractSizeCache.Store(item.Symbol, size)
	}
	if cached, ok := coinMContractSizeCache.Load(symbol); ok {
		return cached.(float64), nil
	}
	return 0, errors.New("COIN-M contract size unknown for symbol")
}
