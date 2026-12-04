package controllers

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"go_binance_futures/service/futuresownership"
	"go_binance_futures/utils"

	"github.com/beego/beego/v2/server/web"
	"github.com/golang-jwt/jwt/v5"
)

// ExternalOpenController books an already-open exchange position into the
// local ledger (U-margined only). It never submits, cancels or closes an order:
// the only writes are ledger rows, and every call is audited with the operator.
type ExternalOpenController struct{ web.Controller }

const externalOpenMaxBody = 4096

// respond always sets a real HTTP status so callers and proxies see the same
// outcome as the JSON envelope.
func (ctrl *ExternalOpenController) respond(status int, data map[string]any, msg string) {
	ctrl.Ctx.Output.SetStatus(status)
	_ = ctrl.Ctx.Resp(utils.ResJson(status, data, msg))
}

func (ctrl *ExternalOpenController) authorized() bool {
	claims, ok := ctrl.Ctx.Input.GetData("user").(jwt.MapClaims)
	if !ok {
		ctrl.respond(http.StatusUnauthorized, nil, "external_open_unauthorized")
		return false
	}
	if name, _ := claims["Username"].(string); strings.TrimSpace(name) == "" {
		ctrl.respond(http.StatusUnauthorized, nil, "external_open_unauthorized")
		return false
	}
	return true
}

func (ctrl *ExternalOpenController) operator() string {
	claims, ok := ctrl.Ctx.Input.GetData("user").(jwt.MapClaims)
	if !ok {
		return ""
	}
	name, _ := claims["Username"].(string)
	return strings.TrimSpace(name)
}

// externalOpenErrorCode never leaks exchange or SQL details to the browser.
func externalOpenErrorCode(err error) string {
	switch {
	case errors.Is(err, futuresownership.ErrExternalAlreadyManaged):
		return "external_open_already_managed"
	case errors.Is(err, futuresownership.ErrExternalPositionNotFound):
		return "external_open_position_not_found"
	case errors.Is(err, futuresownership.ErrExternalQuantityMismatch):
		return "external_open_quantity_mismatch"
	case errors.Is(err, futuresownership.ErrExternalQuantityChanged):
		return "external_open_account_quantity_changed"
	case errors.Is(err, futuresownership.ErrExternalNoTrades):
		return "external_open_no_trades"
	case errors.Is(err, futuresownership.ErrExternalInvalidInput):
		return "external_open_invalid_input"
	default:
		return "external_open_rejected"
	}
}

func decodeExternalOpenRequest(body []byte) (futuresownership.ExternalImportRequest, error) {
	var request futuresownership.ExternalImportRequest
	if len(body) == 0 || len(body) > externalOpenMaxBody {
		return request, errors.New("external_open_invalid_input")
	}
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return request, errors.New("external_open_invalid_input")
	}
	return request, nil
}

func (ctrl *ExternalOpenController) requestBody() []byte {
	if len(ctrl.Ctx.Input.RequestBody) > 0 {
		return ctrl.Ctx.Input.RequestBody
	}
	body, _ := io.ReadAll(io.LimitReader(ctrl.Ctx.Request.Body, externalOpenMaxBody+1))
	return body
}

// Candidates lists live exchange positions that have no managed cycle yet.
func (ctrl *ExternalOpenController) Candidates() {
	if !ctrl.authorized() {
		return
	}
	days := 14
	if raw := strings.TrimSpace(ctrl.GetString("days")); raw != "" {
		if parsed, err := parseHistoryInt(raw, 14); err == nil {
			days = parsed
		}
	}
	list, err := futuresownership.DefaultReconciler().ExternalCandidates(ctrl.Ctx.Request.Context(), days)
	if err != nil {
		ctrl.respond(http.StatusServiceUnavailable, nil, externalOpenErrorCode(err))
		return
	}
	ctrl.respond(http.StatusOK, map[string]any{
		"candidates": list, "days": days, "market": "USDM",
	}, "success")
}

// Preview reconstructs the opening fills of one position without writing.
func (ctrl *ExternalOpenController) Preview() {
	if !ctrl.authorized() {
		return
	}
	request, err := decodeExternalOpenRequest(ctrl.requestBody())
	if err != nil {
		ctrl.respond(http.StatusBadRequest, nil, externalOpenErrorCode(err))
		return
	}
	request.Apply = false
	request.Operator = ctrl.operator()
	result, err := futuresownership.DefaultReconciler().ImportExternalOpen(ctrl.Ctx.Request.Context(), request)
	if err != nil {
		ctrl.respond(http.StatusBadRequest, nil, externalOpenErrorCode(err))
		return
	}
	ctrl.respond(http.StatusOK, map[string]any{"plan": result}, "success")
}

// Apply writes the cycle. It requires the caller to confirm the exact quantity
// it saw in the preview so a changed exchange position is never booked blindly.
func (ctrl *ExternalOpenController) Apply() {
	if !ctrl.authorized() {
		return
	}
	request, err := decodeExternalOpenRequest(ctrl.requestBody())
	if err != nil {
		ctrl.respond(http.StatusBadRequest, nil, externalOpenErrorCode(err))
		return
	}
	request.Apply = true
	request.Operator = ctrl.operator()
	if request.ExpectedAccountQty <= 0 {
		ctrl.respond(http.StatusBadRequest, nil, "external_open_invalid_input")
		return
	}
	result, err := futuresownership.DefaultReconciler().ImportExternalOpen(ctrl.Ctx.Request.Context(), request)
	if err != nil {
		ctrl.respond(http.StatusBadRequest, nil, externalOpenErrorCode(err))
		return
	}
	ctrl.respond(http.StatusOK, map[string]any{"plan": result}, "success")
}
