package feature

import (
	"time"

	"go_binance_futures/models"

	"github.com/beego/beego/v2/client/orm"
	"github.com/beego/beego/v2/core/logs"
)

// riskPauseResumeDue reports whether the pause stamped at pausedAtMs has lasted
// at least hours. Non-positive hours disable auto resume entirely.
func riskPauseResumeDue(nowMs int64, pausedAtMs int64, hours int) bool {
	if hours <= 0 || pausedAtMs <= 0 {
		return false
	}
	return nowMs-pausedAtMs >= int64(hours)*3600*1000
}

// MaybeAutoResumeRiskPause re-arms both direction switches once the
// consecutive-loss circuit breaker has been paused for the configured
// cooldown. It only acts on pauses stamped by settlement (paused_at > 0), so a
// manual "long and short both off" configuration is never overwritten.
func MaybeAutoResumeRiskPause(systemConfig *models.Config) *models.Config {
	if systemConfig == nil {
		return systemConfig
	}
	if systemConfig.FutureRiskResumeHours <= 0 || systemConfig.FutureRiskPausedAt <= 0 {
		return systemConfig
	}
	// Anything still armed means the pause was already lifted; nothing to do.
	if systemConfig.FutureAllowLong == 1 || systemConfig.FutureAllowShort == 1 {
		return systemConfig
	}
	if !riskPauseResumeDue(time.Now().UnixMilli(), systemConfig.FutureRiskPausedAt, systemConfig.FutureRiskResumeHours) {
		return systemConfig
	}
	if _, err := orm.NewOrm().Raw(
		"UPDATE config SET future_allow_long = 1, future_allow_short = 1, settlement_consecutive_losses = 0, future_risk_paused_at = 0 WHERE id = ?",
		systemConfig.ID,
	).Exec(); err != nil {
		logs.Error("risk pause auto resume failed: ", err.Error())
		return systemConfig
	}
	logs.Info("consecutive-loss pause auto resumed after ", systemConfig.FutureRiskResumeHours, " hours; both directions re-enabled")
	systemConfig.FutureAllowLong = 1
	systemConfig.FutureAllowShort = 1
	systemConfig.SettlementConsecutiveLosses = 0
	systemConfig.FutureRiskPausedAt = 0
	return systemConfig
}
