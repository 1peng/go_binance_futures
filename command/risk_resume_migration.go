package command

import (
	"fmt"

	"github.com/beego/beego/v2/client/orm"
)

// ensureV29RiskResumeColumns verifies the risk-pause auto-resume columns exist
// and backfills the default cooldown for existing installations. The ALTER
// itself is produced by the ORM schema sync, so this step stays idempotent and
// only checks/repairs what the binary relies on.
func ensureV29RiskResumeColumns(o orm.Ormer) error {
	var rows []struct {
		FutureRiskResumeHours int   `orm:"column(future_risk_resume_hours)"`
		FutureRiskPausedAt    int64 `orm:"column(future_risk_paused_at)"`
	}
	if _, err := o.Raw("SELECT future_risk_resume_hours, future_risk_paused_at FROM config WHERE 1=0").QueryRows(&rows); err != nil {
		return fmt.Errorf("config risk resume columns missing or invalid: %w", err)
	}
	// Fresh columns land with the DB default (0). 0 means "auto resume disabled",
	// so backfill the intended default once; later manual 0s stay untouched.
	if _, err := o.Raw("UPDATE config SET future_risk_resume_hours = 48 WHERE future_risk_resume_hours IS NULL OR future_risk_resume_hours = 0").Exec(); err != nil {
		return fmt.Errorf("backfill risk resume hours: %w", err)
	}
	if _, err := o.Raw("UPDATE config SET future_risk_paused_at = 0 WHERE future_risk_paused_at IS NULL").Exec(); err != nil {
		return fmt.Errorf("backfill risk paused timestamp: %w", err)
	}
	return nil
}
