package feature

import (
	"testing"

	"go_binance_futures/models"
)

func TestRiskPauseResumeDue(t *testing.T) {
	const hour = int64(3600 * 1000)
	base := int64(1796000000000)
	cases := []struct {
		name     string
		now      int64
		pausedAt int64
		hours    int
		want     bool
	}{
		{"exact 48h", base + 48*hour, base, 48, true},
		{"just before 48h", base + 48*hour - 1, base, 48, false},
		{"disabled when hours is zero", base + 10000*hour, base, 0, false},
		{"disabled when hours negative", base + 48*hour, base, -1, false},
		{"no pause stamp", base + 48*hour, 0, 48, false},
		{"24h config fires at 24h", base + 24*hour, base, 24, true},
	}
	for _, c := range cases {
		if got := riskPauseResumeDue(c.now, c.pausedAt, c.hours); got != c.want {
			t.Fatalf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func TestMaybeAutoResumeSkipsArmedOrManualConfig(t *testing.T) {
	// Already armed: no resume needed, and no DB access must happen.
	armed := &models.Config{FutureAllowLong: 1, FutureRiskResumeHours: 48, FutureRiskPausedAt: 1}
	if got := MaybeAutoResumeRiskPause(armed); got != armed {
		t.Fatalf("armed config must be returned untouched")
	}
	// No pause stamp means the direction switches were disabled manually.
	manual := &models.Config{FutureAllowLong: 0, FutureAllowShort: 0, FutureRiskResumeHours: 48}
	if got := MaybeAutoResumeRiskPause(manual); got != manual {
		t.Fatalf("manual direction shutdown must not be auto resumed")
	}
	// Cooldown disabled.
	disabled := &models.Config{FutureRiskResumeHours: 0, FutureRiskPausedAt: 1}
	if got := MaybeAutoResumeRiskPause(disabled); got != disabled {
		t.Fatalf("resume hours 0 must disable auto resume")
	}
	if got := MaybeAutoResumeRiskPause(nil); got != nil {
		t.Fatalf("nil config must stay nil")
	}
}
