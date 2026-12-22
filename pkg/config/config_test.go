package config

import (
	"testing"
	"time"
)

func TestRetention(t *testing.T) {
	t.Setenv("CONDUCTOR_CLUSTER_TOKEN", "x")
	for in, want := range map[string]time.Duration{"": 0, "0": 0, "0d": 0, "1d": 24 * time.Hour, "30d": 720 * time.Hour, "36h": 36 * time.Hour} {
		t.Setenv("CONDUCTOR_RETENTION", in)
		c, err := Load()
		if err != nil || c.Retention != want {
			t.Errorf("CONDUCTOR_RETENTION=%q: %v, %v, want %v", in, c, err, want)
		}
	}
	// Too short, or not a period at all.
	for _, in := range []string{"1h", "-30d", "-720h", "d", "1.5d", "soon"} {
		t.Setenv("CONDUCTOR_RETENTION", in)
		if _, err := Load(); err == nil {
			t.Errorf("CONDUCTOR_RETENTION=%q was accepted", in)
		}
	}
}
