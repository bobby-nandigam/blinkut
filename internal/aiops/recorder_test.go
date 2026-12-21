package aiops

import (
	"testing"
	"time"
)

func TestRecorderBetweenAndWraparound(t *testing.T) {
	rec := NewRecorder(3) // small ring to force wraparound
	base := time.Date(2026, 1, 1, 20, 0, 0, 0, time.UTC)
	for i := 0; i < 5; i++ {
		rec.record(ErrorEvent{Time: base.Add(time.Duration(i) * time.Minute), Status: 500})
	}
	// Ring holds the last 3 (minutes 2,3,4).
	got := rec.Between(base, base.Add(10*time.Minute))
	if len(got) != 3 {
		t.Fatalf("expected 3 retained events, got %d", len(got))
	}

	// Window filter.
	win := rec.Between(base.Add(3*time.Minute), base.Add(4*time.Minute))
	if len(win) != 2 {
		t.Fatalf("expected 2 events in [3m,4m], got %d", len(win))
	}
}
