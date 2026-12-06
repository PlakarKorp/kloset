package iostat

import (
	"testing"
	"time"
)

func TestTrackerTotalBytesHasNoSideEffect(t *testing.T) {
	tr := newTracker()
	now := time.Now()

	// two operations below the sampling window: they stay in the partial
	// bucket until Stats() flushes it.
	tr.add(100, 10*time.Millisecond, now)
	tr.add(50, 0, now) // bytes without active time still count
	if got := tr.TotalBytes(); got != 150 {
		t.Fatalf("TotalBytes = %d, want 150", got)
	}

	if tr.bucketBytes != 100 {
		t.Fatalf("TotalBytes flushed the partial bucket (bucketBytes = %d)", tr.bucketBytes)
	}
	if tr.tput.count != 0 {
		t.Fatalf("TotalBytes created a throughput sample")
	}

	s := tr.Stats()
	if s.TotalBytes != 150 {
		t.Fatalf("Stats().TotalBytes = %d, want 150", s.TotalBytes)
	}
	if tr.TotalBytes() != 150 {
		t.Fatalf("TotalBytes changed after Stats()")
	}
}

func TestReporterFunc(t *testing.T) {
	var gotScope string
	var gotR, gotW IOStats
	var r Reporter = ReporterFunc(func(scope string, read, write IOStats) {
		gotScope, gotR, gotW = scope, read, write
	})

	r.ReportIOStats("source", IOStats{TotalBytes: 1}, IOStats{TotalBytes: 2})
	if gotScope != "source" || gotR.TotalBytes != 1 || gotW.TotalBytes != 2 {
		t.Fatalf("unexpected report: %q %d %d", gotScope, gotR.TotalBytes, gotW.TotalBytes)
	}
}

// Scopes without a tracker are skipped rather than dereferenced.
func TestSamplerSkipsNilTracker(t *testing.T) {
	var scopes []string
	rep := ReporterFunc(func(scope string, read, write IOStats) {
		scopes = append(scopes, scope)
	})

	s := NewSampler(rep, time.Hour, ScopedTracker{Name: "nil"}, ScopedTracker{Name: "real", T: New()})
	s.report()

	if len(scopes) != 1 || scopes[0] != "real" {
		t.Fatalf("reported scopes = %v, want [real]", scopes)
	}
}
