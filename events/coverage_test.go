package events_test

import (
	"testing"
	"time"

	"github.com/PlakarKorp/kloset/events"
	"github.com/PlakarKorp/kloset/iostat"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPublishWithoutListenerIsDropped(t *testing.T) {
	bus := events.NewEventsBUS(0)
	// No Listen(): must not block on an unbuffered nil channel.
	bus.Publish(&events.Event{Type: "dropped"})
}

func TestPublishDeliversEvent(t *testing.T) {
	bus := events.NewEventsBUS(1)
	ch := bus.Listen()

	e := &events.Event{Type: "custom"}
	bus.Publish(e)
	require.Same(t, e, <-ch)
}

func TestForward(t *testing.T) {
	src := events.NewEventsBUS(10)
	dst := events.NewEventsBUS(10)
	dstCh := dst.Listen()

	src.Listen()
	src.Publish(&events.Event{Type: "a"})
	src.Publish(&events.Event{Type: "b"})
	src.Close()

	done := make(chan struct{})
	go func() {
		src.Forward(dst)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Forward did not return after the source bus closed")
	}

	require.Equal(t, "a", (<-dstCh).Type)
	require.Equal(t, "b", (<-dstCh).Type)
}

func TestReportIOStats(t *testing.T) {
	bus := events.NewEventsBUS(10)
	ch := bus.Listen()
	em := bus.NewRepositoryEmitter(uuid.New(), "wf")
	<-ch // workflow.start

	// The emitter must be usable wherever an iostat.Reporter is expected.
	var rep iostat.Reporter = em

	read := iostat.IOStats{
		TotalBytes: 100, Duration: time.Second, WallDuration: 2 * time.Second,
		Overall: 100, OverallWall: 50, Min: 1, Avg: 2, Max: 3,
		P50: 4, P75: 5, P80: 6, P90: 7, P95: 8, P99: 9,
		Latency: iostat.LatencyStats{Count: 3, Total: 3 * time.Millisecond, Min: time.Millisecond,
			Avg: time.Millisecond, Max: time.Millisecond, P50: time.Millisecond},
	}
	write := iostat.IOStats{TotalBytes: 200}
	rep.ReportIOStats("storage", read, write)

	e := <-ch
	require.Equal(t, "iostats", e.Type)
	require.Equal(t, events.Info, e.Level)
	require.Equal(t, "storage", e.Data["scope"])

	r := e.Data["r"].(map[string]any)
	require.Equal(t, int64(100), r["total"])
	require.Equal(t, time.Second, r["dt"])
	require.Equal(t, 2*time.Second, r["wall_dt"])
	require.Equal(t, float64(100), r["overall"])
	require.Equal(t, float64(50), r["overall_wall"])
	require.Equal(t, float64(1), r["min"])
	require.Equal(t, float64(2), r["avg"])
	require.Equal(t, float64(3), r["max"])
	require.Equal(t, float64(4), r["p50"])
	require.Equal(t, r["p50"], r["median"], "median is a wire alias of p50")
	require.Equal(t, float64(9), r["p99"])

	lat := r["latency"].(map[string]any)
	require.Equal(t, int64(3), lat["count"])
	require.Equal(t, 3*time.Millisecond, lat["total"])
	require.Equal(t, time.Millisecond, lat["p50"])

	w := e.Data["w"].(map[string]any)
	require.Equal(t, int64(200), w["total"])
}
