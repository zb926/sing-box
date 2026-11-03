package oomkiller

import (
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
)

type memoryTestRouter struct {
	adapter.Router
	resets  int
	onReset func()
}

func (r *memoryTestRouter) ResetNetwork() {
	r.resets++
	if r.onReset != nil {
		r.onReset()
	}
}

func newMemoryTestTimer(t *testing.T, reclaim bool, usage *uint64, free func()) (*adaptiveTimer, *memoryTestRouter) {
	t.Helper()
	router := new(memoryTestRouter)
	timer := newAdaptiveTimer(log.NewNOPFactory().Logger(), router, timerConfig{
		memoryLimit: 44 << 20, safetyMargin: 5 << 20, minInterval: time.Hour,
		maxInterval: time.Hour, checksBeforeLimit: 4, reclaimMemory: reclaim,
	})
	timer.readUsage = func() uint64 { return *usage }
	timer.freeMemory = free
	timer.start(0)
	t.Cleanup(timer.stop)
	return timer, router
}

func TestReclaimAvoidsResetForRecoverableThreshold(t *testing.T) {
	usage := uint64(45 << 20)
	freed := 0
	timer, router := newMemoryTestTimer(t, true, &usage, func() { freed++; usage = 37 << 20 })
	timer.poll()
	if freed != 1 || router.resets != 0 {
		t.Fatalf("free=%d resets=%d", freed, router.resets)
	}
	if timer.previousUsage != usage {
		t.Fatal("next sample still compares against unreclaimed footprint")
	}
}

func TestReclaimRetainsResetForPersistentHighMemory(t *testing.T) {
	usage := uint64(45 << 20)
	freed := 0
	timer, router := newMemoryTestTimer(t, true, &usage, func() { freed++ })
	router.onReset = func() {
		if freed == 0 {
			t.Error("reset happened before reclamation")
		}
	}
	timer.poll()
	if router.resets != 1 || freed != 2 {
		t.Fatalf("free=%d resets=%d", freed, router.resets)
	}
}

func TestProactiveReclaimIsRateLimitedButHardThresholdStillReclaims(t *testing.T) {
	usage := uint64(40 << 20)
	freed := 0
	timer, router := newMemoryTestTimer(t, true, &usage, func() { freed++ })
	timer.poll()
	timer.poll()
	if freed != 1 || router.resets != 0 {
		t.Fatalf("free=%d resets=%d", freed, router.resets)
	}
	usage = 44 << 20
	timer.freeMemory = func() { freed++; usage = 38 << 20 }
	timer.poll()
	if freed != 2 || router.resets != 0 {
		t.Fatalf("hard threshold skipped reclamation: free=%d resets=%d", freed, router.resets)
	}
}

func TestReclaimKeepsLowUsageAndLegacyBehavior(t *testing.T) {
	for _, reclaim := range []bool{true, false} {
		usage := uint64(30 << 20)
		freed := 0
		timer, router := newMemoryTestTimer(t, reclaim, &usage, func() { freed++ })
		timer.poll()
		if freed != 0 || router.resets != 0 {
			t.Fatal("low usage disturbed connections")
		}
		timer.stop()
	}
	usage := uint64(45 << 20)
	freed := 0
	timer, router := newMemoryTestTimer(t, false, &usage, func() { freed++ })
	router.onReset = func() {
		if freed != 0 {
			t.Error("legacy reset ordering changed")
		}
	}
	timer.poll()
	if router.resets != 1 || freed != 1 {
		t.Fatalf("free=%d resets=%d", freed, router.resets)
	}
}

func TestClosedMemoryMonitorCannotBeRestarted(t *testing.T) {
	usage := uint64(40 << 20)
	freed := 0
	timer, router := newMemoryTestTimer(t, true, &usage, func() { freed++ })
	timer.close()
	timer.startNow()
	timer.start(0)
	timer.poll()
	if timer.running() || freed != 0 || router.resets != 0 {
		t.Fatal("closed monitor restarted")
	}
}
