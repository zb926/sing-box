package trafficontrol

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/gofrs/uuid/v5"
)

type historyTestTracker struct{ metadata TrackerMetadata }

func (t *historyTestTracker) Metadata() *TrackerMetadata { return &t.metadata }
func (t *historyTestTracker) Close() error               { return nil }

func TestClosedHistoryReleasesSniffingState(t *testing.T) {
	manager := NewManager()
	tracker := &historyTestTracker{metadata: TrackerMetadata{ID: uuid.Must(uuid.NewV4()), Upload: new(atomic.Int64), Download: new(atomic.Int64)}}
	tracker.metadata.Metadata.SniffContext = make([]byte, 1<<20)
	tracker.metadata.Metadata.SniffError = errors.New("parser state")
	tracker.metadata.Metadata.Domain = "example.com"
	manager.Join(tracker)
	manager.Leave(tracker)
	history := manager.ClosedConnections()
	if len(history) != 1 || history[0].Metadata.SniffContext != nil || history[0].Metadata.SniffError != nil {
		t.Fatal("closed history retained parser state")
	}
	if tracker.metadata.Metadata.SniffContext == nil {
		t.Fatal("history cleanup mutated the live tracker")
	}
	if history[0].Metadata.Domain != "example.com" || history[0].ClosedAt.IsZero() {
		t.Fatal("display metadata lost")
	}
	manager.Leave(tracker)
	if len(manager.ClosedConnections()) != 1 {
		t.Fatal("duplicate close added history")
	}
}

func TestConnectionHistoryRemainsBoundedDuringChurn(t *testing.T) {
	manager := NewManager()
	var newest uuid.UUID
	for i := 0; i < closedConnectionsLimit*3; i++ {
		newest = uuid.Must(uuid.NewV4())
		tracker := &historyTestTracker{metadata: TrackerMetadata{ID: newest}}
		manager.Join(tracker)
		manager.Leave(tracker)
	}
	history := manager.ClosedConnections()
	if len(history) != closedConnectionsLimit {
		t.Fatalf("retained %d, limit %d", len(history), closedConnectionsLimit)
	}
	if history[len(history)-1].ID != newest || manager.ConnectionsLen() != 0 {
		t.Fatal("history eviction lost newest or retained active tracker")
	}
}
