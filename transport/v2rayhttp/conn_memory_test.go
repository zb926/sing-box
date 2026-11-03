package v2rayhttp

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

type memoryResponseBody struct{ closed atomic.Bool }

func (b *memoryResponseBody) Read([]byte) (int, error) { return 0, io.EOF }
func (b *memoryResponseBody) Close() error             { b.closed.Store(true); return nil }

type memoryTransport func(*http.Request) (*http.Response, error)

func (f memoryTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestHTTP2CloseReleasesLateResponse(t *testing.T) {
	c := NewLateHTTPConn(io.Discard)
	c.Close()
	body := new(memoryResponseBody)
	c.Setup(body, nil)
	if !body.closed.Load() {
		t.Fatal("late response retained after HTTP/2 connection close")
	}
}
func TestHTTP2CloseUnblocksPendingRead(t *testing.T) {
	c := NewLateHTTPConn(io.Discard)
	done := make(chan struct{})
	defer c.Setup(nil, io.ErrClosedPipe)
	go func() { c.Read(make([]byte, 1)); close(done) }()
	c.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("read remains blocked after close")
	}
}
func TestHTTP2CloseCancelsPendingRequest(t *testing.T) {
	started := make(chan context.Context, 1)
	c := &Client{http2: true, headers: make(http.Header), transport: memoryTransport(func(r *http.Request) (*http.Response, error) {
		started <- r.Context()
		<-r.Context().Done()
		r.Body.Close()
		return nil, r.Context().Err()
	})}
	dialContext, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn, err := c.DialContext(dialContext)
	if err != nil {
		t.Fatal(err)
	}
	ctx := <-started

	conn.Close()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("closed HTTP/2 connection retained pending request")
	}
}
func TestHTTP2ConcurrentSetupAndClose(t *testing.T) {
	for i := 0; i < 100; i++ {
		c := NewLateHTTPConn(io.Discard)
		body := new(memoryResponseBody)
		done := make(chan struct{})
		go func() { c.Setup(body, nil); close(done) }()
		c.Close()
		<-done
		if !body.closed.Load() {
			t.Fatal("response leaked during setup/close race")
		}
	}
}
