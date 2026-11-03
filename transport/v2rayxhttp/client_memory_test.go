package v2rayxhttp

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

type memoryRoundTripper func(*http.Request) (*http.Response, error)

func (f memoryRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type memoryBody struct{ closed atomic.Bool }

func (b *memoryBody) Read(p []byte) (int, error) { return 0, io.EOF }
func (b *memoryBody) Close() error               { b.closed.Store(true); return nil }

func TestWaitReadCloserClosesLateResponse(t *testing.T) {
	r := &waitReadCloser{wait: make(chan struct{})}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	body := new(memoryBody)
	r.Set(body)
	if !body.closed.Load() {
		t.Fatal("response arriving after connection close was retained")
	}
}
func TestWaitReadCloserConcurrentCloseAndResponse(t *testing.T) {
	for i := 0; i < 100; i++ {
		r := &waitReadCloser{wait: make(chan struct{})}
		body := new(memoryBody)
		done := make(chan struct{})
		go func() { r.Set(body); close(done) }()
		r.Close()
		<-done
		if !body.closed.Load() {
			t.Fatal("response body leaked")
		}
	}
}
func TestPacketUpWriterDoesNotRetainMaximumPostBuffer(t *testing.T) {
	c := &Client{options: normalizedOptions{scMaxEachPostBytes: rangeOption{from: 1000000, to: 1000000}}}
	w := newPacketUpWriter(context.Background(), c, "test")
	if cap(w.buffer) != 0 {
		t.Fatalf("idle connection preallocates %d bytes", cap(w.buffer))
	}
}
func TestPacketUpWriterReleasesWrittenBuffer(t *testing.T) {
	c := &Client{headers: make(http.Header), requestURL: url.URL{Scheme: "https", Host: "example.invalid"}, options: normalizedOptions{scMaxEachPostBytes: rangeOption{from: 1000000, to: 1000000}, uplinkHTTPMethod: "POST"}, transport: memoryRoundTripper(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			io.Copy(io.Discard, r.Body)
			r.Body.Close()
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(http.NoBody)}, nil
	})}
	w := newPacketUpWriter(context.Background(), c, "test")
	if _, err := w.Write(make([]byte, 128<<10)); err != nil {
		t.Fatal(err)
	}
	if cap(w.buffer) != 0 {
		t.Fatalf("completed upload retains %d bytes", cap(w.buffer))
	}
}
func TestConnectionCloseCancelsPendingResponse(t *testing.T) {
	requestContext := make(chan context.Context, 1)
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	c := &Client{headers: make(http.Header), requestURL: url.URL{Scheme: "https", Host: "example.invalid"}, options: normalizedOptions{mode: modePacketUp}, transport: memoryRoundTripper(func(r *http.Request) (*http.Response, error) {
		requestContext <- r.Context()
		httptrace.ContextClientTrace(r.Context()).GotConn(httptrace.GotConnInfo{Conn: left})
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	dialCtx, cancel := context.WithCancel(context.Background())
	conn, err := c.DialContext(dialCtx)
	if err != nil {
		t.Fatal(err)
	}
	ctx := <-requestContext
	cancel()
	select {
	case <-ctx.Done():
		t.Fatal("completed dial context canceled established connection")
	default:
	}
	conn.Close()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("closed connection left request running")
	}
}

func TestClientCloseCancelsActiveRequest(t *testing.T) {
	lifetime, cancel := context.WithCancel(context.Background())
	started := make(chan context.Context, 1)
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	c := &Client{ctx: lifetime, cancel: cancel, headers: make(http.Header), requestURL: url.URL{Scheme: "https", Host: "example.invalid"}, options: normalizedOptions{mode: modePacketUp}, transport: memoryRoundTripper(func(r *http.Request) (*http.Response, error) {
		started <- r.Context()
		httptrace.ContextClientTrace(r.Context()).GotConn(httptrace.GotConnInfo{Conn: left})
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	conn, err := c.DialContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	requestContext := <-started
	c.Close()
	select {
	case <-requestContext.Done():
	case <-time.After(time.Second):
		t.Fatal("transport close left active request running")
	}
}

func TestPacketUpConnectionCloseInterruptsBlockedWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := make(chan struct{})
	c := &Client{headers: make(http.Header), requestURL: url.URL{Scheme: "https", Host: "example.invalid"}, options: normalizedOptions{scMaxEachPostBytes: rangeOption{from: 1000000, to: 1000000}, uplinkHTTPMethod: "POST"}, transport: memoryRoundTripper(func(r *http.Request) (*http.Response, error) {
		close(started)
		<-r.Context().Done()
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, r.Context().Err()
	})}
	writer := newPacketUpWriter(ctx, c, "test")
	conn := &clientConn{cancel: cancel, writer: writer, reader: &waitReadCloser{wait: make(chan struct{})}}
	go func() { writer.Write(make([]byte, 4096)); close(done) }()
	<-started
	closed := make(chan struct{})
	go func() { conn.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("close deadlocked behind upload mutex")
	}
	<-done
	if cap(writer.buffer) != 0 {
		t.Fatal("closed upload retained buffer")
	}
}

func TestPacketUpWriterChunkIntegrity(t *testing.T) {
	var received []byte
	c := &Client{headers: make(http.Header), requestURL: url.URL{Scheme: "https", Host: "example.invalid"}, options: normalizedOptions{scMaxEachPostBytes: rangeOption{from: 32768, to: 32768}, uplinkHTTPMethod: "POST"}, transport: memoryRoundTripper(func(r *http.Request) (*http.Response, error) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		r.Body.Close()
		received = append(received, data...)
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	})}
	writer := newPacketUpWriter(context.Background(), c, "test")
	payload := make([]byte, 100001)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	n, err := writer.Write(payload)
	if err != nil || n != len(payload) {
		t.Fatalf("write: %d, %v", n, err)
	}
	if len(received) != len(payload) {
		t.Fatalf("received %d bytes, want %d", len(received), len(payload))
	}
	for i := range payload {
		if received[i] != payload[i] {
			t.Fatalf("payload differs at %d", i)
		}
	}
	if cap(writer.buffer) != 0 {
		t.Fatal("upload retained completed chunk")
	}
}

var benchmarkPacketWriter *packetUpWriter

func BenchmarkIdlePacketUpWriter(b *testing.B) {
	c := &Client{options: normalizedOptions{scMaxEachPostBytes: rangeOption{from: 1000000, to: 1000000}}}
	b.ReportAllocs()
	for b.Loop() {
		benchmarkPacketWriter = newPacketUpWriter(context.Background(), c, "test")
	}
}
