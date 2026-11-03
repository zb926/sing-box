package http2transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConcurrentLargeResponsesAndCancellation(t *testing.T) {
	payload := bytes.Repeat([]byte("aloha-http2-stream"), 1<<16)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/wait" {
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		w.Write(payload)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	transport, err := New()
	if err != nil {
		t.Fatal(err)
	}
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var group sync.WaitGroup
	for i := 0; i < 8; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			request, _ := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
			response, err := transport.RoundTrip(request)
			if err != nil {
				t.Error(err)
				return
			}
			defer response.Body.Close()
			data, err := io.ReadAll(response.Body)
			if err != nil || response.ProtoMajor != 2 || !bytes.Equal(data, payload) {
				t.Errorf("corrupt/incomplete response: protocol=%s bytes=%d err=%v", response.Proto, len(data), err)
			}
		}()
	}
	group.Wait()
	requestCtx, requestCancel := context.WithCancel(ctx)
	request, _ := http.NewRequestWithContext(requestCtx, "GET", server.URL+"/wait", nil)
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	requestCancel()
	_, err = response.Body.Read(make([]byte, 1))
	response.Body.Close()
	if err == nil {
		t.Fatal("cancellation left response open")
	}
}

func TestLowMemoryBackpressureBoundsUnreadResponse(t *testing.T) {
	if !lowMemory {
		t.Skip("low-memory receive budget")
	}
	var written atomic.Int64
	finished := make(chan struct{})
	payload := make([]byte, 32<<10)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		for i := 0; i < 256; i++ {
			n, err := w.Write(payload)
			written.Add(int64(n))
			if err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	transport, err := New()
	if err != nil {
		t.Fatal(err)
	}
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	select {
	case <-finished:
		t.Fatal("slow consumer buffered the complete 8 MiB response")
	case <-time.After(100 * time.Millisecond):
	}
	if n := written.Load(); n > 1<<20 {
		t.Fatalf("unread stream accepted %d bytes, budget 512 KiB", n)
	}
	n, err := io.Copy(io.Discard, response.Body)
	if err != nil || n != 8<<20 {
		t.Fatalf("flow-control stalled/corrupted stream: bytes=%d err=%v", n, err)
	}
	<-finished
}
