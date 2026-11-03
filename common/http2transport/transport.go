package http2transport

import (
	"net/http"

	"golang.org/x/net/http2"
)

// New creates a standalone HTTP/2 transport. The low-memory profile bounds
// unread response data through flow control rather than allocating one window
// per stream up to the upstream 4 MiB default.
func New() (*http2.Transport, error) {
	if !lowMemory {
		return &http2.Transport{}, nil
	}
	transport, err := http2.ConfigureTransports(&http.Transport{
		HTTP2: &http.HTTP2Config{
			MaxReceiveBufferPerConnection: 2 << 20,
			MaxReceiveBufferPerStream:     512 << 10,
		},
		MaxResponseHeaderBytes: 64 << 10,
	})
	if err != nil {
		return nil, err
	}
	// ConfigureTransports normally expects HTTP/1 to establish connections.
	// Our transports dial TLS themselves, so restore the dialing pool before
	// the first request initializes it.
	transport.ConnPool = nil
	return transport, nil
}
