package v2rayxhttp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"math/big"
	mRand "math/rand"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	sHTTP "github.com/sagernet/sing/protocol/http"

	"golang.org/x/net/http2"
)

const (
	modeAuto      = "auto"
	modePacketUp  = "packet-up"
	modeStreamUp  = "stream-up"
	modeStreamOne = "stream-one"

	placementAuto          = "auto"
	placementBody          = "body"
	placementCookie        = "cookie"
	placementHeader        = "header"
	placementPath          = "path"
	placementQuery         = "query"
	placementQueryInHeader = "queryInHeader"

	paddingRepeatX  = "repeat-x"
	paddingTokenish = "tokenish"
)

var _ adapter.V2RayClientTransport = (*Client)(nil)

type Client struct {
	dialer     N.Dialer
	serverAddr M.Socksaddr
	transport  http.RoundTripper
	requestURL url.URL
	host       string
	headers    http.Header
	options    normalizedOptions
	isReality  bool
}

type normalizedOptions struct {
	mode                 string
	xPaddingBytes        rangeOption
	xPaddingObfsMode     bool
	xPaddingKey          string
	xPaddingHeader       string
	xPaddingPlacement    string
	xPaddingMethod       string
	uplinkHTTPMethod     string
	sessionPlacement     string
	sessionKey           string
	seqPlacement         string
	seqKey               string
	uplinkDataPlacement  string
	uplinkDataKey        string
	uplinkChunkSize      rangeOption
	noGRPCHeader         bool
	noSSEHeader          bool
	scMaxEachPostBytes   rangeOption
	scMinPostsIntervalMs rangeOption
	scMaxBufferedPosts   int64
}

type rangeOption struct {
	from int32
	to   int32
}

func NewClient(ctx context.Context, dialer N.Dialer, serverAddr M.Socksaddr, options option.V2RayXHTTPOptions, tlsConfig tls.Config) (*Client, error) {
	if options.DownloadSettings != nil || options.XrayDownloadSettings != nil {
		return nil, E.New("xhttp: download_settings is not supported by sing-box transport options")
	}
	for key := range options.Headers {
		if strings.EqualFold(key, "host") {
			return nil, E.New(`xhttp: "headers" can't contain "host"; use "host" instead`)
		}
	}
	isReality := false
	if tlsConfig != nil {
		_, isReality = tlsConfig.(*tls.RealityClientConfig)
		if len(tlsConfig.NextProtos()) == 0 {
			tlsConfig.SetNextProtos([]string{http2.NextProtoTLS})
		}
	}
	normalized, err := normalizeOptions(options, isReality)
	if err != nil {
		return nil, err
	}
	var transport http.RoundTripper
	if tlsConfig == nil {
		transport = &http.Transport{
			DialContext: func(ctx context.Context, network string, addr string) (net.Conn, error) {
				return dialer.DialContext(ctx, network, serverAddr)
			},
			DisableKeepAlives: true,
		}
	} else {
		tlsDialer := tls.NewDialer(dialer, tlsConfig)
		transport = &http2.Transport{
			DialTLSContext: func(ctx context.Context, network string, addr string, cfg *tls.STDConfig) (net.Conn, error) {
				return tlsDialer.DialTLSContext(ctx, serverAddr)
			},
			IdleConnTimeout: 30 * time.Second,
			ReadIdleTimeout: 30 * time.Second,
		}
	}
	var requestURL url.URL
	if tlsConfig == nil {
		requestURL.Scheme = "http"
	} else {
		requestURL.Scheme = "https"
	}
	requestURL.Host = serverAddr.String()
	err = sHTTP.URLSetPath(&requestURL, normalizePath(options.Path))
	if err != nil {
		return nil, E.Cause(err, "parse path")
	}
	if !strings.HasPrefix(requestURL.Path, "/") {
		requestURL.Path = "/" + requestURL.Path
	}
	host := options.Host
	if host == "" && tlsConfig != nil && tlsConfig.ServerName() != "" {
		host = tlsConfig.ServerName()
	}
	if host == "" {
		host = serverAddr.AddrString()
	}
	return &Client{
		dialer:     dialer,
		serverAddr: serverAddr,
		transport:  transport,
		requestURL: requestURL,
		host:       host,
		headers:    options.Headers.Build(),
		options:    normalized,
		isReality:  isReality,
	}, nil
}

func (c *Client) DialContext(ctx context.Context) (net.Conn, error) {
	mode := c.options.mode
	sessionID := ""
	if mode != modeStreamOne {
		sessionID = randomSessionID()
	}
	reader, writer := io.Pipe()
	conn := &clientConn{
		writer: writer,
		reader: &waitReadCloser{wait: make(chan struct{})},
	}
	if mode == modeStreamOne {
		err := c.openStream(ctx, c.requestURL, sessionID, reader, false, conn.reader, conn)
		if err != nil {
			return nil, err
		}
		return conn, nil
	}
	err := c.openStream(ctx, c.requestURL, sessionID, nil, false, conn.reader, conn)
	if err != nil {
		return nil, err
	}
	if mode == modeStreamUp {
		uploadReader, uploadWriter := io.Pipe()
		conn.writer = uploadWriter
		go func() {
			err := c.openStream(ctx, c.requestURL, sessionID, uploadReader, true, &waitReadCloser{wait: make(chan struct{})}, nil)
			if err != nil {
				uploadReader.CloseWithError(err)
			}
		}()
		return conn, nil
	}
	packetWriter := newPacketUpWriter(ctx, c, sessionID)
	conn.writer = packetWriter
	return conn, nil
}

func (c *Client) Close() error {
	switch transport := c.transport.(type) {
	case *http2.Transport:
		transport.CloseIdleConnections()
	case *http.Transport:
		transport.CloseIdleConnections()
	}
	return nil
}

func (c *Client) openStream(ctx context.Context, requestURL url.URL, sessionID string, body io.Reader, uploadOnly bool, responseReader *waitReadCloser, conn *clientConn) error {
	method := http.MethodGet
	if body != nil {
		method = c.options.uplinkHTTPMethod
	}
	request := &http.Request{
		Method: method,
		Body:   io.NopCloser(body),
		URL:    cloneURL(&requestURL),
		Header: c.headers.Clone(),
		Host:   c.host,
	}
	if body == nil {
		request.Body = nil
	}
	c.fillStreamRequest(request, sessionID)
	gotConn := make(chan struct{})
	var gotConnOnce sync.Once
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if conn != nil {
				conn.remoteAddr = info.Conn.RemoteAddr()
				conn.localAddr = info.Conn.LocalAddr()
			}
			gotConnOnce.Do(func() { close(gotConn) })
		},
	}
	request = request.WithContext(httptrace.WithClientTrace(context.WithoutCancel(ctx), trace))
	go func() {
		response, err := c.transport.RoundTrip(request)
		gotConnOnce.Do(func() { close(gotConn) })
		if err != nil {
			if !uploadOnly {
				responseReader.CloseWithError(err)
			}
			return
		}
		if response.StatusCode != http.StatusOK || uploadOnly {
			io.Copy(io.Discard, response.Body)
			response.Body.Close()
			if !uploadOnly && response.StatusCode != http.StatusOK {
				responseReader.CloseWithError(E.New("xhttp: unexpected status: ", response.Status))
			}
			return
		}
		responseReader.Set(response.Body)
	}()
	<-gotConn
	return nil
}

func (c *Client) postPacket(ctx context.Context, requestURL url.URL, sessionID string, seq string, payload []byte) error {
	body, header := c.buildPacketPayload(payload)
	request := &http.Request{
		Method: c.options.uplinkHTTPMethod,
		Body:   body,
		URL:    cloneURL(&requestURL),
		Header: header,
		Host:   c.host,
	}
	c.applyPadding(request)
	c.applyMeta(request, sessionID, seq)
	request = request.WithContext(context.WithoutCancel(ctx))
	response, err := c.transport.RoundTrip(request)
	if err != nil {
		return err
	}
	io.Copy(io.Discard, response.Body)
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return E.New("xhttp: unexpected status: ", response.Status)
	}
	return nil
}

func (c *Client) fillStreamRequest(request *http.Request, sessionID string) {
	request.Header = c.headers.Clone()
	c.applyPadding(request)
	c.applyMeta(request, sessionID, "")
	if request.Body != nil && !c.options.noGRPCHeader {
		request.Header.Set("Content-Type", "application/grpc")
	}
	if request.Body == nil && !c.options.noSSEHeader {
		request.Header.Set("Accept", "text/event-stream")
	}
}

func (c *Client) buildPacketPayload(payload []byte) (io.ReadCloser, http.Header) {
	header := c.headers.Clone()
	switch c.options.uplinkDataPlacement {
	case placementHeader:
		encoded := base64.RawURLEncoding.EncodeToString(payload)
		key := c.options.uplinkDataKey
		for i := 0; len(encoded) > 0; i++ {
			chunkSize := minInt(int(c.options.uplinkChunkSize.rand()), len(encoded))
			header.Set(fmt.Sprintf("%s-%d", key, i), encoded[:chunkSize])
			encoded = encoded[chunkSize:]
		}
		return nil, header
	case placementCookie:
		encoded := base64.RawURLEncoding.EncodeToString(payload)
		key := c.options.uplinkDataKey
		for i := 0; len(encoded) > 0; i++ {
			chunkSize := minInt(int(c.options.uplinkChunkSize.rand()), len(encoded))
			header.Add("Cookie", (&http.Cookie{Name: fmt.Sprintf("%s_%d", key, i), Value: encoded[:chunkSize]}).String())
			encoded = encoded[chunkSize:]
		}
		return nil, header
	default:
		return io.NopCloser(bytes.NewReader(payload)), header
	}
}

func (c *Client) applyPadding(request *http.Request) {
	length := int(c.options.xPaddingBytes.rand())
	if length <= 0 {
		return
	}
	placement := c.options.xPaddingPlacement
	key := c.options.xPaddingKey
	headerName := c.options.xPaddingHeader
	rawURL := request.URL.String()
	if !c.options.xPaddingObfsMode {
		placement = placementQueryInHeader
		key = "x_padding"
		headerName = "Referer"
	}
	value := paddingValue(c.options.xPaddingMethod, length)
	switch placement {
	case placementCookie:
		request.AddCookie(&http.Cookie{Name: key, Value: value})
	case placementHeader:
		request.Header.Set(headerName, value)
	case placementQuery:
		query := request.URL.Query()
		query.Set(key, value)
		request.URL.RawQuery = query.Encode()
	case placementQueryInHeader:
		paddingURL, _ := url.Parse(rawURL)
		query := paddingURL.Query()
		query.Set(key, value)
		paddingURL.RawQuery = query.Encode()
		request.Header.Set(headerName, paddingURL.String())
	}
}

func (c *Client) applyMeta(request *http.Request, sessionID string, seq string) {
	if sessionID != "" {
		c.applyMetaValue(request, c.options.sessionPlacement, c.options.sessionKey, sessionID)
	}
	if seq != "" {
		c.applyMetaValue(request, c.options.seqPlacement, c.options.seqKey, seq)
	}
}

func (c *Client) applyMetaValue(request *http.Request, placement string, key string, value string) {
	switch placement {
	case placementPath:
		request.URL.Path = appendToPath(request.URL.Path, value)
	case placementQuery:
		query := request.URL.Query()
		query.Set(key, value)
		request.URL.RawQuery = query.Encode()
	case placementHeader:
		request.Header.Set(key, value)
	case placementCookie:
		request.AddCookie(&http.Cookie{Name: key, Value: value})
	}
}

func normalizeOptions(options option.V2RayXHTTPOptions, isReality bool) (normalizedOptions, error) {
	mode := options.Mode
	switch mode {
	case "", modeAuto:
		mode = modePacketUp
		if isReality {
			mode = modeStreamOne
			if options.DownloadSettings != nil || options.XrayDownloadSettings != nil {
				mode = modeStreamUp
			}
		}
	case modePacketUp, modeStreamUp, modeStreamOne:
	default:
		return normalizedOptions{}, E.New("xhttp: unsupported mode: ", mode)
	}
	uplinkHTTPMethod := strings.ToUpper(options.UplinkHTTPMethod)
	if uplinkHTTPMethod == "" {
		uplinkHTTPMethod = http.MethodPost
	}
	if uplinkHTTPMethod == http.MethodGet && mode != modePacketUp {
		return normalizedOptions{}, E.New("xhttp: uplink_http_method GET is only supported in packet-up mode")
	}
	switch uplinkHTTPMethod {
	case http.MethodGet, http.MethodPost, http.MethodPut:
	default:
		return normalizedOptions{}, E.New("xhttp: unsupported uplink HTTP method: ", uplinkHTTPMethod)
	}
	uplinkDataPlacement := options.UplinkDataPlacement
	switch uplinkDataPlacement {
	case "":
		uplinkDataPlacement = placementBody
	case placementAuto:
		uplinkDataPlacement = placementBody
	case placementBody:
	case placementCookie, placementHeader:
		if mode != modePacketUp {
			return normalizedOptions{}, E.New("xhttp: uplink_data_placement ", uplinkDataPlacement, " is only supported in packet-up mode")
		}
	default:
		return normalizedOptions{}, E.New("xhttp: unsupported uplink_data_placement: ", uplinkDataPlacement)
	}
	sessionPlacement, sessionKey, err := normalizeMetaPlacement(options.SessionPlacement, options.SessionKey, true)
	if err != nil {
		return normalizedOptions{}, E.Cause(err, "session placement")
	}
	seqPlacement, seqKey, err := normalizeMetaPlacement(options.SeqPlacement, options.SeqKey, false)
	if err != nil {
		return normalizedOptions{}, E.Cause(err, "seq placement")
	}
	xPaddingPlacement := options.XPaddingPlacement
	switch xPaddingPlacement {
	case "":
		xPaddingPlacement = placementQueryInHeader
	case placementCookie, placementHeader, placementQuery, placementQueryInHeader:
	default:
		return normalizedOptions{}, E.New("xhttp: unsupported x_padding_placement: ", xPaddingPlacement)
	}
	xPaddingMethod := options.XPaddingMethod
	switch xPaddingMethod {
	case "":
		xPaddingMethod = paddingRepeatX
	case paddingRepeatX, paddingTokenish:
	default:
		return normalizedOptions{}, E.New("xhttp: unsupported x_padding_method: ", xPaddingMethod)
	}
	xPaddingKey := options.XPaddingKey
	if xPaddingKey == "" {
		xPaddingKey = "x_padding"
	}
	xPaddingHeader := options.XPaddingHeader
	if xPaddingHeader == "" {
		xPaddingHeader = "X-Padding"
	}
	uplinkDataKey := options.UplinkDataKey
	if uplinkDataKey == "" && uplinkDataPlacement != placementBody {
		switch uplinkDataPlacement {
		case placementCookie:
			uplinkDataKey = "x_data"
		default:
			uplinkDataKey = "X-Data"
		}
	}
	scMaxEachPostBytes := toRange(options.ScMaxEachPostBytes, 1000000, 1000000)
	scMinPostsIntervalMs := toRange(options.ScMinPostsIntervalMs, 30, 30)
	xPaddingBytes := toRange(options.XPaddingBytes, 100, 100)
	if options.XPaddingBytes != (option.V2RayXHTTPRangeOptions{}) && (xPaddingBytes.from <= 0 || xPaddingBytes.to <= 0) {
		return normalizedOptions{}, E.New("xhttp: x_padding_bytes cannot be disabled")
	}
	uplinkChunkSize := toRange(options.UplinkChunkSize, scMaxEachPostBytes.from, scMaxEachPostBytes.to)
	if uplinkDataPlacement == placementCookie && options.UplinkChunkSize == (option.V2RayXHTTPRangeOptions{}) {
		uplinkChunkSize = rangeOption{from: 2 * 1024, to: 3 * 1024}
	} else if uplinkDataPlacement == placementHeader && options.UplinkChunkSize == (option.V2RayXHTTPRangeOptions{}) {
		uplinkChunkSize = rangeOption{from: 3 * 1000, to: 4 * 1000}
	}
	if uplinkChunkSize.from < 64 {
		uplinkChunkSize.from = 64
	}
	if uplinkChunkSize.to < uplinkChunkSize.from {
		uplinkChunkSize.to = uplinkChunkSize.from
	}
	return normalizedOptions{
		mode:                 mode,
		xPaddingBytes:        xPaddingBytes,
		xPaddingObfsMode:     options.XPaddingObfsMode,
		xPaddingKey:          xPaddingKey,
		xPaddingHeader:       xPaddingHeader,
		xPaddingPlacement:    xPaddingPlacement,
		xPaddingMethod:       xPaddingMethod,
		uplinkHTTPMethod:     uplinkHTTPMethod,
		sessionPlacement:     sessionPlacement,
		sessionKey:           sessionKey,
		seqPlacement:         seqPlacement,
		seqKey:               seqKey,
		uplinkDataPlacement:  uplinkDataPlacement,
		uplinkDataKey:        uplinkDataKey,
		uplinkChunkSize:      uplinkChunkSize,
		noGRPCHeader:         options.NoGRPCHeader,
		noSSEHeader:          options.NoSSEHeader,
		scMaxEachPostBytes:   scMaxEachPostBytes,
		scMinPostsIntervalMs: scMinPostsIntervalMs,
		scMaxBufferedPosts:   options.ScMaxBufferedPosts,
	}, nil
}

func normalizeMetaPlacement(placement string, key string, session bool) (string, string, error) {
	switch placement {
	case "":
		placement = placementPath
	case placementPath, placementCookie, placementHeader, placementQuery:
	default:
		return "", "", E.New("unsupported placement: ", placement)
	}
	if placement != placementPath && key == "" {
		if session {
			if placement == placementHeader {
				key = "X-Session"
			} else {
				key = "x_session"
			}
		} else {
			if placement == placementHeader {
				key = "X-Seq"
			} else {
				key = "x_seq"
			}
		}
	}
	return placement, key, nil
}

func normalizePath(path string) string {
	pathAndQuery := strings.SplitN(path, "?", 2)
	normalizedPath := pathAndQuery[0]
	if normalizedPath == "" || normalizedPath[0] != '/' {
		normalizedPath = "/" + normalizedPath
	}
	if normalizedPath[len(normalizedPath)-1] != '/' {
		normalizedPath += "/"
	}
	if len(pathAndQuery) > 1 {
		return normalizedPath + "?" + pathAndQuery[1]
	}
	return normalizedPath
}

func appendToPath(path string, value string) string {
	if strings.HasSuffix(path, "/") {
		return path + value
	}
	return path + "/" + value
}

func toRange(value option.V2RayXHTTPRangeOptions, defaultFrom int32, defaultTo int32) rangeOption {
	if value.To == 0 {
		return rangeOption{from: defaultFrom, to: defaultTo}
	}
	if value.From == 0 {
		value.From = value.To
	}
	if value.To < value.From {
		value.To = value.From
	}
	return rangeOption{from: value.From, to: value.To}
}

func (r rangeOption) rand() int32 {
	if r.to <= r.from {
		return r.from
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(r.to-r.from+1)))
	if err != nil {
		return r.from + int32(mRand.Intn(int(r.to-r.from+1)))
	}
	return r.from + int32(n.Int64())
}

func paddingValue(method string, length int) string {
	switch method {
	case paddingTokenish:
		const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
		var builder strings.Builder
		builder.Grow(length)
		for i := 0; i < length; i++ {
			builder.WriteByte(alphabet[int(rangeOption{from: 0, to: int32(len(alphabet) - 1)}.rand())])
		}
		return builder.String()
	default:
		return strings.Repeat("X", length)
	}
}

func randomSessionID() string {
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	data[6] = (data[6] & 0x0f) | 0x40
	data[8] = (data[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", data[0:4], data[4:6], data[6:8], data[8:10], data[10:16])
}

func cloneURL(u *url.URL) *url.URL {
	cloned := *u
	return &cloned
}

func minInt(a int, b int) int {
	if a < b {
		return a
	}
	return b
}

type packetUpWriter struct {
	ctx       context.Context
	client    *Client
	sessionID string
	buffer    []byte
	seq       int64
	lastWrite time.Time
	mu        sync.Mutex
	closed    atomic.Bool
}

func newPacketUpWriter(ctx context.Context, client *Client, sessionID string) *packetUpWriter {
	return &packetUpWriter{
		ctx:       ctx,
		client:    client,
		sessionID: sessionID,
		buffer:    make([]byte, 0, client.options.scMaxEachPostBytes.to),
	}
}

func (w *packetUpWriter) Write(p []byte) (int, error) {
	if w.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	written := len(p)
	maxUploadSize := int(w.client.options.scMaxEachPostBytes.rand())
	for len(p) > 0 {
		space := maxUploadSize - len(w.buffer)
		if space <= 0 {
			if err := w.flushLocked(); err != nil {
				return written - len(p), err
			}
			maxUploadSize = int(w.client.options.scMaxEachPostBytes.rand())
			space = maxUploadSize
		}
		n := minInt(space, len(p))
		w.buffer = append(w.buffer, p[:n]...)
		p = p[n:]
		if len(w.buffer) >= maxUploadSize {
			if err := w.flushLocked(); err != nil {
				return written - len(p), err
			}
			maxUploadSize = int(w.client.options.scMaxEachPostBytes.rand())
		}
	}
	if err := w.flushLocked(); err != nil {
		return 0, err
	}
	return written, nil
}

func (w *packetUpWriter) Close() error {
	if w.closed.Swap(true) {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushLocked()
}

func (w *packetUpWriter) flushLocked() error {
	if len(w.buffer) == 0 {
		return nil
	}
	minInterval := w.client.options.scMinPostsIntervalMs
	if minInterval.from > 0 {
		sleepFor := time.Duration(minInterval.rand())*time.Millisecond - time.Since(w.lastWrite)
		if sleepFor > 0 {
			time.Sleep(sleepFor)
		}
	}
	payload := append([]byte(nil), w.buffer...)
	w.buffer = w.buffer[:0]
	seq := strconv.FormatInt(w.seq, 10)
	w.seq++
	w.lastWrite = time.Now()
	return w.client.postPacket(w.ctx, w.client.requestURL, w.sessionID, seq, payload)
}

type clientConn struct {
	writer     io.WriteCloser
	reader     *waitReadCloser
	remoteAddr net.Addr
	localAddr  net.Addr
}

func (c *clientConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (c *clientConn) Write(p []byte) (int, error) {
	return c.writer.Write(p)
}

func (c *clientConn) Close() error {
	err := c.writer.Close()
	err2 := c.reader.Close()
	if err != nil {
		return err
	}
	return err2
}

func (c *clientConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *clientConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *clientConn) SetDeadline(t time.Time) error {
	return nil
}

func (c *clientConn) SetReadDeadline(t time.Time) error {
	return nil
}

func (c *clientConn) SetWriteDeadline(t time.Time) error {
	return nil
}

type waitReadCloser struct {
	wait chan struct{}
	once sync.Once
	body io.ReadCloser
	err  error
}

func (r *waitReadCloser) Set(body io.ReadCloser) {
	r.body = body
	r.once.Do(func() { close(r.wait) })
}

func (r *waitReadCloser) CloseWithError(err error) {
	r.err = err
	r.once.Do(func() { close(r.wait) })
}

func (r *waitReadCloser) Read(p []byte) (int, error) {
	if r.body == nil && r.err == nil {
		<-r.wait
	}
	if r.err != nil {
		return 0, r.err
	}
	if r.body == nil {
		return 0, io.ErrClosedPipe
	}
	return r.body.Read(p)
}

func (r *waitReadCloser) Close() error {
	if r.body != nil {
		return r.body.Close()
	}
	select {
	case <-r.wait:
	default:
		r.err = io.ErrClosedPipe
		r.once.Do(func() { close(r.wait) })
	}
	return nil
}
