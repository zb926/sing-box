package option

import (
	C "github.com/sagernet/sing-box/constant"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badjson"
	"github.com/sagernet/sing/common/json/badoption"
)

type _V2RayTransportOptions struct {
	Type               string                  `json:"type"`
	HTTPOptions        V2RayHTTPOptions        `json:"-"`
	WebsocketOptions   V2RayWebsocketOptions   `json:"-"`
	QUICOptions        V2RayQUICOptions        `json:"-"`
	GRPCOptions        V2RayGRPCOptions        `json:"-"`
	HTTPUpgradeOptions V2RayHTTPUpgradeOptions `json:"-"`
	XHTTPOptions       V2RayXHTTPOptions       `json:"-"`
}

type V2RayTransportOptions _V2RayTransportOptions

func (o V2RayTransportOptions) MarshalJSON() ([]byte, error) {
	var v any
	switch o.Type {
	case C.V2RayTransportTypeHTTP:
		v = o.HTTPOptions
	case C.V2RayTransportTypeWebsocket:
		v = o.WebsocketOptions
	case C.V2RayTransportTypeQUIC:
		v = o.QUICOptions
	case C.V2RayTransportTypeGRPC:
		v = o.GRPCOptions
	case C.V2RayTransportTypeHTTPUpgrade:
		v = o.HTTPUpgradeOptions
	case C.V2RayTransportTypeXHTTP, C.V2RayTransportTypeSplitHTTP:
		v = o.XHTTPOptions
	case "":
		return nil, E.New("missing transport type")
	default:
		return nil, E.New("unknown transport type: " + o.Type)
	}
	return badjson.MarshallObjects((_V2RayTransportOptions)(o), v)
}

func (o *V2RayTransportOptions) UnmarshalJSON(bytes []byte) error {
	err := json.Unmarshal(bytes, (*_V2RayTransportOptions)(o))
	if err != nil {
		return err
	}
	var v any
	switch o.Type {
	case C.V2RayTransportTypeHTTP:
		v = &o.HTTPOptions
	case C.V2RayTransportTypeWebsocket:
		v = &o.WebsocketOptions
	case C.V2RayTransportTypeQUIC:
		v = &o.QUICOptions
	case C.V2RayTransportTypeGRPC:
		v = &o.GRPCOptions
	case C.V2RayTransportTypeHTTPUpgrade:
		v = &o.HTTPUpgradeOptions
	case C.V2RayTransportTypeXHTTP, C.V2RayTransportTypeSplitHTTP:
		v = &o.XHTTPOptions
	default:
		return E.New("unknown transport type: " + o.Type)
	}
	err = badjson.UnmarshallExcluded(bytes, (*_V2RayTransportOptions)(o), v)
	if err != nil {
		return err
	}
	return nil
}

type V2RayHTTPOptions struct {
	Host        badoption.Listable[string] `json:"host,omitempty"`
	Path        string                     `json:"path,omitempty"`
	Method      string                     `json:"method,omitempty"`
	Headers     badoption.HTTPHeader       `json:"headers,omitempty"`
	IdleTimeout badoption.Duration         `json:"idle_timeout,omitempty"`
	PingTimeout badoption.Duration         `json:"ping_timeout,omitempty"`
}

type V2RayWebsocketOptions struct {
	Path                string               `json:"path,omitempty"`
	Headers             badoption.HTTPHeader `json:"headers,omitempty"`
	MaxEarlyData        uint32               `json:"max_early_data,omitempty"`
	EarlyDataHeaderName string               `json:"early_data_header_name,omitempty"`
}

type V2RayQUICOptions struct{}

type V2RayGRPCOptions struct {
	ServiceName         string             `json:"service_name,omitempty"`
	IdleTimeout         badoption.Duration `json:"idle_timeout,omitempty"`
	PingTimeout         badoption.Duration `json:"ping_timeout,omitempty"`
	PermitWithoutStream bool               `json:"permit_without_stream,omitempty"`
	ForceLite           bool               `json:"-"` // for test
}

type V2RayHTTPUpgradeOptions struct {
	Host    string               `json:"host,omitempty"`
	Path    string               `json:"path,omitempty"`
	Headers badoption.HTTPHeader `json:"headers,omitempty"`
}

type V2RayXHTTPOptions struct {
	Host                 string                 `json:"host,omitempty"`
	Path                 string                 `json:"path,omitempty"`
	Mode                 string                 `json:"mode,omitempty"`
	Headers              badoption.HTTPHeader   `json:"headers,omitempty"`
	XPaddingBytes        V2RayXHTTPRangeOptions `json:"x_padding_bytes,omitempty"`
	XPaddingObfsMode     bool                   `json:"x_padding_obfs_mode,omitempty"`
	XPaddingKey          string                 `json:"x_padding_key,omitempty"`
	XPaddingHeader       string                 `json:"x_padding_header,omitempty"`
	XPaddingPlacement    string                 `json:"x_padding_placement,omitempty"`
	XPaddingMethod       string                 `json:"x_padding_method,omitempty"`
	UplinkHTTPMethod     string                 `json:"uplink_http_method,omitempty"`
	SessionPlacement     string                 `json:"session_placement,omitempty"`
	SessionKey           string                 `json:"session_key,omitempty"`
	SeqPlacement         string                 `json:"seq_placement,omitempty"`
	SeqKey               string                 `json:"seq_key,omitempty"`
	UplinkDataPlacement  string                 `json:"uplink_data_placement,omitempty"`
	UplinkDataKey        string                 `json:"uplink_data_key,omitempty"`
	UplinkChunkSize      V2RayXHTTPRangeOptions `json:"uplink_chunk_size,omitempty"`
	NoGRPCHeader         bool                   `json:"no_grpc_header,omitempty"`
	NoSSEHeader          bool                   `json:"no_sse_header,omitempty"`
	ScMaxEachPostBytes   V2RayXHTTPRangeOptions `json:"sc_max_each_post_bytes,omitempty"`
	ScMinPostsIntervalMs V2RayXHTTPRangeOptions `json:"sc_min_posts_interval_ms,omitempty"`
	ScMaxBufferedPosts   int64                  `json:"sc_max_buffered_posts,omitempty"`
	ScStreamUpServerSecs V2RayXHTTPRangeOptions `json:"sc_stream_up_server_secs,omitempty"`
	ServerMaxHeaderBytes int32                  `json:"server_max_header_bytes,omitempty"`
	Xmux                 V2RayXHTTPXmuxOptions  `json:"xmux,omitempty"`
	DownloadSettings     map[string]any         `json:"download_settings,omitempty"`
	XrayDownloadSettings map[string]any         `json:"downloadSettings,omitempty"`
}

func (o *V2RayXHTTPOptions) UnmarshalJSON(bytes []byte) error {
	type Alias V2RayXHTTPOptions
	if err := json.Unmarshal(bytes, (*Alias)(o)); err != nil {
		return err
	}
	var xrayAlias struct {
		XPaddingBytes        V2RayXHTTPRangeOptions `json:"xPaddingBytes,omitempty"`
		XPaddingObfsMode     *bool                  `json:"xPaddingObfsMode,omitempty"`
		XPaddingKey          string                 `json:"xPaddingKey,omitempty"`
		XPaddingHeader       string                 `json:"xPaddingHeader,omitempty"`
		XPaddingPlacement    string                 `json:"xPaddingPlacement,omitempty"`
		XPaddingMethod       string                 `json:"xPaddingMethod,omitempty"`
		UplinkHTTPMethod     string                 `json:"uplinkHTTPMethod,omitempty"`
		SessionPlacement     string                 `json:"sessionPlacement,omitempty"`
		SessionKey           string                 `json:"sessionKey,omitempty"`
		SeqPlacement         string                 `json:"seqPlacement,omitempty"`
		SeqKey               string                 `json:"seqKey,omitempty"`
		UplinkDataPlacement  string                 `json:"uplinkDataPlacement,omitempty"`
		UplinkDataKey        string                 `json:"uplinkDataKey,omitempty"`
		UplinkChunkSize      V2RayXHTTPRangeOptions `json:"uplinkChunkSize,omitempty"`
		NoGRPCHeader         *bool                  `json:"noGRPCHeader,omitempty"`
		NoSSEHeader          *bool                  `json:"noSSEHeader,omitempty"`
		ScMaxEachPostBytes   V2RayXHTTPRangeOptions `json:"scMaxEachPostBytes,omitempty"`
		ScMinPostsIntervalMs V2RayXHTTPRangeOptions `json:"scMinPostsIntervalMs,omitempty"`
		ScMaxBufferedPosts   int64                  `json:"scMaxBufferedPosts,omitempty"`
		ScStreamUpServerSecs V2RayXHTTPRangeOptions `json:"scStreamUpServerSecs,omitempty"`
		ServerMaxHeaderBytes int32                  `json:"serverMaxHeaderBytes,omitempty"`
	}
	if err := json.Unmarshal(bytes, &xrayAlias); err != nil {
		return err
	}
	if xrayAlias.XPaddingBytes != (V2RayXHTTPRangeOptions{}) {
		o.XPaddingBytes = xrayAlias.XPaddingBytes
	}
	if xrayAlias.XPaddingObfsMode != nil {
		o.XPaddingObfsMode = *xrayAlias.XPaddingObfsMode
	}
	if xrayAlias.XPaddingKey != "" {
		o.XPaddingKey = xrayAlias.XPaddingKey
	}
	if xrayAlias.XPaddingHeader != "" {
		o.XPaddingHeader = xrayAlias.XPaddingHeader
	}
	if xrayAlias.XPaddingPlacement != "" {
		o.XPaddingPlacement = xrayAlias.XPaddingPlacement
	}
	if xrayAlias.XPaddingMethod != "" {
		o.XPaddingMethod = xrayAlias.XPaddingMethod
	}
	if xrayAlias.NoGRPCHeader != nil {
		o.NoGRPCHeader = *xrayAlias.NoGRPCHeader
	}
	if xrayAlias.NoSSEHeader != nil {
		o.NoSSEHeader = *xrayAlias.NoSSEHeader
	}
	if xrayAlias.UplinkHTTPMethod != "" {
		o.UplinkHTTPMethod = xrayAlias.UplinkHTTPMethod
	}
	if xrayAlias.SessionPlacement != "" {
		o.SessionPlacement = xrayAlias.SessionPlacement
	}
	if xrayAlias.SessionKey != "" {
		o.SessionKey = xrayAlias.SessionKey
	}
	if xrayAlias.SeqPlacement != "" {
		o.SeqPlacement = xrayAlias.SeqPlacement
	}
	if xrayAlias.SeqKey != "" {
		o.SeqKey = xrayAlias.SeqKey
	}
	if xrayAlias.UplinkDataPlacement != "" {
		o.UplinkDataPlacement = xrayAlias.UplinkDataPlacement
	}
	if xrayAlias.UplinkDataKey != "" {
		o.UplinkDataKey = xrayAlias.UplinkDataKey
	}
	if xrayAlias.UplinkChunkSize != (V2RayXHTTPRangeOptions{}) {
		o.UplinkChunkSize = xrayAlias.UplinkChunkSize
	}
	if xrayAlias.ScMaxEachPostBytes != (V2RayXHTTPRangeOptions{}) {
		o.ScMaxEachPostBytes = xrayAlias.ScMaxEachPostBytes
	}
	if xrayAlias.ScMinPostsIntervalMs != (V2RayXHTTPRangeOptions{}) {
		o.ScMinPostsIntervalMs = xrayAlias.ScMinPostsIntervalMs
	}
	if xrayAlias.ScMaxBufferedPosts != 0 {
		o.ScMaxBufferedPosts = xrayAlias.ScMaxBufferedPosts
	}
	if xrayAlias.ScStreamUpServerSecs != (V2RayXHTTPRangeOptions{}) {
		o.ScStreamUpServerSecs = xrayAlias.ScStreamUpServerSecs
	}
	if xrayAlias.ServerMaxHeaderBytes != 0 {
		o.ServerMaxHeaderBytes = xrayAlias.ServerMaxHeaderBytes
	}
	return nil
}

type V2RayXHTTPRangeOptions struct {
	From int32 `json:"from,omitempty"`
	To   int32 `json:"to,omitempty"`
}

type V2RayXHTTPXmuxOptions struct {
	MaxConcurrency   V2RayXHTTPRangeOptions `json:"max_concurrency,omitempty"`
	MaxConnections   V2RayXHTTPRangeOptions `json:"max_connections,omitempty"`
	CMaxReuseTimes   V2RayXHTTPRangeOptions `json:"c_max_reuse_times,omitempty"`
	HMaxRequestTimes V2RayXHTTPRangeOptions `json:"h_max_request_times,omitempty"`
	HMaxReusableSecs V2RayXHTTPRangeOptions `json:"h_max_reusable_secs,omitempty"`
	HKeepAlivePeriod int64                  `json:"h_keep_alive_period,omitempty"`
}

func (o *V2RayXHTTPXmuxOptions) UnmarshalJSON(bytes []byte) error {
	type Alias V2RayXHTTPXmuxOptions
	if err := json.Unmarshal(bytes, (*Alias)(o)); err != nil {
		return err
	}
	var xrayAlias struct {
		MaxConcurrency   V2RayXHTTPRangeOptions `json:"maxConcurrency,omitempty"`
		MaxConnections   V2RayXHTTPRangeOptions `json:"maxConnections,omitempty"`
		CMaxReuseTimes   V2RayXHTTPRangeOptions `json:"cMaxReuseTimes,omitempty"`
		HMaxRequestTimes V2RayXHTTPRangeOptions `json:"hMaxRequestTimes,omitempty"`
		HMaxReusableSecs V2RayXHTTPRangeOptions `json:"hMaxReusableSecs,omitempty"`
		HKeepAlivePeriod int64                  `json:"hKeepAlivePeriod,omitempty"`
	}
	if err := json.Unmarshal(bytes, &xrayAlias); err != nil {
		return err
	}
	if xrayAlias.MaxConcurrency != (V2RayXHTTPRangeOptions{}) {
		o.MaxConcurrency = xrayAlias.MaxConcurrency
	}
	if xrayAlias.MaxConnections != (V2RayXHTTPRangeOptions{}) {
		o.MaxConnections = xrayAlias.MaxConnections
	}
	if xrayAlias.CMaxReuseTimes != (V2RayXHTTPRangeOptions{}) {
		o.CMaxReuseTimes = xrayAlias.CMaxReuseTimes
	}
	if xrayAlias.HMaxRequestTimes != (V2RayXHTTPRangeOptions{}) {
		o.HMaxRequestTimes = xrayAlias.HMaxRequestTimes
	}
	if xrayAlias.HMaxReusableSecs != (V2RayXHTTPRangeOptions{}) {
		o.HMaxReusableSecs = xrayAlias.HMaxReusableSecs
	}
	if xrayAlias.HKeepAlivePeriod != 0 {
		o.HKeepAlivePeriod = xrayAlias.HKeepAlivePeriod
	}
	return nil
}
