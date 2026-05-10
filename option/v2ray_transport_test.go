package option

import (
	"testing"

	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing/common/json"
	"github.com/stretchr/testify/require"
)

func TestV2RayXHTTPTransportOptions(t *testing.T) {
	var options V2RayTransportOptions
	err := json.Unmarshal([]byte(`{
		"type": "xhttp",
		"host": "example.com",
		"path": "/xhttp",
		"mode": "auto",
		"headers": {
			"User-Agent": "sing-box"
		},
		"no_grpc_header": true,
		"uplink_http_method": "PUT"
	}`), &options)
	require.NoError(t, err)
	require.Equal(t, C.V2RayTransportTypeXHTTP, options.Type)
	require.Equal(t, "example.com", options.XHTTPOptions.Host)
	require.Equal(t, "/xhttp", options.XHTTPOptions.Path)
	require.Equal(t, "auto", options.XHTTPOptions.Mode)
	require.True(t, options.XHTTPOptions.NoGRPCHeader)
	require.Equal(t, "PUT", options.XHTTPOptions.UplinkHTTPMethod)

	marshaled, err := json.Marshal(options)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"type": "xhttp",
		"host": "example.com",
		"path": "/xhttp",
		"mode": "auto",
		"headers": {
			"User-Agent": "sing-box"
		},
		"no_grpc_header": true,
		"uplink_http_method": "PUT"
	}`, string(marshaled))
}

func TestV2RaySplitHTTPTransportAlias(t *testing.T) {
	var options V2RayTransportOptions
	err := json.Unmarshal([]byte(`{
		"type": "splithttp",
		"path": "/xhttp",
		"noGRPCHeader": true,
		"uplinkHTTPMethod": "PUT"
	}`), &options)
	require.NoError(t, err)
	require.Equal(t, C.V2RayTransportTypeSplitHTTP, options.Type)
	require.Equal(t, "/xhttp", options.XHTTPOptions.Path)
	require.True(t, options.XHTTPOptions.NoGRPCHeader)
	require.Equal(t, "PUT", options.XHTTPOptions.UplinkHTTPMethod)
}

func TestV2RayXHTTPTransportXrayAliases(t *testing.T) {
	var options V2RayTransportOptions
	err := json.Unmarshal([]byte(`{
		"type": "xhttp",
		"mode": "packet-up",
		"xPaddingBytes": {"from": 64, "to": 128},
		"xPaddingObfsMode": true,
		"xPaddingKey": "pad",
		"xPaddingHeader": "X-Pad",
		"xPaddingPlacement": "header",
		"xPaddingMethod": "tokenish",
		"sessionPlacement": "header",
		"sessionKey": "X-Session-ID",
		"seqPlacement": "query",
		"seqKey": "seq",
		"uplinkDataPlacement": "header",
		"uplinkDataKey": "X-Data",
		"uplinkChunkSize": {"from": 256, "to": 512},
		"scMaxEachPostBytes": {"from": 1024, "to": 2048},
		"scMinPostsIntervalMs": {"from": 10, "to": 20},
		"scMaxBufferedPosts": 8,
		"scStreamUpServerSecs": {"from": 30, "to": 40},
		"serverMaxHeaderBytes": 16384,
		"xmux": {
			"maxConcurrency": {"from": 2, "to": 4},
			"hMaxRequestTimes": {"from": 10, "to": 12},
			"hKeepAlivePeriod": 15
		}
	}`), &options)
	require.NoError(t, err)
	require.Equal(t, "packet-up", options.XHTTPOptions.Mode)
	require.Equal(t, int32(64), options.XHTTPOptions.XPaddingBytes.From)
	require.Equal(t, int32(128), options.XHTTPOptions.XPaddingBytes.To)
	require.True(t, options.XHTTPOptions.XPaddingObfsMode)
	require.Equal(t, "pad", options.XHTTPOptions.XPaddingKey)
	require.Equal(t, "X-Pad", options.XHTTPOptions.XPaddingHeader)
	require.Equal(t, "header", options.XHTTPOptions.XPaddingPlacement)
	require.Equal(t, "tokenish", options.XHTTPOptions.XPaddingMethod)
	require.Equal(t, "header", options.XHTTPOptions.SessionPlacement)
	require.Equal(t, "X-Session-ID", options.XHTTPOptions.SessionKey)
	require.Equal(t, "query", options.XHTTPOptions.SeqPlacement)
	require.Equal(t, "seq", options.XHTTPOptions.SeqKey)
	require.Equal(t, "header", options.XHTTPOptions.UplinkDataPlacement)
	require.Equal(t, "X-Data", options.XHTTPOptions.UplinkDataKey)
	require.Equal(t, int32(256), options.XHTTPOptions.UplinkChunkSize.From)
	require.Equal(t, int64(8), options.XHTTPOptions.ScMaxBufferedPosts)
	require.Equal(t, int32(30), options.XHTTPOptions.ScStreamUpServerSecs.From)
	require.Equal(t, int32(16384), options.XHTTPOptions.ServerMaxHeaderBytes)
	require.Equal(t, int32(2), options.XHTTPOptions.Xmux.MaxConcurrency.From)
	require.Equal(t, int32(12), options.XHTTPOptions.Xmux.HMaxRequestTimes.To)
	require.Equal(t, int64(15), options.XHTTPOptions.Xmux.HKeepAlivePeriod)
}
