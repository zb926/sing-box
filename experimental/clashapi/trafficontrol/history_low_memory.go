//go:build with_low_memory

package trafficontrol

// Bound retained metadata and reconnect snapshots in Network Extensions.
const closedConnectionsLimit = 128
