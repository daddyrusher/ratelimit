// Package client turns what is known about a caller into a counter key.
package client

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
)

// IP returns the key of an address. IPv6 clients usually own a whole /64 and
// could otherwise use a new address for every request.
func IP(addr netip.Addr) string {
	addr = addr.Unmap().WithZone("")
	if addr.Is6() {
		network, _ := addr.Prefix(64) // fails only for longer prefixes than an address
		return "ip:" + network.String()
	}
	return "ip:" + addr.String()
}

// Peer returns the key of the address a connection came from. The port differs
// between connections and is left out.
func Peer(hostport string) string {
	if addr, err := netip.ParseAddrPort(hostport); err == nil {
		return IP(addr.Addr())
	}
	return "unknown"
}

// Secret returns the key of a token, which must not end up in the store itself.
func Secret(value string) string {
	sum := sha256.Sum256([]byte(value))
	return "id:" + hex.EncodeToString(sum[:16])
}
