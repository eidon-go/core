package middleware

import (
	"net/http"
	"net/netip"
	"strings"
)

// ClientIP returns the address of the client of r. It is the peer of the
// connection (r.RemoteAddr), unless that peer is a trusted proxy: then it is
// the rightmost X-Forwarded-For entry that is not a trusted proxy (several
// X-Forwarded-For fields are read as one list), or the leftmost entry when
// every entry is a trusted proxy. A trusted peer without X-Forwarded-For is
// the client itself. Entries left of the result are written by the client and
// never believed. An unparsable entry ends the walk: ok is false rather than
// a guess. Forwarded (RFC 7239) and X-Real-IP are not read. An IPv4-mapped
// IPv6 address is returned as IPv4, without a zone. ok is false when no valid
// address is found.
func ClientIP(r *http.Request, trustedProxies ...netip.Prefix) (netip.Addr, bool) {
	peer, ok := parseAddr(r.RemoteAddr)
	if !ok {
		return netip.Addr{}, false
	}

	if !trusted(peer, trustedProxies) {
		return peer, true
	}

	var entries []string

	for _, field := range r.Header.Values("X-Forwarded-For") {
		for entry := range strings.SplitSeq(field, ",") {
			if entry = strings.TrimSpace(entry); entry != "" {
				entries = append(entries, entry)
			}
		}
	}

	if len(entries) == 0 {
		return peer, true
	}

	for idx := len(entries) - 1; idx > 0; idx-- {
		addr, ok := parseAddr(entries[idx])
		if !ok {
			return netip.Addr{}, false
		}

		if !trusted(addr, trustedProxies) {
			return addr, true
		}
	}

	return parseAddr(entries[0]) // every other entry is a trusted proxy
}

// ClientSubject is the default subject: ClientIP, with an IPv6 address cut to
// its leading ipv6Bits bits (IPv4-mapped addresses are IPv4 and are not cut;
// ipv6Bits outside 1..127 keeps the whole address); "" when there is no valid
// address.
func ClientSubject(r *http.Request, ipv6Bits int, trustedProxies ...netip.Prefix) string {
	addr, ok := ClientIP(r, trustedProxies...)
	if !ok {
		return ""
	}

	return subjectOf(addr, ipv6Bits)
}

func subjectOf(addr netip.Addr, ipv6Bits int) string {
	if addr.Is6() && ipv6Bits >= 1 && ipv6Bits < 128 {
		prefix, _ := addr.Prefix(ipv6Bits) // bits checked above

		return prefix.String()
	}

	return addr.String()
}

// parseAddr parses "ip", "ip:port" and "[ipv6]:port" into an unmapped
// address without a zone.
func parseAddr(s string) (netip.Addr, bool) {
	if addrPort, err := netip.ParseAddrPort(s); err == nil {
		return normalize(addrPort.Addr()), true
	}

	addr, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(s, "["), "]"))
	if err != nil {
		return netip.Addr{}, false
	}

	return normalize(addr), true
}

func normalize(addr netip.Addr) netip.Addr {
	return addr.Unmap().WithZone("")
}

func trusted(addr netip.Addr, prefixes []netip.Prefix) bool {
	for _, prefix := range prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}

	return false
}
