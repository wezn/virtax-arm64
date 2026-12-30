package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"syscall"
	"time"
)

// reachJSON is what the caller says a fetch may reach: anywhere (the
// operator's own images), or public addresses and the registries the cluster
// keeps a credential for, never the cluster's own addresses. Public names
// addresses a test treats as public; nothing else gives it.
type reachJSON struct {
	Anywhere   bool     `json:"anywhere"`
	Registries []string `json:"registries"`
	Denied     []string `json:"denied"`
	Public     []string `json:"public"`
	// TokenHosts is the cluster's registry_token_hosts: "any", or
	// "own-domain" when not given.
	TokenHosts string `json:"token_hosts"`
}

type reach struct {
	// key is what the policy was read from, with the kind of fetch it is
	// for: fetches under the very same policy share their connections.
	key      string
	anywhere bool
	known    map[string]bool
	denied   []netip.Prefix
	names    []string
	public   map[netip.Addr]bool
	// anyTokenHost: a registry's token endpoint may be on another domain
	// than the registry's (registry_token_hosts = "any").
	anyTokenHost bool
}

// notPublic says why an address was never asked.
type notPublic struct {
	addr netip.Addr
}

func (e *notPublic) Error() string {
	return fmt.Sprintf("%s is not a public address, and a disk is fetched only from a public address or from a registry the cluster keeps a credential for", e.addr)
}

var neverPublic = func() []netip.Prefix {
	var prefixes []netip.Prefix
	for _, text := range []string{
		"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4",
		"::/96", "::ffff:0:0:0/96", "64:ff9b::/96", "64:ff9b:1::/48", "100::/64", "2001::/32",
		"2001:db8::/32", "2002::/16", "fec0::/10",
	} {
		prefixes = append(prefixes, netip.MustParsePrefix(text))
	}
	return prefixes
}()

// public is whether `addr` is an address of the internet at large: not the
// host's own, not loopback, link-local, private, shared (100.64/10),
// multicast, unspecified or reserved, nor such an address in an IPv6 form.
func public(addr netip.Addr) bool {
	addr = bare(addr)
	if !addr.IsValid() || addr.IsUnspecified() || addr.IsLoopback() || addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() ||
		addr.IsInterfaceLocalMulticast() || addr.IsMulticast() {
		return false
	}
	for _, prefix := range neverPublic {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}

// bare is `addr` as it is judged: an IPv4 address in an IPv6 form as the
// IPv4 address, without a zone, which netip.Prefix.Contains never matches.
func bare(addr netip.Addr) netip.Addr {
	return addr.Unmap().WithZone("")
}

// never is whether `addr` is one that no fetch reaches, a known registry's
// included: loopback, link-local (the metadata address among them),
// unspecified or multicast, or such an IPv4 address embedded in NAT64,
// 6to4, IPv4-compatible or IPv4-translated form; and local-use NAT64 and
// Teredo whole, which carry an IPv4 address in no fixed place.
func never(addr netip.Addr) bool {
	addr = bare(addr)
	if neverItself(addr) || localNat64.Contains(addr) || teredo.Contains(addr) {
		return true
	}
	if embedded, ok := embeddedIPv4(addr); ok {
		return neverItself(embedded)
	}
	return false
}

func neverItself(addr netip.Addr) bool {
	return !addr.IsValid() || addr.IsLoopback() || addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() || addr.IsInterfaceLocalMulticast() || addr.IsMulticast() ||
		addr.IsUnspecified()
}

var (
	nat64      = netip.MustParsePrefix("64:ff9b::/96")
	sixToFour  = netip.MustParsePrefix("2002::/16")
	compatible = netip.MustParsePrefix("::/96")
	translated = netip.MustParsePrefix("::ffff:0:0:0/96")
	localNat64 = netip.MustParsePrefix("64:ff9b:1::/48")
	teredo     = netip.MustParsePrefix("2001::/32")
)

// embeddedIPv4 is the IPv4 address `addr` carries in NAT64 (64:ff9b::/96),
// 6to4 (2002::/16), IPv4-compatible (::/96) or IPv4-translated
// (::ffff:0:0:0/96) form.
func embeddedIPv4(addr netip.Addr) (netip.Addr, bool) {
	if !addr.Is6() {
		return netip.Addr{}, false
	}
	bytes := addr.As16()
	switch {
	case nat64.Contains(addr), compatible.Contains(addr), translated.Contains(addr):
		return netip.AddrFrom4([4]byte(bytes[12:16])), true
	case sixToFour.Contains(addr):
		return netip.AddrFrom4([4]byte(bytes[2:6])), true
	}
	return netip.Addr{}, false
}

// registryKeys is the host:port pairs a registry named `name` is dialed at.
func registryKeys(name string) []string {
	name = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(name), "/"))
	if name == "" {
		return nil
	}
	if host, port, err := net.SplitHostPort(name); err == nil {
		return []string{net.JoinHostPort(host, port)}
	}
	host := strings.TrimSuffix(strings.TrimPrefix(name, "["), "]")
	return []string{net.JoinHostPort(host, "443"), net.JoinHostPort(host, "80")}
}

// deniedPrefixes reads each of `named` as an address, a block or a
// host[:port]; a host that is a name is kept as a name, resolved as each
// dial is judged.
func deniedPrefixes(named []string) ([]netip.Prefix, []string) {
	var prefixes []netip.Prefix
	var names []string
	add := func(addr netip.Addr) {
		addr = bare(addr)
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	for _, text := range named {
		text = strings.TrimSpace(text)
		if prefix, err := netip.ParsePrefix(text); err == nil {
			prefixes = append(prefixes, prefix.Masked())
			continue
		}
		host := text
		if h, _, err := net.SplitHostPort(text); err == nil {
			host = h
		}
		host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
		if addr, err := netip.ParseAddr(host); err == nil {
			add(addr)
			continue
		}
		if host != "" {
			names = append(names, host)
		}
	}
	return prefixes, names
}

// ownPrefixes is the host's own addresses, every interface's.
func ownPrefixes() []netip.Prefix {
	var prefixes []netip.Prefix
	interfaces, err := net.InterfaceAddrs()
	if err != nil {
		return prefixes
	}
	for _, own := range interfaces {
		if prefix, err := netip.ParsePrefix(own.String()); err == nil {
			addr := bare(prefix.Addr())
			prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
		}
	}
	return prefixes
}

// urlReach is the reach of a disk from a URL: public addresses only,
// whatever registries the cluster keeps a credential for.
func urlReach(text string) (*reach, error) {
	r, err := reachOf(text)
	if err != nil {
		return nil, err
	}
	r.known = map[string]bool{}
	r.key = "url\n" + r.key
	return r, nil
}

func reachOf(text string) (*reach, error) {
	var said reachJSON
	if err := json.Unmarshal([]byte(text), &said); err != nil {
		return nil, oursf("what the fetch may reach does not read: %w", err)
	}
	anyTokenHost := said.TokenHosts == "any"
	if said.Anywhere {
		return &reach{key: "anywhere", anywhere: true, anyTokenHost: anyTokenHost}, nil
	}
	r := &reach{key: "image\n" + text, known: map[string]bool{}, public: map[netip.Addr]bool{}, anyTokenHost: anyTokenHost}
	for _, registry := range said.Registries {
		for _, key := range registryKeys(registry) {
			r.known[key] = true
		}
	}
	r.denied, r.names = deniedPrefixes(said.Denied)
	for _, text := range said.Public {
		if addr, err := netip.ParseAddr(text); err == nil {
			r.public[bare(addr)] = true
		}
	}
	return r, nil
}

// allowed is whether `addr`, the address about to be dialed, may be asked.
// A known registry (`known`) skips the public test and the tests of the
// cluster's and the host's own addresses, never the addresses no fetch
// reaches.
func (r *reach) allowed(addr netip.Addr, known bool) error {
	addr = bare(addr)
	if never(addr) && !r.public[addr] {
		return &notPublic{addr: addr}
	}
	if known {
		return nil
	}
	for _, prefix := range r.denied {
		if prefix.Contains(addr) {
			return &notPublic{addr: addr}
		}
	}
	for _, name := range r.names {
		addrs, err := net.DefaultResolver.LookupNetIP(context.Background(), "ip", name)
		if err != nil {
			return oursf("the cluster's node %s does not resolve, so no address can be told apart from it: %w", name, err)
		}
		for _, node := range addrs {
			if bare(node) == addr {
				return &notPublic{addr: addr}
			}
		}
	}
	if r.public[addr] {
		return nil
	}
	for _, prefix := range ownPrefixes() {
		if prefix.Contains(addr) {
			return &notPublic{addr: addr}
		}
	}
	if public(addr) {
		return nil
	}
	return &notPublic{addr: addr}
}

// control judges a connection on the address it dials, after the name was
// resolved: every redirect, blob and token endpoint is dialed through it,
// those of a known registry (`known`) as well.
func (r *reach) control(known bool) func(network, address string, _ syscall.RawConn) error {
	return func(network, address string, _ syscall.RawConn) error {
		dialed, err := netip.ParseAddrPort(address)
		if err != nil {
			return oursf("the address %s does not read: %w", address, err)
		}
		return r.allowed(dialed.Addr(), known)
	}
}

// transports holds the transports of the last policies fetched under, by
// policy, so that a fetch reuses the connections an earlier one under the
// very same policy left open, as the shared transport did before every dial
// was judged: each was dialed, and judged, under that policy, and a new dial
// is judged as ever.
var transports = struct {
	sync.Mutex
	kept  map[string]*http.Transport
	order []string
}{kept: map[string]*http.Transport{}}

// keptPolicies is how many policies keep their transport: a policy changes
// with the cluster's addresses and credentials, rarely.
const keptPolicies = 32

// transport is the HTTP transport a fetch dials through, shared by every
// fetch under the very same policy: as Go's own when it may reach anywhere;
// otherwise without a proxy, each connection judged on its address in the
// dial hook, a registry the cluster keeps a credential for too, by the rules
// for a known registry.
func (r *reach) transport() http.RoundTripper {
	transports.Lock()
	defer transports.Unlock()
	if kept, ok := transports.kept[r.key]; ok {
		return kept
	}
	made := r.made()
	transports.kept[r.key] = made
	transports.order = append(transports.order, r.key)
	for len(transports.order) > keptPolicies {
		oldest := transports.order[0]
		transports.order = transports.order[1:]
		transports.kept[oldest].CloseIdleConnections()
		delete(transports.kept, oldest)
	}
	return made
}

// made makes the transport the policy's fetches share. The cache rests on one
// invariant: every input of the judge that is not in the policy text (the
// host's own addresses, the addresses of nodes given by a name) is read at
// each dial, in the hook; a field added to reach later must be read there
// too, never captured once here when the transport is made.
func (r *reach) made() *http.Transport {
	base := http.DefaultTransport.(*http.Transport).Clone()
	if r.anywhere {
		return base
	}
	base.Proxy = nil
	guarded := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: r.control(false)}
	registry := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: r.control(true)}
	base.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if r.known[strings.ToLower(address)] {
			return registry.DialContext(ctx, network, address)
		}
		return guarded.DialContext(ctx, network, address)
	}
	return base
}
