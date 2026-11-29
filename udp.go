package gekkonet

import (
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	// maxUDPPending bounds the datagrams queued between two Receive calls.
	// Further datagrams are dropped, which the protocol handles as loss.
	maxUDPPending = 4096
	// maxUDPPendingBytes bounds the bytes queued between two Receive calls.
	maxUDPPendingBytes = 4 << 20
	// maxAddrCache bounds the address caches against spoofed sources.
	maxAddrCache = 1024
)

// UDPAdapter is a [NetAdapter] over a UDP socket. Addresses are "ip:port"
// strings; host names are resolved once and cached. Datagrams are read by a
// background goroutine and handed out by Receive.
type UDPAdapter struct {
	conn *net.UDPConn

	mu sync.Mutex
	// the reader fills pending and slab, Receive hands them out and gives
	// the reader the previously returned pair to reuse.
	pending, spare  []Packet
	slab, spareSlab []byte
	dropped         uint64

	// names is only touched by the reader goroutine.
	names map[netip.AddrPort]Address
	// resolved is only touched by Send.
	resolved map[Address]netip.AddrPort

	done chan struct{}
}

// NewUDPAdapter opens a UDP socket bound to port on every interface. Port 0
// picks a free port.
func NewUDPAdapter(port uint16) (*UDPAdapter, error) {
	return ListenUDP(netip.AddrPortFrom(netip.IPv4Unspecified(), port).String())
}

// ListenUDP opens a UDP socket bound to the given "host:port" address.
func ListenUDP(addr string) (*UDPAdapter, error) {
	laddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", laddr)
	if err != nil {
		return nil, err
	}
	a := &UDPAdapter{
		conn:     conn,
		names:    map[netip.AddrPort]Address{},
		resolved: map[Address]netip.AddrPort{},
		done:     make(chan struct{}),
	}
	go a.readLoop()
	return a, nil
}

// LocalAddr returns the address the socket is bound to.
func (a *UDPAdapter) LocalAddr() net.Addr { return a.conn.LocalAddr() }

// Dropped returns how many datagrams were dropped because Receive was not
// called often enough.
func (a *UDPAdapter) Dropped() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.dropped
}

func (a *UDPAdapter) name(from netip.AddrPort) Address {
	if name, ok := a.names[from]; ok {
		return name
	}
	if len(a.names) >= maxAddrCache {
		clear(a.names)
	}
	name := Address(netip.AddrPortFrom(from.Addr().Unmap(), from.Port()).String())
	a.names[from] = name
	return name
}

func (a *UDPAdapter) readLoop() {
	defer close(a.done)
	buf := make([]byte, 65536)
	failures := 0
	for {
		n, from, err := a.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// an earlier send bounced (ICMP unreachable); keep reading, but
			// dont spin if the error persists.
			if failures++; failures > 16 {
				time.Sleep(time.Millisecond)
			}
			continue
		}
		failures = 0
		addr := a.name(from)
		a.mu.Lock()
		if len(a.pending) >= maxUDPPending || len(a.slab)+n > maxUDPPendingBytes {
			a.dropped++
		} else {
			start := len(a.slab)
			a.slab = append(a.slab, buf[:n]...)
			a.pending = append(a.pending, Packet{Addr: addr, Data: a.slab[start : start+n : start+n]})
		}
		a.mu.Unlock()
	}
}

func (a *UDPAdapter) resolve(addr Address) (netip.AddrPort, bool) {
	if ap, ok := a.resolved[addr]; ok {
		return ap, ap.IsValid()
	}
	ap, err := netip.ParseAddrPort(string(addr))
	if err != nil {
		udp, rerr := net.ResolveUDPAddr("udp", string(addr))
		if rerr == nil {
			ap = udp.AddrPort()
		}
	}
	if len(a.resolved) >= maxAddrCache {
		clear(a.resolved)
	}
	// invalid addresses are cached too, so they are not resolved per packet.
	a.resolved[addr] = ap
	return ap, ap.IsValid()
}

// Send implements [NetAdapter]. Invalid addresses are ignored.
func (a *UDPAdapter) Send(addr Address, data []byte) {
	if ap, ok := a.resolve(addr); ok {
		_, _ = a.conn.WriteToUDPAddrPort(data, ap)
	}
}

// Receive implements [NetAdapter]. The returned packets stay valid until the
// next call to Receive.
func (a *UDPAdapter) Receive() []Packet {
	a.mu.Lock()
	defer a.mu.Unlock()
	out, outSlab := a.pending, a.slab
	clear(a.spare) // drop references to old addresses
	a.pending, a.slab = a.spare[:0], a.spareSlab[:0]
	a.spare, a.spareSlab = out, outSlab
	return out
}

// Close closes the socket and waits for the reader goroutine to stop.
func (a *UDPAdapter) Close() error {
	err := a.conn.Close()
	<-a.done
	return err
}
