// Package udp provides a [gekkonet.NetAdapter] over a UDP socket.
//
// Addresses are "host:port" strings. Host names are resolved once and
// cached. Datagrams are read by a background goroutine and handed out by
// [Adapter.Receive], so the session never blocks on the socket.
package udp

import (
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/Vmarcelo49/gekkonet-go"
)

const (
	// maxPending bounds the datagrams queued between two Receive calls.
	// Further datagrams are dropped, which the protocol handles as loss.
	maxPending = 4096
	// maxPendingBytes bounds the bytes queued between two Receive calls.
	maxPendingBytes = 4 << 20
	// maxAddrCache bounds the address caches against spoofed sources.
	maxAddrCache = 1024
)

// Adapter is a [gekkonet.NetAdapter] over a [net.PacketConn]. Create it
// with [New] or [Listen]; the zero value is not usable. Send and Receive are
// meant to be called from the goroutine driving the session.
type Adapter struct {
	conn net.PacketConn
	udp  *net.UDPConn // conn when it is a UDP socket, for allocation free IO

	mu sync.Mutex
	// the reader fills pending and slab, Receive hands them out and gives
	// the reader the previously returned pair to reuse.
	pending, spare  []gekkonet.Packet
	slab, spareSlab []byte
	dropped         uint64

	// names is only touched by the reader goroutine.
	names map[netip.AddrPort]gekkonet.Address
	// resolved is only touched by Send.
	resolved map[gekkonet.Address]netip.AddrPort

	done chan struct{}
}

// Listen opens a UDP socket bound to the given "host:port" address. ":0"
// picks a free port on every interface.
func Listen(addr string) (*Adapter, error) {
	conn, err := net.ListenPacket("udp", addr)
	if err != nil {
		return nil, err
	}
	return New(conn), nil
}

// New wraps a packet connection, which the adapter owns from now on: it
// reads from it until [Adapter.Close] closes it.
func New(conn net.PacketConn) *Adapter {
	a := &Adapter{
		conn:     conn,
		names:    map[netip.AddrPort]gekkonet.Address{},
		resolved: map[gekkonet.Address]netip.AddrPort{},
		done:     make(chan struct{}),
	}
	a.udp, _ = conn.(*net.UDPConn)
	go a.readLoop()
	return a
}

// LocalAddr returns the address the socket is bound to.
func (a *Adapter) LocalAddr() net.Addr { return a.conn.LocalAddr() }

// Dropped returns how many datagrams were dropped because Receive was not
// called often enough.
func (a *Adapter) Dropped() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.dropped
}

func (a *Adapter) name(from netip.AddrPort) gekkonet.Address {
	if name, ok := a.names[from]; ok {
		return name
	}
	if len(a.names) >= maxAddrCache {
		clear(a.names)
	}
	name := gekkonet.Address(netip.AddrPortFrom(from.Addr().Unmap(), from.Port()).String())
	a.names[from] = name
	return name
}

func (a *Adapter) read(buf []byte) (int, gekkonet.Address, error) {
	if a.udp != nil {
		n, from, err := a.udp.ReadFromUDPAddrPort(buf)
		return n, a.name(from), err
	}
	n, from, err := a.conn.ReadFrom(buf)
	if err != nil {
		return n, "", err
	}
	if u, ok := from.(*net.UDPAddr); ok {
		return n, a.name(u.AddrPort()), nil
	}
	return n, gekkonet.Address(from.String()), nil
}

func (a *Adapter) readLoop() {
	defer close(a.done)
	buf := make([]byte, 65536)
	failures := 0
	for {
		n, addr, err := a.read(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// an earlier send bounced (ICMP unreachable); keep reading, but
			// do not spin if the error persists.
			if failures++; failures > 16 {
				time.Sleep(time.Millisecond)
			}
			continue
		}
		failures = 0
		a.mu.Lock()
		if len(a.pending) >= maxPending || len(a.slab)+n > maxPendingBytes {
			a.dropped++
		} else {
			start := len(a.slab)
			a.slab = append(a.slab, buf[:n]...)
			a.pending = append(a.pending, gekkonet.Packet{Addr: addr, Data: a.slab[start : start+n : start+n]})
		}
		a.mu.Unlock()
	}
}

func (a *Adapter) resolve(addr gekkonet.Address) (netip.AddrPort, bool) {
	if ap, ok := a.resolved[addr]; ok {
		return ap, ap.IsValid()
	}
	ap, err := netip.ParseAddrPort(string(addr))
	if err != nil {
		if u, rerr := net.ResolveUDPAddr("udp", string(addr)); rerr == nil {
			ap = u.AddrPort()
		}
	}
	if len(a.resolved) >= maxAddrCache {
		clear(a.resolved)
	}
	// invalid addresses are cached too, so they are not resolved per packet.
	a.resolved[addr] = ap
	return ap, ap.IsValid()
}

// Send implements [gekkonet.NetAdapter]. Unresolvable addresses and write
// errors are ignored, the protocol treats them as packet loss.
func (a *Adapter) Send(addr gekkonet.Address, data []byte) {
	ap, ok := a.resolve(addr)
	if !ok {
		return
	}
	if a.udp != nil {
		_, _ = a.udp.WriteToUDPAddrPort(data, ap)
		return
	}
	_, _ = a.conn.WriteTo(data, net.UDPAddrFromAddrPort(ap))
}

// Receive implements [gekkonet.NetAdapter]. The returned packets stay valid
// until the next call to Receive.
func (a *Adapter) Receive() []gekkonet.Packet {
	a.mu.Lock()
	defer a.mu.Unlock()
	out, outSlab := a.pending, a.slab
	clear(a.spare) // drop references to old addresses
	a.pending, a.slab = a.spare[:0], a.spareSlab[:0]
	a.spare, a.spareSlab = out, outSlab
	return out
}

// Close closes the socket and waits for the reader goroutine to stop.
func (a *Adapter) Close() error {
	err := a.conn.Close()
	<-a.done
	return err
}

var _ gekkonet.NetAdapter = (*Adapter)(nil)
