package gekkonet

import (
	"errors"
	"net"
	"net/netip"
	"sync"
)

// UDPAdapter is a [NetAdapter] over a UDP socket. Addresses are "ip:port"
// strings. Datagrams are read by a background goroutine and handed out by
// Receive.
type UDPAdapter struct {
	conn *net.UDPConn

	mu      sync.Mutex
	pending []Packet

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
	a := &UDPAdapter{conn: conn, done: make(chan struct{})}
	go a.readLoop()
	return a, nil
}

// LocalAddr returns the address the socket is bound to.
func (a *UDPAdapter) LocalAddr() net.Addr { return a.conn.LocalAddr() }

func (a *UDPAdapter) readLoop() {
	defer close(a.done)
	buf := make([]byte, 65536)
	for {
		n, from, err := a.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// an earlier send bounced (ICMP unreachable); keep reading.
			continue
		}
		pkt := Packet{
			Addr: Address(netip.AddrPortFrom(from.Addr().Unmap(), from.Port()).String()),
			Data: append([]byte(nil), buf[:n]...),
		}
		a.mu.Lock()
		a.pending = append(a.pending, pkt)
		a.mu.Unlock()
	}
}

// Send implements [NetAdapter]. Invalid addresses are ignored.
func (a *UDPAdapter) Send(addr Address, data []byte) {
	ap, err := netip.ParseAddrPort(string(addr))
	if err != nil {
		udp, rerr := net.ResolveUDPAddr("udp", string(addr))
		if rerr != nil {
			return
		}
		ap = udp.AddrPort()
	}
	_, _ = a.conn.WriteToUDPAddrPort(data, ap)
}

// Receive implements [NetAdapter].
func (a *UDPAdapter) Receive() []Packet {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := a.pending
	a.pending = nil
	return out
}

// Close closes the socket and waits for the reader goroutine to stop.
func (a *UDPAdapter) Close() error {
	err := a.conn.Close()
	<-a.done
	return err
}
