package gekkonet

import (
	"errors"
	"testing"
	"time"
)

// noopGame handles events without allocating, so benchmarks only count the
// library.
type noopGame struct{ state [12]byte }

func (g *noopGame) handle(events []*GameEvent) {
	for _, ev := range events {
		if ev.Type == SaveEvent {
			ev.Save(g.state[:], 1)
		}
	}
}

func benchLocal(b *testing.B, desync bool) {
	cfg := testConfig(2)
	cfg.DesyncDetection = desync
	s := newLocalSession(b, cfg)
	var g noopGame
	in := []byte{1}
	b.ReportAllocs()
	for b.Loop() {
		if err := errors.Join(s.AddLocalInput(0, in), s.AddLocalInput(1, in)); err != nil {
			b.Fatal(err)
		}
		g.handle(s.Update())
	}
}

func BenchmarkLocalUpdate(b *testing.B)       { benchLocal(b, false) }
func BenchmarkLocalUpdateDesync(b *testing.B) { benchLocal(b, true) }

func benchNetworked(b *testing.B, desync, limited bool, delay int) {
	cfg := testConfig(2)
	cfg.DesyncDetection = desync
	cfg.LimitedSaving = limited
	clk := newFakeClock()
	net := newMemNet(1, 0, delay, 0)
	peers := newPeers(b, cfg, net, clk)
	var games [2]noopGame
	tick := func(f int) {
		for i, p := range peers {
			if err := p.sess.AddLocalInput(p.local, inputFor(p.local, f)); err != nil {
				b.Fatal(err)
			}
			games[i].handle(p.sess.Update())
		}
		net.advance()
		clk.advance(16 * time.Millisecond)
	}
	// connect and reach a steady state first.
	for f := range 600 {
		tick(f)
	}
	b.ReportAllocs()
	f := 600
	for b.Loop() {
		tick(f)
		f++
	}
}

func BenchmarkNetworkedTick(b *testing.B)        { benchNetworked(b, false, false, 1) }
func BenchmarkNetworkedTickDesync(b *testing.B)  { benchNetworked(b, true, false, 4) }
func BenchmarkNetworkedTickLimited(b *testing.B) { benchNetworked(b, true, true, 4) }

func BenchmarkDecodeInputPacket(b *testing.B) {
	pkt := netPacket{header: msgHeader{typ: pktInputs, magic: 7}, body: &inputMsg{startFrame: 9, inputCount: 4, inputs: []byte{1, 2, 3, 4}}}
	data := encodePacket(nil, &pkt)
	var d decoder
	b.ReportAllocs()
	for b.Loop() {
		if _, err := d.decode(data); err != nil {
			b.Fatal(err)
		}
	}
}
