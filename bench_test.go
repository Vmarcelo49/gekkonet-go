package gekkonet

import "testing"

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
	s, _ := NewGameSession(cfg)
	s.AddLocalPlayer()
	s.AddLocalPlayer()
	var g noopGame
	in := []byte{1}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		s.AddLocalInput(0, in)
		s.AddLocalInput(1, in)
		g.handle(s.Update())
	}
}

func BenchmarkLocalUpdate(b *testing.B)       { benchLocal(b, false) }
func BenchmarkLocalUpdateDesync(b *testing.B) { benchLocal(b, true) }

func benchNetworked(b *testing.B, desync, limited bool, delay int) {
	cfg := testConfig(2)
	cfg.DesyncDetection = desync
	cfg.LimitedSaving = limited
	clk := &fakeClock{ms: 1_000_000}
	net := newMemNet(1, 0, delay, 0)
	peers := newPeers(b, cfg, net, clk)
	var games [2]noopGame
	tick := func(f int) {
		for i, p := range peers {
			p.sess.AddLocalInput(p.local, inputFor(p.local, f))
			games[i].handle(p.sess.Update())
		}
		net.advance()
		clk.ms += 16
	}
	// connect and reach a steady state first.
	for f := range 600 {
		tick(f)
	}
	b.ReportAllocs()
	b.ResetTimer()
	f := 600
	for range b.N {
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
	b.ResetTimer()
	for range b.N {
		if _, err := d.decode(data); err != nil {
			b.Fatal(err)
		}
	}
}
