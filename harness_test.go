package gekkonet

import (
	"encoding/binary"
	"hash/crc32"
	"math/rand/v2"
	"testing"
	"time"
)

// fakeClock is a manually advanced clock.
type fakeClock struct{ t time.Duration }

func newFakeClock() *fakeClock { return &fakeClock{t: clockEpoch} }

func (c *fakeClock) now() time.Duration      { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t += d }

// memNet is an in memory network delivering datagrams after a delay (in
// ticks), optionally dropping or reordering them.
type memNet struct {
	tick     int
	rng      *rand.Rand
	dropRate float64
	minDelay int
	jitter   int
	inflight []memPacket
	inboxes  map[Address][]Packet
}

type memPacket struct {
	deliverAt int
	to        Address
	pkt       Packet
}

func newMemNet(seed uint64, drop float64, minDelay, jitter int) *memNet {
	return &memNet{
		rng:      rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		dropRate: drop,
		minDelay: minDelay,
		jitter:   jitter,
		inboxes:  map[Address][]Packet{},
	}
}

func (n *memNet) advance() {
	n.tick++
	kept := n.inflight[:0]
	for _, p := range n.inflight {
		if p.deliverAt <= n.tick {
			n.inboxes[p.to] = append(n.inboxes[p.to], p.pkt)
		} else {
			kept = append(kept, p)
		}
	}
	n.inflight = kept
}

type memAdapter struct {
	net  *memNet
	addr Address
}

func (n *memNet) adapter(addr Address) *memAdapter { return &memAdapter{net: n, addr: addr} }

func (a *memAdapter) Send(to Address, data []byte) {
	n := a.net
	if n.dropRate > 0 && n.rng.Float64() < n.dropRate {
		return
	}
	delay := n.minDelay
	if n.jitter > 0 {
		delay += n.rng.IntN(n.jitter + 1)
	}
	n.inflight = append(n.inflight, memPacket{
		deliverAt: n.tick + delay,
		to:        to,
		pkt:       Packet{Addr: a.addr, Data: append([]byte(nil), data...)},
	})
}

func (a *memAdapter) Receive() []Packet {
	p := a.net.inboxes[a.addr]
	delete(a.net.inboxes, a.addr)
	return p
}

// testGame is a deterministic game: every player owns a counter which moves
// by its input, and a frame counter.
type testGame struct {
	frame Frame
	pos   []int32
	// advanced counts every advance event, rollbacks included.
	advanced int
	// relativeFrames is set for replays, whose frames start at 0.
	relativeFrames bool
}

func newTestGame(players int) *testGame { return &testGame{pos: make([]int32, players)} }

func (g *testGame) step(inputs []byte) {
	g.frame++
	for i := range g.pos {
		g.pos[i] += int32(inputs[i]) - 1
		// mix the players so a misapplied input changes everything after it.
		g.pos[i] = g.pos[i]*31 + g.pos[(i+1)%len(g.pos)]%7
	}
	g.advanced++
}

func (g *testGame) serialize() []byte {
	b := binary.LittleEndian.AppendUint32(nil, uint32(g.frame))
	for _, p := range g.pos {
		b = binary.LittleEndian.AppendUint32(b, uint32(p))
	}
	return b
}

func (g *testGame) load(b []byte) {
	g.frame = Frame(binary.LittleEndian.Uint32(b))
	for i := range g.pos {
		g.pos[i] = int32(binary.LittleEndian.Uint32(b[4+4*i:]))
	}
}

func (g *testGame) checksum() uint32 { return crc32.ChecksumIEEE(g.serialize()) }

// handle applies the events of an update to the game.
func (g *testGame) handle(t testing.TB, events []*GameEvent) {
	t.Helper()
	for _, ev := range events {
		switch ev.Type {
		case SaveEvent:
			ev.Save(g.serialize(), g.checksum())
		case LoadEvent:
			if len(ev.State()) == 0 {
				t.Fatalf("load event for frame %d without state", ev.Frame)
			}
			g.load(ev.State())
		case AdvanceEvent:
			if !g.relativeFrames && !ev.RunningAhead && !ev.RollingBack && g.frame != ev.Frame {
				t.Fatalf("advance to frame %d but game is at %d", ev.Frame, g.frame)
			}
			g.step(ev.Inputs)
		}
	}
}

// inputAdder is implemented by the sessions with local players.
type inputAdder interface {
	AddLocalInput(player int, input []byte) error
}

func mustInput(t testing.TB, s inputAdder, player int, input []byte) {
	t.Helper()
	if err := s.AddLocalInput(player, input); err != nil {
		t.Fatal(err)
	}
}

// newLocalSession creates a game session whose players are all local.
func newLocalSession(t testing.TB, cfg Config) *GameSession {
	t.Helper()
	s, err := NewGameSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for range cfg.NumPlayers {
		if _, err := s.AddLocalPlayer(); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

var (
	_ Session  = (*GameSession)(nil)
	_ Session  = (*SpectatorSession)(nil)
	_ Session  = (*StressSession)(nil)
	_ Session  = (*ReplaySession)(nil)
	_ Recorder = (*GameSession)(nil)
	_ Recorder = (*SpectatorSession)(nil)
	_ Recorder = (*StressSession)(nil)
)

// inputFor returns a deterministic pseudo random input of a player.
func inputFor(player int, frame int) []byte {
	return []byte{byte((frame/5 + player*7 + frame*frame%3) % 3)}
}

func testConfig(players int) Config {
	return Config{
		NumPlayers:       players,
		MaxSpectators:    2,
		PredictionWindow: 8,
		InputSize:        1,
		StateSize:        4 + 4*players,
		DesyncDetection:  true,
	}
}
