package udp

import (
	"testing"
	"time"

	"github.com/Vmarcelo49/gekkonet-go"
)

func listen(t *testing.T) *Adapter {
	t.Helper()
	a, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Skip("udp unavailable:", err)
	}
	t.Cleanup(func() { a.Close() })
	return a
}

func addr(a *Adapter) gekkonet.Address { return gekkonet.Address(a.LocalAddr().String()) }

// sumGame sums the inputs of every frame, enough to compare two peers.
type sumGame struct {
	frame gekkonet.Frame
	sum   uint32
}

func (g *sumGame) handle(t *testing.T, events []*gekkonet.GameEvent) {
	t.Helper()
	for _, ev := range events {
		switch ev.Type {
		case gekkonet.SaveEvent:
			buf := ev.SaveBuffer()[:8]
			buf[0], buf[1], buf[2], buf[3] = byte(g.frame), byte(g.frame>>8), byte(g.frame>>16), byte(g.frame>>24)
			buf[4], buf[5], buf[6], buf[7] = byte(g.sum), byte(g.sum>>8), byte(g.sum>>16), byte(g.sum>>24)
			ev.Save(buf, g.sum)
		case gekkonet.LoadEvent:
			s := ev.State()
			g.frame = gekkonet.Frame(uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16 | uint32(s[3])<<24)
			g.sum = uint32(s[4]) | uint32(s[5])<<8 | uint32(s[6])<<16 | uint32(s[7])<<24
		case gekkonet.AdvanceEvent:
			g.frame++
			for _, b := range ev.Inputs {
				g.sum = g.sum*31 + uint32(b)
			}
		}
	}
}

func TestSessionsOverLoopback(t *testing.T) {
	a, b := listen(t), listen(t)
	cfg := gekkonet.Config{NumPlayers: 2, InputSize: 1, StateSize: 8, PredictionWindow: 8, DesyncDetection: true}
	sa, err := gekkonet.NewGameSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sb, _ := gekkonet.NewGameSession(cfg)
	sa.SetNetAdapter(a)
	sb.SetNetAdapter(b)
	pa, _ := sa.AddLocalPlayer()
	if _, err := sa.AddRemotePlayer(addr(b)); err != nil {
		t.Fatal(err)
	}
	if _, err := sb.AddRemotePlayer(addr(a)); err != nil {
		t.Fatal(err)
	}
	pb, _ := sb.AddLocalPlayer()
	var ga, gb sumGame
	const frames = 120
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && (ga.frame < frames || gb.frame < frames) {
		if err := sa.AddLocalInput(pa, []byte{byte(ga.frame % 3)}); err != nil {
			t.Fatal(err)
		}
		if err := sb.AddLocalInput(pb, []byte{byte(gb.frame % 5)}); err != nil {
			t.Fatal(err)
		}
		ga.handle(t, sa.Update())
		gb.handle(t, sb.Update())
		for _, ev := range append(sa.Events(), sb.Events()...) {
			if ev.Type == gekkonet.DesyncDetected {
				t.Fatalf("desync at frame %d", ev.Frame)
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	if ga.frame < frames || gb.frame < frames {
		t.Fatalf("udp sessions stuck at frames %d and %d", ga.frame, gb.frame)
	}
}

func TestReceiveIsBounded(t *testing.T) {
	a, b := listen(t), listen(t)
	msg := make([]byte, 32)
	for range maxPending + 2000 {
		b.Send(addr(a), msg)
	}
	deadline := time.Now().Add(5 * time.Second)
	for a.Dropped() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := len(a.Receive()); got > maxPending {
		t.Fatalf("queued %d datagrams", got)
	}
	if a.Dropped() == 0 {
		t.Skip("kernel dropped the excess before the adapter could")
	}
}

func TestSendToInvalidAddress(t *testing.T) {
	a := listen(t)
	a.Send("not an address", []byte{1}) // must not panic or block
	if got := a.Receive(); len(got) != 0 {
		t.Fatalf("received %d packets", len(got))
	}
}
