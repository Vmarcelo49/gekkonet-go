package gekkonet

import (
	"bytes"
	"math/rand/v2"
	"testing"
	"time"
)

func TestLocalDesyncDoesNotQueueMessages(t *testing.T) {
	s, _ := NewGameSession(testConfig(2))
	s.AddLocalPlayer()
	s.AddLocalPlayer()
	var g noopGame
	for range 2000 {
		s.AddLocalInput(0, []byte{1})
		s.AddLocalInput(1, []byte{1})
		g.handle(s.Update())
	}
	if n := len(s.msg.pendingOutput); n != 0 {
		t.Fatalf("local session queued %d messages", n)
	}
}

func TestLocalUpdateDoesNotAllocate(t *testing.T) {
	cfg := testConfig(2)
	s, _ := NewGameSession(cfg)
	s.AddLocalPlayer()
	s.AddLocalPlayer()
	var g noopGame
	in := []byte{1}
	step := func() {
		s.AddLocalInput(0, in)
		s.AddLocalInput(1, in)
		g.handle(s.Update())
	}
	for range 200 {
		step()
	}
	if allocs := testing.AllocsPerRun(500, step); allocs != 0 {
		t.Fatalf("local update allocates %.1f times", allocs)
	}
}

func TestPackIntoMatchesPack(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	var sc packScratch
	var dst []byte
	for range 2000 {
		data := make([]byte, rng.IntN(400))
		for i := range data {
			if rng.IntN(3) == 0 {
				data[i] = byte(rng.IntN(5))
			}
		}
		stride := 1 + rng.IntN(6)
		want, wantOK := packInputs(data, stride)
		got, gotOK := packInputsInto(&sc, data, stride)
		if len(data) == 0 {
			wantOK = false
			want = data
		}
		if gotOK != wantOK || !bytes.Equal(got, want) {
			t.Fatalf("packInputsInto differs for %d bytes stride %d", len(data), stride)
		}
		if gotOK {
			var ok bool
			if dst, ok = unpackInputsInto(dst, got, stride); !ok || !bytes.Equal(dst, data) {
				t.Fatalf("unpackInputsInto did not restore the input")
			}
		}
	}
}

func TestUDPAdapterBoundsQueue(t *testing.T) {
	a, err := ListenUDP("127.0.0.1:0")
	if err != nil {
		t.Skip("udp unavailable:", err)
	}
	defer a.Close()
	b, err := ListenUDP("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	to := Address(a.LocalAddr().String())
	msg := make([]byte, 32)
	for range maxUDPPending + 2000 {
		b.Send(to, msg)
	}
	deadline := time.Now().Add(5 * time.Second)
	for a.Dropped() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := len(a.Receive()); got > maxUDPPending {
		t.Fatalf("queued %d datagrams", got)
	}
	if a.Dropped() == 0 {
		t.Skip("kernel dropped the excess before the adapter could")
	}
}
