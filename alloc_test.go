package gekkonet

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

func TestLocalDesyncDoesNotQueueMessages(t *testing.T) {
	s := newLocalSession(t, testConfig(2))
	var g noopGame
	for range 2000 {
		mustInput(t, s, 0, []byte{1})
		mustInput(t, s, 1, []byte{1})
		g.handle(s.Update())
	}
	if n := len(s.proto.pendingOutput); n != 0 {
		t.Fatalf("local session queued %d messages", n)
	}
}

func TestLocalUpdateDoesNotAllocate(t *testing.T) {
	cfg := testConfig(2)
	s := newLocalSession(t, cfg)
	var g noopGame
	in := []byte{1}
	step := func() {
		mustInput(t, s, 0, in)
		mustInput(t, s, 1, in)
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

func TestPacketCodecDoesNotAllocate(t *testing.T) {
	pkt := netPacket{header: msgHeader{typ: pktInputs, magic: 7}, body: &inputMsg{startFrame: 9, inputCount: 4, inputs: []byte{1, 2, 3, 4}}}
	var w writer
	var d decoder
	w.packet(&pkt) // grow the buffer once
	allocs := testing.AllocsPerRun(200, func() {
		if _, err := d.decode(w.packet(&pkt)); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("encoding and decoding allocate %.1f times", allocs)
	}
}
