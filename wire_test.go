package gekkonet

import (
	"bytes"
	"math/rand/v2"
	"reflect"
	"testing"
)

func TestCompressionRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 500 {
		n := rng.IntN(600)
		stride := 1 + rng.IntN(8)
		data := make([]byte, n)
		for i := range data {
			if rng.IntN(4) == 0 {
				data[i] = byte(rng.IntN(4))
			}
		}
		got, ok := unpackInputs(rleEncode(deltaEncode(data, stride)), stride)
		if !ok || !bytes.Equal(got, data) && !(len(got) == 0 && len(data) == 0) {
			t.Fatalf("roundtrip mismatch for %d bytes, stride %d", n, stride)
		}
	}
}

func TestPacketRoundTrip(t *testing.T) {
	bodies := []message{
		&inputMsg{startFrame: 12, inputCount: 3, totalSize: 4, compressed: true, inputs: []byte{1, 2, 3, 4}},
		&inputAckMsg{ackFrame: -1, frameAdvantage: -5},
		&syncMsg{rngData: 0xbeef},
		&sessionHealthMsg{frame: 99, checksum: 0xcafebabe},
		&networkHealthMsg{sendTime: 1 << 40, received: true},
		&disconnectMsg{},
		&disconnectClaimMsg{player: 1, startFrame: 3, lastFrame: 4, inputs: []byte{9, 9}},
		&spectatorStateMsg{frame: 7, totalSize: 1000, offset: 900, state: []byte{5}},
		&spectatorStateAckMsg{frame: 7},
	}
	for _, body := range bodies {
		in := netPacket{header: msgHeader{typ: pktInputs, magic: 0x1234}, body: body}
		out, err := decodePacket(encodePacket(nil, &in))
		if err != nil {
			t.Fatalf("%T: %v", body, err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("%T: got %+v want %+v", body, out.body, in.body)
		}
	}
}

func TestPacketWireLayout(t *testing.T) {
	// header (type u8, magic u16) + variant index + InputAckMsg (i32, i8)
	pkt := netPacket{header: msgHeader{typ: pktInputAck, magic: 0x0201}, body: &inputAckMsg{ackFrame: 5, frameAdvantage: -1}}
	want := []byte{3, 0x01, 0x02, 1, 5, 0, 0, 0, 0xff}
	if got := encodePacket(nil, &pkt); !bytes.Equal(got, want) {
		t.Fatalf("got % x want % x", got, want)
	}
}

func TestDecodeRejectsHugeVector(t *testing.T) {
	data := []byte{1, 0, 0, bodyInput, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff}
	if _, err := decodePacket(data); err == nil {
		t.Fatal("accepted a vector longer than the limit")
	}
}

func FuzzDecodePacket(f *testing.F) {
	f.Add([]byte{3, 1, 2, 1, 5, 0, 0, 0, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		p, err := decodePacket(data)
		if err != nil {
			return
		}
		again, err := decodePacket(encodePacket(nil, &p))
		if err != nil || !reflect.DeepEqual(p, again) {
			t.Fatalf("re-encoding changed the packet")
		}
	})
}

func FuzzLoadReplay(f *testing.F) {
	f.Add([]byte("GKRP"))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = NewReplaySession(data)
	})
}
