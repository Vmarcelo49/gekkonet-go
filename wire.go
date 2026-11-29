package gekkonet

import (
	"encoding/binary"
	"errors"
)

// The wire format follows the zpp_bits encoding GekkoNet uses: little endian
// fixed size integers, one byte bools, vectors prefixed by a uint32 length
// and the message body as a variant prefixed by a one byte index.

type packetType uint8

const (
	pktInputs packetType = iota + 1
	pktSpectatorInputs
	pktInputAck
	pktSyncRequest
	pktSyncResponse
	pktSessionHealth
	pktNetworkHealth
	pktDisconnect
	pktDisconnectClaim
	pktSpectatorState
	pktSpectatorStateAck
)

// variant indices of the message body, in the order of the C++ MsgBody.
const (
	bodyInput uint8 = iota
	bodyInputAck
	bodySync
	bodySessionHealth
	bodyNetworkHealth
	bodyDisconnect
	bodyDisconnectClaim
	bodySpectatorState
	bodySpectatorStateAck
)

// maxVectorLen caps the length prefix an untrusted packet may claim.
const maxVectorLen = 65536

type msgHeader struct {
	typ   packetType
	magic uint16
}

type inputMsg struct {
	startFrame Frame
	inputCount uint16
	totalSize  uint16
	compressed bool
	inputs     []byte
}

type inputAckMsg struct {
	ackFrame       Frame
	frameAdvantage int8
}

type syncMsg struct{ rngData uint16 }

type sessionHealthMsg struct {
	frame    Frame
	checksum uint32
}

type networkHealthMsg struct {
	sendTime uint64
	received bool
}

type spectatorStateMsg struct {
	frame     Frame
	totalSize uint32
	offset    uint32
	state     []byte
}

type spectatorStateAckMsg struct{ frame Frame }

type disconnectMsg struct{}

type disconnectClaimMsg struct {
	player     int32
	startFrame Frame
	lastFrame  Frame
	inputs     []byte
}

// msgBody is one of the *Msg types above.
type msgBody any

type netPacket struct {
	header msgHeader
	body   msgBody
}

type writer struct{ buf []byte }

func (w *writer) u8(v uint8)   { w.buf = append(w.buf, v) }
func (w *writer) u16(v uint16) { w.buf = binary.LittleEndian.AppendUint16(w.buf, v) }
func (w *writer) u32(v uint32) { w.buf = binary.LittleEndian.AppendUint32(w.buf, v) }
func (w *writer) u64(v uint64) { w.buf = binary.LittleEndian.AppendUint64(w.buf, v) }
func (w *writer) i32(v int32)  { w.u32(uint32(v)) }
func (w *writer) boolean(v bool) {
	if v {
		w.u8(1)
	} else {
		w.u8(0)
	}
}
func (w *writer) bytes(v []byte) {
	w.u32(uint32(len(v)))
	w.buf = append(w.buf, v...)
}

var errShortRead = errors.New("gekkonet: truncated data")

type reader struct {
	buf   []byte
	limit int
	err   error
}

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n > len(r.buf) {
		r.err = errShortRead
		return nil
	}
	b := r.buf[:n]
	r.buf = r.buf[n:]
	return b
}

func (r *reader) u8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}
func (r *reader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}
func (r *reader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}
func (r *reader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}
func (r *reader) i32() int32 { return int32(r.u32()) }
func (r *reader) boolean() bool {
	v := r.u8()
	if v > 1 && r.err == nil {
		r.err = errors.New("gekkonet: invalid bool")
	}
	return v == 1
}
func (r *reader) bytes() []byte {
	n := r.u32()
	if r.err != nil {
		return nil
	}
	if r.limit > 0 && n > uint32(r.limit) {
		r.err = errors.New("gekkonet: vector exceeds allocation limit")
		return nil
	}
	b := r.take(int(n))
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

func writeHeader(w *writer, h msgHeader) {
	w.u8(uint8(h.typ))
	w.u16(h.magic)
}

func writeBody(w *writer, body msgBody) {
	switch b := body.(type) {
	case *inputMsg:
		w.u8(bodyInput)
		w.i32(b.startFrame)
		w.u16(b.inputCount)
		w.u16(b.totalSize)
		w.boolean(b.compressed)
		w.bytes(b.inputs)
	case *inputAckMsg:
		w.u8(bodyInputAck)
		w.i32(b.ackFrame)
		w.u8(uint8(b.frameAdvantage))
	case *syncMsg:
		w.u8(bodySync)
		w.u16(b.rngData)
	case *sessionHealthMsg:
		w.u8(bodySessionHealth)
		w.i32(b.frame)
		w.u32(b.checksum)
	case *networkHealthMsg:
		w.u8(bodyNetworkHealth)
		w.u64(b.sendTime)
		w.boolean(b.received)
	case *disconnectMsg:
		w.u8(bodyDisconnect)
	case *disconnectClaimMsg:
		w.u8(bodyDisconnectClaim)
		w.i32(b.player)
		w.i32(b.startFrame)
		w.i32(b.lastFrame)
		w.bytes(b.inputs)
	case *spectatorStateMsg:
		w.u8(bodySpectatorState)
		w.i32(b.frame)
		w.u32(b.totalSize)
		w.u32(b.offset)
		w.bytes(b.state)
	case *spectatorStateAckMsg:
		w.u8(bodySpectatorStateAck)
		w.i32(b.frame)
	default:
		panic("gekkonet: unknown message body")
	}
}

func encodePacket(dst []byte, p *netPacket) []byte {
	w := writer{buf: dst[:0]}
	writeHeader(&w, p.header)
	writeBody(&w, p.body)
	return w.buf
}

func decodePacket(data []byte) (netPacket, error) {
	r := reader{buf: data, limit: maxVectorLen}
	var p netPacket
	p.header.typ = packetType(r.u8())
	p.header.magic = r.u16()
	switch idx := r.u8(); idx {
	case bodyInput:
		b := &inputMsg{}
		b.startFrame = r.i32()
		b.inputCount = r.u16()
		b.totalSize = r.u16()
		b.compressed = r.boolean()
		b.inputs = r.bytes()
		p.body = b
	case bodyInputAck:
		p.body = &inputAckMsg{ackFrame: r.i32(), frameAdvantage: int8(r.u8())}
	case bodySync:
		p.body = &syncMsg{rngData: r.u16()}
	case bodySessionHealth:
		p.body = &sessionHealthMsg{frame: r.i32(), checksum: r.u32()}
	case bodyNetworkHealth:
		p.body = &networkHealthMsg{sendTime: r.u64(), received: r.boolean()}
	case bodyDisconnect:
		p.body = &disconnectMsg{}
	case bodyDisconnectClaim:
		b := &disconnectClaimMsg{}
		b.player = r.i32()
		b.startFrame = r.i32()
		b.lastFrame = r.i32()
		b.inputs = r.bytes()
		p.body = b
	case bodySpectatorState:
		b := &spectatorStateMsg{}
		b.frame = r.i32()
		b.totalSize = r.u32()
		b.offset = r.u32()
		b.state = r.bytes()
		p.body = b
	case bodySpectatorStateAck:
		p.body = &spectatorStateAckMsg{frame: r.i32()}
	default:
		if r.err == nil {
			r.err = errors.New("gekkonet: unknown message body")
		}
	}
	if r.err != nil {
		return netPacket{}, r.err
	}
	return p, nil
}
