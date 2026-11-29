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

// message is the body of a packet.
type message interface {
	// encode writes the variant index and the fields of the message.
	encode(w *writer)
	// decode reads the fields of the message.
	decode(r *reader)
}

func (m *inputMsg) encode(w *writer) {
	w.u8(bodyInput)
	w.frame(m.startFrame)
	w.u16(m.inputCount)
	w.u16(m.totalSize)
	w.boolean(m.compressed)
	w.bytes(m.inputs)
}

func (m *inputMsg) decode(r *reader) {
	m.startFrame = r.frame()
	m.inputCount = r.u16()
	m.totalSize = r.u16()
	m.compressed = r.boolean()
	m.inputs = r.bytes()
}

func (m *inputAckMsg) encode(w *writer) {
	w.u8(bodyInputAck)
	w.frame(m.ackFrame)
	w.u8(uint8(m.frameAdvantage))
}

func (m *inputAckMsg) decode(r *reader) {
	m.ackFrame = r.frame()
	m.frameAdvantage = int8(r.u8())
}

func (m *syncMsg) encode(w *writer) {
	w.u8(bodySync)
	w.u16(m.rngData)
}

func (m *syncMsg) decode(r *reader) { m.rngData = r.u16() }

func (m *sessionHealthMsg) encode(w *writer) {
	w.u8(bodySessionHealth)
	w.frame(m.frame)
	w.u32(m.checksum)
}

func (m *sessionHealthMsg) decode(r *reader) {
	m.frame = r.frame()
	m.checksum = r.u32()
}

func (m *networkHealthMsg) encode(w *writer) {
	w.u8(bodyNetworkHealth)
	w.u64(m.sendTime)
	w.boolean(m.received)
}

func (m *networkHealthMsg) decode(r *reader) {
	m.sendTime = r.u64()
	m.received = r.boolean()
}

func (m *disconnectMsg) encode(w *writer) { w.u8(bodyDisconnect) }
func (m *disconnectMsg) decode(*reader)   {}

func (m *disconnectClaimMsg) encode(w *writer) {
	w.u8(bodyDisconnectClaim)
	w.i32(m.player)
	w.frame(m.startFrame)
	w.frame(m.lastFrame)
	w.bytes(m.inputs)
}

func (m *disconnectClaimMsg) decode(r *reader) {
	m.player = r.i32()
	m.startFrame = r.frame()
	m.lastFrame = r.frame()
	m.inputs = r.bytes()
}

func (m *spectatorStateMsg) encode(w *writer) {
	w.u8(bodySpectatorState)
	w.frame(m.frame)
	w.u32(m.totalSize)
	w.u32(m.offset)
	w.bytes(m.state)
}

func (m *spectatorStateMsg) decode(r *reader) {
	m.frame = r.frame()
	m.totalSize = r.u32()
	m.offset = r.u32()
	m.state = r.bytes()
}

func (m *spectatorStateAckMsg) encode(w *writer) {
	w.u8(bodySpectatorStateAck)
	w.frame(m.frame)
}

func (m *spectatorStateAckMsg) decode(r *reader) { m.frame = r.frame() }

type netPacket struct {
	header msgHeader
	body   message
}

type writer struct{ buf []byte }

func (w *writer) u8(v uint8)    { w.buf = append(w.buf, v) }
func (w *writer) u16(v uint16)  { w.buf = binary.LittleEndian.AppendUint16(w.buf, v) }
func (w *writer) u32(v uint32)  { w.buf = binary.LittleEndian.AppendUint32(w.buf, v) }
func (w *writer) u64(v uint64)  { w.buf = binary.LittleEndian.AppendUint64(w.buf, v) }
func (w *writer) i32(v int32)   { w.u32(uint32(v)) }
func (w *writer) frame(f Frame) { w.i32(int32(f)) }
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
	// alias makes bytes return views of buf instead of copies.
	alias bool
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
func (r *reader) i32() int32   { return int32(r.u32()) }
func (r *reader) frame() Frame { return Frame(r.i32()) }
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
	if b == nil || r.alias {
		return b
	}
	return append([]byte(nil), b...)
}

func writeHeader(w *writer, h msgHeader) {
	w.u8(uint8(h.typ))
	w.u16(h.magic)
}

// encodePacket encodes p, reusing the memory of dst.
func encodePacket(dst []byte, p *netPacket) []byte {
	w := &writer{buf: dst}
	return w.packet(p)
}

// packet replaces the contents of the writer with the encoding of p. A
// long lived writer keeps encoding allocation free: one on the stack would
// escape through the message interface.
func (w *writer) packet(p *netPacket) []byte {
	w.buf = w.buf[:0]
	writeHeader(w, p.header)
	p.body.encode(w)
	return w.buf
}

// decoder decodes packets into reused bodies. The decoded packet and its
// byte slices alias the decoder and the input data, so they are only valid
// until the next decode or until the data is reused.
type decoder struct {
	input          inputMsg
	ack            inputAckMsg
	sync           syncMsg
	sessionHealth  sessionHealthMsg
	networkHealth  networkHealthMsg
	disconnect     disconnectMsg
	claim          disconnectClaimMsg
	spectatorState spectatorStateMsg
	spectatorAck   spectatorStateAckMsg

	// r lives in the decoder: passed through the message interface, a local
	// reader would escape to the heap on every packet.
	r reader
}

var errUnknownBody = errors.New("gekkonet: unknown message body")

// decodePacket decodes into fresh memory which the caller owns.
func decodePacket(data []byte) (netPacket, error) {
	var d decoder
	return d.decodeWith(data, false)
}

func (d *decoder) decode(data []byte) (netPacket, error) { return d.decodeWith(data, true) }

// body returns the reused message of a variant index, or nil.
func (d *decoder) body(idx uint8) message {
	switch idx {
	case bodyInput:
		return &d.input
	case bodyInputAck:
		return &d.ack
	case bodySync:
		return &d.sync
	case bodySessionHealth:
		return &d.sessionHealth
	case bodyNetworkHealth:
		return &d.networkHealth
	case bodyDisconnect:
		return &d.disconnect
	case bodyDisconnectClaim:
		return &d.claim
	case bodySpectatorState:
		return &d.spectatorState
	case bodySpectatorStateAck:
		return &d.spectatorAck
	}
	return nil
}

func (d *decoder) decodeWith(data []byte, alias bool) (netPacket, error) {
	d.r = reader{buf: data, limit: maxVectorLen, alias: alias}
	r := &d.r
	var p netPacket
	p.header.typ = packetType(r.u8())
	p.header.magic = r.u16()
	idx := r.u8()
	if r.err != nil {
		return netPacket{}, r.err
	}
	p.body = d.body(idx)
	if p.body == nil {
		return netPacket{}, errUnknownBody
	}
	p.body.decode(r)
	if r.err != nil {
		return netPacket{}, r.err
	}
	return p, nil
}
