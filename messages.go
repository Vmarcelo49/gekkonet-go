package gekkonet

import (
	"math/rand/v2"
	"slices"
)

const (
	maxInputQueueSize          = 128
	maxSpectatorInputQueueSize = 600
	numToSync                  = 4
	numDisconnectMsgs          = 5
	spectatorStateChunkSize    = 900
	maxInputPacketPayload      = 1024
)

// netInputQueue holds the most recent inputs of a player (or of every player
// for the spectator queue), the newest being lastAdded. It is a ring over one
// flat buffer, allocated on first use.
type netInputQueue struct {
	lastAdded Frame
	entrySize int
	capacity  int // entries, one more than the trimmed maximum
	buf       []byte
	head      int // ring index of the oldest entry
	count     int
}

func (q *netInputQueue) setup(entrySize, maxSize int) {
	q.lastAdded = -1
	q.entrySize = entrySize
	q.capacity = maxSize + 1
}

func (q *netInputQueue) len() int { return q.count }

func (q *netInputQueue) oldest() Frame { return q.lastAdded - Frame(q.count) + 1 }

// at returns the i-th oldest entry. It aliases the ring.
func (q *netInputQueue) at(i int) []byte {
	off := (q.head + i) % q.capacity * q.entrySize
	return q.buf[off : off+q.entrySize : off+q.entrySize]
}

// frame returns the entry of frame f, which must be held by the queue.
func (q *netInputQueue) frame(f Frame) []byte { return q.at(int(f - q.oldest())) }

func (q *netInputQueue) reset(lastAdded Frame) {
	q.lastAdded = lastAdded
	q.head, q.count = 0, 0
}

func (q *netInputQueue) trimToAck(minAck Frame, maxSize int) {
	if q.count == 0 {
		return
	}
	target := q.count
	if minAck != maxFrame {
		acked := max(0, int(minAck-q.oldest()+1))
		target = q.count - min(acked, q.count)
	}
	target = min(target, maxSize)
	if drop := q.count - target; drop > 0 {
		q.head = (q.head + drop) % q.capacity
		q.count = target
	}
}

func (q *netInputQueue) push(input []byte) {
	if q.buf == nil {
		q.buf = make([]byte, q.capacity*q.entrySize)
	}
	if q.count == q.capacity {
		// callers trim after every push, this only guards the invariant.
		q.head = (q.head + 1) % q.capacity
		q.count--
	}
	q.lastAdded++
	copy(q.at(q.count), input[:q.entrySize])
	q.count++
}

// healthWindow is how far behind the newest local checksum a remote
// checksum is still compared.
const healthWindow = 100

// healthRing holds the checksums of the confirmed frames sent to peers.
// Frames only increase, so a ring larger than the window never collides.
type healthRing struct {
	entries [128]struct {
		frame    Frame
		checksum uint32
		set      bool
	}
}

func (h *healthRing) put(frame Frame, checksum uint32) {
	e := &h.entries[uint32(frame)%uint32(len(h.entries))]
	e.frame, e.checksum, e.set = frame, checksum, true
}

// get returns the checksum of frame unless it is older than the window
// behind newest.
func (h *healthRing) get(frame, newest Frame) (uint32, bool) {
	if frame < newest-healthWindow || frame > newest {
		return 0, false
	}
	e := &h.entries[uint32(frame)%uint32(len(h.entries))]
	if !e.set || e.frame != frame {
		return 0, false
	}
	return e.checksum, true
}

type netData struct {
	addr Address
	pkt  netPacket
}

type pendingDisconnect struct {
	address      Address
	sessionMagic uint16
	messagesLeft uint8
	lastMsgTime  uint64
}

type incomingSpectatorState struct {
	active, ready, taken bool
	frame                Frame
	totalSize            uint32
	receivedChunks       int
	state                []byte
	chunks               []bool
}

// messageSystem owns the actors of a networked session and the protocol
// spoken between peers.
type messageSystem struct {
	now clock

	locals     []*player
	remotes    []*player
	spectators []*player

	events      sessionEventSystem
	localHealth healthRing

	inputSize            int
	stateSize            uint32
	acceptSpectatorState bool
	sessionMagic         uint16
	disconnectTimeout    uint64
	numPlayers           int

	playerQueues   []netInputQueue
	spectatorQueue netInputQueue
	incomingState  incomingSpectatorState

	pendingDisconnects []*pendingDisconnect
	pendingOutput      []netData

	buf                  []byte
	lastSentNetworkCheck uint64

	// reused between packets so the steady state does not allocate.
	tmp         netData
	packRaw     []byte
	packScratch packScratch
	unpackBuf   []byte
	dec         decoder
	outState    spectatorStateMsg
	bodies      bodyPools
}

// maxPendingOutput bounds the queued messages of a session which is never
// flushed, for example one without a NetAdapter.
const maxPendingOutput = 4096

// pool hands out reusable values, all of which become free again on reset.
type pool[T any] struct {
	items []*T
	used  int
}

func (p *pool[T]) get() *T {
	if p.used == len(p.items) {
		p.items = append(p.items, new(T))
	}
	v := p.items[p.used]
	p.used++
	var zero T
	*v = zero
	return v
}

func (p *pool[T]) reset() { p.used = 0 }

// bodyPools holds the bodies of queued messages until they are sent.
type bodyPools struct {
	sync          pool[syncMsg]
	ack           pool[inputAckMsg]
	sessionHealth pool[sessionHealthMsg]
	networkHealth pool[networkHealthMsg]
	stateAck      pool[spectatorStateAckMsg]
}

func (b *bodyPools) reset() {
	b.sync.reset()
	b.ack.reset()
	b.sessionHealth.reset()
	b.networkHealth.reset()
	b.stateAck.reset()
}

var sharedDisconnectMsg = &disconnectMsg{}

func newMessageSystem(now clock, numPlayers uint8, inputSize, stateSize uint32, acceptSpectatorState bool) *messageSystem {
	m := &messageSystem{
		now:                  now,
		inputSize:            int(inputSize),
		stateSize:            stateSize,
		acceptSpectatorState: acceptSpectatorState,
		disconnectTimeout:    disconnectTimeoutMs,
		numPlayers:           int(numPlayers),
		playerQueues:         make([]netInputQueue, numPlayers),
		incomingState:        incomingSpectatorState{frame: NullFrame},
	}
	for i := range m.playerQueues {
		m.playerQueues[i].setup(m.inputSize, m.queueSize())
	}
	m.spectatorQueue.setup(m.inputSize*m.numPlayers, maxSpectatorInputQueueSize)
	for m.sessionMagic == 0 {
		m.sessionMagic = uint16(rand.Uint32())
	}
	return m
}

// actors iterates over remotes then spectators.
func (m *messageSystem) actors(yield func(*player) bool) {
	for _, p := range m.remotes {
		if !yield(p) {
			return
		}
	}
	for _, p := range m.spectators {
		if !yield(p) {
			return
		}
	}
}

func (m *messageSystem) queueSize() int {
	if m.acceptSpectatorState {
		return maxSpectatorInputQueueSize
	}
	return maxInputQueueSize
}

func (m *messageSystem) addInput(frame Frame, handle int, input []byte, remote bool) {
	q := &m.playerQueues[handle]
	if q.lastAdded+1 == frame {
		q.push(input[:m.inputSize])
	}
	// discard acked inputs (local) or just cap the queue (remote)
	minAck := maxFrame
	if !remote {
		minAck = m.minLastAckedFrame(false)
	}
	q.trimToAck(minAck, m.queueSize())
}

func (m *messageSystem) addSpectatorInput(frame Frame, input []byte) {
	q := &m.spectatorQueue
	if q.lastAdded+1 == frame {
		q.push(input)
	}
	q.trimToAck(m.minLastAckedFrame(true), maxSpectatorInputQueueSize)
}

func (m *messageSystem) push(addr Address, typ packetType, magic uint16, body msgBody) {
	if len(m.pendingOutput) >= maxPendingOutput {
		return
	}
	m.pendingOutput = append(m.pendingOutput, netData{addr: addr, pkt: netPacket{header: msgHeader{typ: typ, magic: magic}, body: body}})
}

func (m *messageSystem) sendPendingOutput(host NetAdapter) {
	// a late spectator must load its confirmed state before receiving inputs.
	m.sendPendingSpectatorStates(host)

	if len(m.remotes) > 0 && len(m.locals) > 0 {
		for _, peer := range m.remotes {
			m.sendInputsToPeer(peer, host, false)
		}
	}
	if len(m.remotes) > 0 {
		m.handleTooFarBehindActors(false)
	}
	if len(m.spectators) > 0 && len(m.locals) > 0 {
		for _, peer := range m.spectators {
			m.sendInputsToPeer(peer, host, true)
		}
	}
	if len(m.spectators) > 0 {
		m.handleTooFarBehindActors(true)
	}
	m.sendPendingDisconnects()
	m.sendPendingClaims()

	for i := range m.pendingOutput {
		pkt := &m.pendingOutput[i]
		t := pkt.pkt.header.typ
		if (t == pktSessionHealth || t == pktNetworkHealth) && pkt.addr == "" {
			m.sendDataToAll(pkt, host, false)
			m.sendDataToAll(pkt, host, true)
		} else {
			m.sendDataTo(pkt, host)
		}
	}
	clear(m.pendingOutput)
	m.pendingOutput = m.pendingOutput[:0]
	m.bodies.reset()
}

func (m *messageSystem) handleData(packets []Packet) {
	for _, res := range packets {
		pkt, err := m.dec.decode(res.Data)
		if err != nil {
			continue
		}
		m.parsePacket(res.Addr, &pkt, uint32(len(res.Data)))
	}
}

func (m *messageSystem) sendSyncRequest(addr Address) {
	b := m.bodies.sync.get()
	b.rngData = m.sessionMagic
	m.push(addr, pktSyncRequest, 0, b)
}

func (m *messageSystem) sendSyncResponse(addr Address, magic uint16) {
	if magic == 0 {
		return
	}
	b := m.bodies.sync.get()
	b.rngData = m.sessionMagic
	m.push(addr, pktSyncResponse, magic, b)
}

func (m *messageSystem) sendDisconnect(addr Address, magic uint16) {
	if magic == 0 {
		return
	}
	m.push(addr, pktDisconnect, magic, sharedDisconnectMsg)
}

func (m *messageSystem) sendPendingDisconnects() {
	now := m.now()
	for actor := range m.actors {
		if actor.disconnectMsgsLeft == 0 || actor.status != statusDisconnected {
			continue
		}
		// without an address or a finished handshake the message cant be delivered.
		if actor.address == "" || actor.sessionMagic == 0 {
			actor.disconnectMsgsLeft = 0
			continue
		}
		if actor.lastDisconnectMsgTime+disconnectMsgDelayMs > now {
			continue
		}
		m.sendDisconnect(actor.address, actor.sessionMagic)
		actor.lastDisconnectMsgTime = now
		actor.disconnectMsgsLeft--
	}

	kept := m.pendingDisconnects[:0]
	for _, pending := range m.pendingDisconnects {
		if pending.messagesLeft == 0 || pending.address == "" || pending.sessionMagic == 0 {
			continue
		}
		if pending.lastMsgTime+disconnectMsgDelayMs > now {
			kept = append(kept, pending)
			continue
		}
		m.sendDisconnect(pending.address, pending.sessionMagic)
		pending.lastMsgTime = now
		pending.messagesLeft--
		if pending.messagesLeft > 0 {
			kept = append(kept, pending)
		}
	}
	clear(m.pendingDisconnects[len(kept):])
	m.pendingDisconnects = kept
}

func (m *messageSystem) sendInputAck(handle int, frame Frame, localAdvantage int8) {
	p := m.playerByHandle(handle)
	if p == nil {
		return
	}
	b := m.bodies.ack.get()
	b.ackFrame, b.frameAdvantage = frame, localAdvantage
	m.push(p.address, pktInputAck, p.sessionMagic, b)
}

func (m *messageSystem) playerByHandle(handle int) *player {
	for _, p := range m.locals {
		if p.handle == handle {
			return p
		}
	}
	for _, p := range m.remotes {
		if p.handle == handle {
			return p
		}
	}
	return nil
}

func (m *messageSystem) minLastAckedFrame(spectator bool) Frame {
	list := m.remotes
	if spectator {
		list = m.spectators
	}
	min := maxFrame
	for _, p := range list {
		if p.status == statusConnected && p.stats.lastAckedFrame < min {
			min = p.stats.lastAckedFrame
		}
	}
	return min
}

func (m *messageSystem) lastAddedInput(spectator bool) Frame {
	if spectator {
		return m.spectatorQueue.lastAdded
	}
	result := maxFrame
	for _, l := range m.locals {
		result = min(result, m.playerQueues[l.handle].lastAdded)
	}
	return result
}

// checkStatusActors drives the handshake and reports whether every actor
// finished it.
func (m *messageSystem) checkStatusActors() bool {
	result := 0
	now := m.now()
	for p := range m.actors {
		if p.status != statusInitiating {
			continue
		}
		if p.stats.lastSentSyncMessage+syncMsgDelayMs < now {
			switch {
			case p.syncNum == 0:
				m.sendSyncRequest(p.address)
				p.stats.lastSentSyncMessage = now
			case p.syncNum < numToSync:
				m.sendSyncResponse(p.address, p.sessionMagic)
				p.stats.lastSentSyncMessage = now
			default:
				p.status = statusConnected
				m.events.playerConnected(p.handle)
				result++
			}
		}
		result--
	}
	return result == 0
}

func (m *messageSystem) disconnectActor(handle int) bool {
	// disconnecting a local actor means leaving the session, so drop every peer.
	for _, local := range m.locals {
		if local.handle != handle {
			continue
		}
		if local.status == statusDisconnected {
			return false
		}
		local.status = statusDisconnected
		for actor := range m.actors {
			if actor.status != statusDisconnected {
				m.markActorDisconnected(actor)
			}
			actor.disconnectMsgsLeft = numDisconnectMsgs
		}
		return true
	}

	var target *player
	for actor := range m.actors {
		if actor.handle == handle {
			target = actor
		}
	}
	if target == nil || target.status == statusDisconnected {
		return false
	}
	// an address is a single connection, so drop every actor that shares it.
	for actor := range m.actors {
		samePeer := actor == target || (target.address != "" && actor.sameAddress(target.address))
		if !samePeer {
			continue
		}
		if actor.status != statusDisconnected {
			m.markActorDisconnected(actor)
		}
		actor.disconnectMsgsLeft = numDisconnectMsgs
	}
	return true
}

func (m *messageSystem) sendSessionHealth(frame Frame, checksum uint32) {
	// the address and magic are set when sending.
	b := m.bodies.sessionHealth.get()
	b.frame, b.checksum = frame, checksum
	m.push("", pktSessionHealth, 0, b)
}

func (m *messageSystem) sendNetworkHealth() {
	now := m.now()
	if m.lastSentNetworkCheck+netCheckDelayMs > now {
		return
	}
	b := m.bodies.networkHealth.get()
	b.sendTime = now
	m.push("", pktNetworkHealth, 0, b)
	m.lastSentNetworkCheck = now
}

func (m *messageSystem) reclaimDisconnectedSpectators() {
	kept := m.spectators[:0]
	for _, s := range m.spectators {
		if s.status != statusDisconnected {
			kept = append(kept, s)
			continue
		}
		if s.disconnectMsgsLeft > 0 && s.address != "" && s.sessionMagic != 0 {
			m.pendingDisconnects = append(m.pendingDisconnects, &pendingDisconnect{
				address:      s.address,
				sessionMagic: s.sessionMagic,
				messagesLeft: s.disconnectMsgsLeft,
				lastMsgTime:  s.lastDisconnectMsgTime,
			})
		}
	}
	clear(m.spectators[len(kept):])
	m.spectators = kept
}

func (m *messageSystem) oldestSpectatorInput() Frame { return m.spectatorQueue.oldest() }

func (m *messageSystem) setSpectatorState(spectator int, frame Frame, state []byte) {
	if len(state) == 0 || uint32(len(state)) > m.stateSize {
		return
	}
	for _, p := range m.spectators {
		if p.handle != spectator || p.status == statusDisconnected {
			continue
		}
		p.spectatorState = append(p.spectatorState[:0], state...)
		p.spectatorStateFrame = frame
		p.spectatorStateConfigured = true
		p.spectatorStateAcked = false
		p.lastSpectatorStateSendTime = 0
		p.stats.lastAckedFrame = frame
		p.cache.packets = nil
		return
	}
}

func (m *messageSystem) takeSpectatorState() (Frame, []byte, bool) {
	in := &m.incomingState
	if !in.ready {
		return NullFrame, nil, false
	}
	in.ready = false
	in.taken = true
	return in.frame, slices.Clone(in.state), true
}

// disconnectHoldFrame is the earliest disconnect frame peers have not agreed
// on yet. Frames past it are not treated as confirmed, since a peer may still
// claim to hold more inputs for the disconnected player.
func (m *messageSystem) disconnectHoldFrame() Frame {
	frame := maxFrame
	now := m.now()
	for _, actor := range m.remotes {
		if actor.status != statusDisconnected || actor.handle >= m.numPlayers {
			continue
		}
		if now-actor.lastClaimRaiseTime >= disconnectClaimHold {
			continue
		}
		settled := true
		for _, peer := range m.remotes {
			if peer.status != statusConnected {
				continue
			}
			if claim, ok := peer.peerClaims[actor.handle]; !ok || claim != actor.disconnectFrame {
				settled = false
				break
			}
		}
		if !settled {
			frame = min(frame, actor.disconnectFrame)
		}
	}
	return frame
}

func (m *messageSystem) markActorDisconnected(actor *player) {
	m.events.playerDisconnected(actor.handle)
	actor.status = statusDisconnected
	actor.syncNum = 0
	// spectators dont own an input queue so theres no frame to agree on.
	if actor.handle < m.numPlayers {
		actor.disconnectFrame = m.playerQueues[actor.handle].lastAdded
		actor.lastClaimRaiseTime = m.now()
	}
}

func (m *messageSystem) sendPendingClaims() {
	now := m.now()
	for _, actor := range m.remotes {
		if actor.status != statusDisconnected || actor.handle >= m.numPlayers {
			continue
		}
		if now-actor.lastClaimRaiseTime > disconnectTimeoutMs {
			continue
		}
		if actor.lastClaimSentTime+disconnectMsgDelayMs > now {
			continue
		}
		var pending []*player
		for _, peer := range m.remotes {
			if peer.status != statusConnected || peer.address == "" || peer.sessionMagic == 0 {
				continue
			}
			claimed, okc := peer.peerClaims[actor.handle]
			sent, oks := peer.peerClaimsSent[actor.handle]
			agreed := okc && claimed == actor.disconnectFrame
			told := oks && sent == actor.disconnectFrame
			if !agreed || !told {
				pending = append(pending, peer)
			}
		}
		if len(pending) == 0 {
			continue
		}
		q := &m.playerQueues[actor.handle]
		body := &disconnectClaimMsg{
			player:    int32(actor.handle),
			lastFrame: q.lastAdded,
		}
		body.startFrame = q.oldest()
		body.inputs = make([]byte, 0, q.len()*m.inputSize)
		for i := range q.len() {
			body.inputs = append(body.inputs, q.at(i)...)
		}
		for _, peer := range pending {
			m.push(peer.address, pktDisconnectClaim, peer.sessionMagic, body)
			peer.peerClaimsSent[actor.handle] = body.lastFrame
		}
		actor.lastClaimSentTime = now
	}
}

// handleUnrecoverableGap drops every peer: we lack inputs the session agreed
// on and cannot obtain them anymore.
func (m *messageSystem) handleUnrecoverableGap() {
	for _, peer := range m.remotes {
		if peer.status != statusDisconnected {
			m.markActorDisconnected(peer)
		}
	}
}

func (m *messageSystem) handleTooFarBehindActors(spectator bool) {
	if m.disconnectTimeout == 0 {
		return
	}
	list := m.remotes
	if spectator {
		list = m.spectators
	}
	now := m.now()
	for _, actor := range list {
		if actor.status != statusConnected {
			continue
		}
		if actor.stats.lastReceivedMessage == 0 {
			actor.stats.lastReceivedMessage = now
			continue
		}
		if now-actor.stats.lastReceivedMessage > m.disconnectTimeout {
			m.markActorDisconnected(actor)
			actor.disconnectMsgsLeft = numDisconnectMsgs
		}
	}
}

func (m *messageSystem) sendDataToAll(pkt *netData, host NetAdapter, spectatorsOnly bool) {
	list := m.remotes
	if spectatorsOnly {
		list = m.spectators
	}
	for _, actor := range list {
		if actor.address == "" || actor.status == statusDisconnected {
			continue
		}
		pkt.pkt.header.magic = actor.sessionMagic
		m.buf = encodePacket(m.buf, &pkt.pkt)
		host.Send(actor.address, m.buf)
		actor.stats.bytesSentAccum += uint32(len(m.buf))
	}
}

func (m *messageSystem) sendDataTo(pkt *netData, host NetAdapter) {
	m.buf = encodePacket(m.buf, &pkt.pkt)
	host.Send(pkt.addr, m.buf)
	size := uint32(len(m.buf))
	for actor := range m.actors {
		if actor.sameAddress(pkt.addr) {
			actor.stats.bytesSentAccum += size
		}
	}
}

func (m *messageSystem) parsePacket(addr Address, pkt *netPacket, size uint32) {
	now := m.now()
	for p := range m.actors {
		if p.sameAddress(addr) {
			p.stats.lastReceivedMessage = now
			p.stats.bytesReceivedAccum += size
		}
	}
	if pkt.header.magic != m.sessionMagic {
		if pkt.header.typ == pktSyncRequest {
			m.onSyncRequest(addr, pkt)
		}
		return
	}
	switch pkt.header.typ {
	case pktSyncResponse:
		m.onSyncResponse(addr, pkt)
	case pktInputs, pktSpectatorInputs:
		m.onInputs(addr, pkt)
	case pktInputAck:
		m.onInputAck(addr, pkt)
	case pktSessionHealth:
		m.onSessionHealth(addr, pkt)
	case pktNetworkHealth:
		m.onNetworkHealth(addr, pkt)
	case pktSpectatorState:
		m.onSpectatorState(addr, pkt)
	case pktSpectatorStateAck:
		m.onSpectatorStateAck(addr, pkt)
	case pktDisconnect:
		m.onDisconnect(addr, pkt)
	case pktDisconnectClaim:
		m.onDisconnectClaim(addr, pkt)
	}
}

func (m *messageSystem) onSyncRequest(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*syncMsg)
	if !ok {
		return
	}
	now := m.now()
	shouldSend := false
	for p := range m.actors {
		if p.sameAddress(addr) {
			p.sessionMagic = body.rngData
			if p.syncNum == 0 {
				p.stats.lastSentSyncMessage = now
				shouldSend = true
			}
		}
	}
	if shouldSend {
		m.sendSyncResponse(addr, body.rngData)
	}
}

func (m *messageSystem) onSyncResponse(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*syncMsg)
	if !ok {
		return
	}
	now := m.now()
	shouldSend := false
	for p := range m.actors {
		if p.status == statusConnected {
			// connected but the remote is still asking? send a response again.
			shouldSend = true
			continue
		}
		if !p.sameAddress(addr) {
			continue
		}
		p.sessionMagic = body.rngData
		if p.syncNum < numToSync {
			p.syncNum++
			shouldSend = true
			p.stats.lastSentSyncMessage = now
			m.events.playerSyncing(p.handle, p.syncNum, numToSync)
			continue
		}
		p.status = statusConnected
		m.events.playerConnected(p.handle)
	}
	if shouldSend {
		m.sendSyncResponse(addr, body.rngData)
	}
}

func (m *messageSystem) onInputs(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*inputMsg)
	if !ok {
		return
	}
	isSpectator := pkt.header.typ == pktSpectatorInputs
	inputs := body.inputs
	if body.compressed {
		stride := m.inputSize
		if isSpectator {
			stride *= m.numPlayers
		}
		if inputs, ok = unpackInputsInto(m.unpackBuf, inputs, stride); !ok {
			return
		}
		m.unpackBuf = inputs
	}
	start := body.startFrame
	count := int(body.inputCount)
	if isSpectator {
		if uint64(count)*uint64(m.numPlayers)*uint64(m.inputSize) > uint64(len(inputs)) {
			return
		}
		for fi := range count {
			frame := start + Frame(fi)
			offset := fi * m.numPlayers * m.inputSize
			for p := range m.numPlayers {
				m.addInput(frame, p, inputs[offset+p*m.inputSize:], true)
			}
		}
		return
	}
	players := 0
	for _, r := range m.remotes {
		if r.sameAddress(addr) {
			players++
		}
	}
	if uint64(count)*uint64(players)*uint64(m.inputSize) > uint64(len(inputs)) {
		return
	}
	i := 0
	for _, r := range m.remotes {
		if !r.sameAddress(addr) {
			continue
		}
		playerOffset := i * count * m.inputSize
		for fi := range count {
			m.addInput(start+Frame(fi), r.handle, inputs[playerOffset+fi*m.inputSize:], true)
		}
		r.stats.lastReceivedFrame = m.now()
		i++
	}
}

func (m *messageSystem) onInputAck(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*inputAckMsg)
	if !ok {
		return
	}
	for _, p := range m.remotes {
		if p.sameAddress(addr) && p.stats.lastAckedFrame < body.ackFrame {
			p.stats.lastAckedFrame = body.ackFrame
			p.adv.remoteAdv = body.frameAdvantage
		}
	}
	for _, p := range m.spectators {
		if p.sameAddress(addr) && p.stats.lastAckedFrame < body.ackFrame {
			p.stats.lastAckedFrame = body.ackFrame
		}
	}
}

func (m *messageSystem) onSessionHealth(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*sessionHealthMsg)
	if !ok {
		return
	}
	for _, p := range m.remotes {
		if !p.sameAddress(addr) {
			continue
		}
		p.sessionHealth[body.frame] = body.checksum
		limit := m.playerQueues[p.handle].lastAdded - 128
		for f := range p.sessionHealth {
			if f < limit {
				delete(p.sessionHealth, f)
			}
		}
		break
	}
}

func (m *messageSystem) onNetworkHealth(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*networkHealthMsg)
	if !ok {
		return
	}
	if !body.received {
		// not a returned packet, send it back to its peer.
		var p *player
		for _, r := range m.remotes {
			if r.sameAddress(addr) {
				p = r
				break
			}
		}
		if p == nil {
			for _, s := range m.spectators {
				if s.sameAddress(addr) {
					p = s
					break
				}
			}
		}
		if p == nil {
			return
		}
		b := m.bodies.networkHealth.get()
		b.sendTime, b.received = body.sendTime, true
		m.push(addr, pktNetworkHealth, p.sessionMagic, b)
		return
	}
	rtt := uint16(m.now() - body.sendTime)
	for actor := range m.actors {
		if actor.sameAddress(addr) {
			actor.stats.addRTT(rtt)
		}
	}
}

func (m *messageSystem) onSpectatorState(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*spectatorStateMsg)
	if !m.acceptSpectatorState || !ok || m.stateSize == 0 || body.totalSize == 0 ||
		body.totalSize > m.stateSize || len(body.state) == 0 ||
		body.offset%spectatorStateChunkSize != 0 ||
		body.offset >= body.totalSize ||
		len(body.state) > spectatorStateChunkSize ||
		uint32(len(body.state)) > body.totalSize-body.offset {
		return
	}
	chunkCount := int(1 + (body.totalSize-1)/spectatorStateChunkSize)
	chunk := int(body.offset / spectatorStateChunkSize)
	expected := min(spectatorStateChunkSize, body.totalSize-body.offset)
	if chunk >= chunkCount || uint32(len(body.state)) != expected {
		return
	}
	in := &m.incomingState
	if in.active && body.frame < in.frame {
		return
	}
	if in.active && body.frame == in.frame && body.totalSize != in.totalSize {
		return
	}
	if !in.active || body.frame > in.frame {
		in.active = true
		in.ready = false
		in.taken = false
		in.frame = body.frame
		in.totalSize = body.totalSize
		in.receivedChunks = 0
		in.state = make([]byte, body.totalSize)
		in.chunks = make([]bool, chunkCount)
	}
	if !in.chunks[chunk] {
		copy(in.state[body.offset:], body.state)
		in.chunks[chunk] = true
		in.receivedChunks++
	}
	if in.receivedChunks != len(in.chunks) {
		return
	}
	if !in.taken {
		in.ready = true
		// inputs after the snapshot are accepted as a new sequential stream.
		for i := range m.playerQueues {
			m.playerQueues[i].reset(in.frame)
		}
	}
	var magic uint16
	for _, p := range m.remotes {
		if p.sameAddress(addr) {
			magic = p.sessionMagic
			break
		}
	}
	if magic == 0 {
		return
	}
	b := m.bodies.stateAck.get()
	b.frame = in.frame
	m.push(addr, pktSpectatorStateAck, magic, b)
}

func (m *messageSystem) onSpectatorStateAck(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*spectatorStateAckMsg)
	if !ok {
		return
	}
	for _, p := range m.spectators {
		if !p.sameAddress(addr) || !p.spectatorStateConfigured || p.spectatorStateFrame != body.frame {
			continue
		}
		// the retained input window moved past this state while it was in
		// flight. keep the peer gated so the session sends a newer one.
		if body.frame+1 < m.oldestSpectatorInput() {
			return
		}
		p.spectatorStateAcked = true
		p.stats.lastAckedFrame = body.frame
		p.spectatorState = nil
		p.cache.packets = nil
		return
	}
}

func (m *messageSystem) onDisconnect(addr Address, pkt *netPacket) {
	if _, ok := pkt.body.(*disconnectMsg); !ok {
		return
	}
	// the peer at this address left, so every actor it hosts is gone.
	for p := range m.actors {
		if p.sameAddress(addr) && p.status != statusDisconnected {
			m.markActorDisconnected(p)
		}
	}
}

func (m *messageSystem) onDisconnectClaim(addr Address, pkt *netPacket) {
	body, ok := pkt.body.(*disconnectClaimMsg)
	if !ok || body.player < 0 || int(body.player) >= m.numPlayers {
		return
	}
	expected := (int64(body.lastFrame) - int64(body.startFrame) + 1) * int64(m.inputSize)
	if body.lastFrame < body.startFrame || int64(len(body.inputs)) < expected {
		return
	}
	handle := int(body.player)
	p := m.playerByHandle(handle)
	// claims about our own actors are handled by the disconnect message.
	if p == nil || p.typ != RemotePlayer {
		return
	}
	if p.status != statusDisconnected {
		m.markActorDisconnected(p)
	}
	for _, peer := range m.remotes {
		if peer.sameAddress(addr) {
			peer.peerClaims[handle] = body.lastFrame
		}
	}
	if body.lastFrame <= p.disconnectFrame {
		return
	}
	// a raise this late may touch frames the session already confirmed.
	if m.now()-p.lastClaimRaiseTime >= disconnectClaimHold {
		m.handleUnrecoverableGap()
		return
	}
	next := m.playerQueues[handle].lastAdded + 1
	if next < body.startFrame {
		m.handleUnrecoverableGap()
		return
	}
	for f := max(next, body.startFrame); f <= body.lastFrame; f++ {
		off := int(f-body.startFrame) * m.inputSize
		m.addInput(f, handle, body.inputs[off:], true)
	}
	p.disconnectFrame = m.playerQueues[handle].lastAdded
	p.lastClaimRaiseTime = m.now()
	// announce the raised claim right away.
	p.lastClaimSentTime = 0
}

func (m *messageSystem) sendPendingSpectatorStates(host NetAdapter) {
	now := m.now()
	for _, p := range m.spectators {
		if p.status != statusConnected || !p.requiresSpectatorState ||
			!p.spectatorStateConfigured || p.spectatorStateAcked || len(p.spectatorState) == 0 {
			continue
		}
		if p.lastSpectatorStateSendTime+inputRetryIntervalMs > now {
			continue
		}
		total := uint32(len(p.spectatorState))
		for off := uint32(0); off < total; off += spectatorStateChunkSize {
			size := min(spectatorStateChunkSize, total-off)
			chunk := &m.outState
			*chunk = spectatorStateMsg{
				frame:     p.spectatorStateFrame,
				totalSize: total,
				offset:    off,
				state:     p.spectatorState[off : off+size],
			}
			m.tmp = netData{addr: p.address, pkt: netPacket{
				header: msgHeader{typ: pktSpectatorState, magic: p.sessionMagic},
				body:   chunk,
			}}
			m.sendDataTo(&m.tmp, host)
		}
		p.lastSpectatorStateSendTime = now
	}
}

func (m *messageSystem) sendInputsToPeer(peer *player, host NetAdapter, spectator bool) {
	if peer.address == "" || peer.status == statusDisconnected {
		return
	}
	if spectator && peer.requiresSpectatorState && !peer.spectatorStateAcked {
		return
	}
	typ := pktInputs
	var queue *netInputQueue
	numPlayers := len(m.locals)
	if spectator {
		typ = pktSpectatorInputs
		queue = &m.spectatorQueue
		numPlayers = m.numPlayers
	} else {
		queue = &m.playerQueues[m.locals[0].handle]
	}
	perPacket := maxInputPacketPayload / (m.inputSize * numPlayers)
	qSize := queue.len()
	if qSize == 0 || perPacket == 0 {
		return
	}
	oldest := queue.oldest()
	lastInput := m.lastAddedInput(spectator)

	if peer.stats.lastAckedFrame >= lastInput {
		return
	}
	send := func(msg *inputMsg) {
		m.tmp = netData{addr: peer.address, pkt: netPacket{
			header: msgHeader{typ: typ, magic: peer.sessionMagic}, body: msg,
		}}
		m.sendDataTo(&m.tmp, host)
	}
	if peer.cache.valid(peer.stats.lastAckedFrame, lastInput) {
		// nothing new to send, rate limit the resend.
		now := m.now()
		if peer.lastInputSendTime+inputRetryIntervalMs > now {
			return
		}
		for _, msg := range peer.cache.packets {
			send(msg)
		}
		peer.lastInputSendTime = now
		return
	}

	startFrame := max(peer.stats.lastAckedFrame+1, oldest)
	startIdx := int(startFrame - oldest)
	count := qSize - startIdx
	if count <= 0 {
		return
	}
	stride := m.inputSize
	if spectator {
		stride *= numPlayers
	}
	// the cached messages were already sent, reuse them and their buffers.
	n := 0
	for begin := startIdx; begin < startIdx+count; begin += perPacket {
		end := min(startIdx+count, begin+perPacket)
		if n == len(peer.cache.pool) {
			peer.cache.pool = append(peer.cache.pool, &inputMsg{})
		}
		msg := peer.cache.pool[n]
		n++
		raw := m.packRaw[:0]
		if spectator {
			for i := begin; i < end; i++ {
				raw = append(raw, queue.at(i)...)
			}
		} else {
			for _, local := range m.locals {
				pq := &m.playerQueues[local.handle]
				for i := begin; i < end; i++ {
					raw = append(raw, pq.at(i)...)
				}
			}
		}
		m.packRaw = raw
		packed, compressed := packInputsInto(&m.packScratch, raw, stride)
		*msg = inputMsg{
			startFrame: oldest + Frame(begin),
			inputCount: uint16(end - begin),
			totalSize:  uint16(len(packed)),
			compressed: compressed,
			inputs:     append(msg.inputs[:0], packed...),
		}
		send(msg)
	}
	peer.cache.packets = peer.cache.pool[:n]
	peer.lastInputSendTime = m.now()
	peer.cache.lastAckedFrame = peer.stats.lastAckedFrame
	peer.cache.lastInputFrame = lastInput
}
