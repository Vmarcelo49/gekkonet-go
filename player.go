package gekkonet

import "math"

const (
	disconnectTimeoutMs  = 5000
	disconnectMsgDelayMs = 200
	disconnectClaimHold  = 2000
	syncMsgDelayMs       = 200
	netCheckDelayMs      = 500
	inputRetryIntervalMs = 200
	rttHistorySize       = 10
)

type netStats struct {
	lastAckedFrame      Frame
	lastSentSyncMessage uint64
	lastReceivedMessage uint64
	lastReceivedFrame   uint64
	kbSentPerSec        float32
	kbReceivedPerSec    float32
	bytesSentAccum      uint32
	bytesReceivedAccum  uint32
	lastBandwidthUpdate uint64
	rtt                 []uint16
}

func (n *netStats) addRTT(ms uint16) {
	n.rtt = append(n.rtt, ms)
	if len(n.rtt) > rttHistorySize {
		n.rtt = append(n.rtt[:0], n.rtt[len(n.rtt)-rttHistorySize:]...)
	}
}

func (n *netStats) updateBandwidth(now uint64) {
	if n.lastBandwidthUpdate == 0 {
		n.lastBandwidthUpdate = now
		return
	}
	elapsed := now - n.lastBandwidthUpdate
	if elapsed >= 1000 {
		n.kbSentPerSec = (float32(n.bytesSentAccum) * 1000 / float32(elapsed)) / 1024
		n.kbReceivedPerSec = (float32(n.bytesReceivedAccum) * 1000 / float32(elapsed)) / 1024
		n.bytesSentAccum = 0
		n.bytesReceivedAccum = 0
		n.lastBandwidthUpdate = now
	}
}

func (n *netStats) jitter() float32 {
	if len(n.rtt) < 2 {
		return 0
	}
	var sum float32
	for i := 1; i < len(n.rtt); i++ {
		sum += float32(math.Abs(float64(n.rtt[i]) - float64(n.rtt[i-1])))
	}
	return sum / float32(len(n.rtt)-1)
}

func (n *netStats) avgRTT() float32 {
	if len(n.rtt) == 0 {
		return 0
	}
	var sum float32
	for _, v := range n.rtt {
		sum += float32(v)
	}
	return sum / float32(len(n.rtt))
}

func (n *netStats) lastRTT() uint16 {
	if len(n.rtt) == 0 {
		return 0
	}
	return n.rtt[len(n.rtt)-1]
}

func (n *netStats) snapshot(now uint64) NetworkStats {
	n.updateBandwidth(now)
	return NetworkStats{
		KBSent:     n.kbSentPerSec,
		KBReceived: n.kbReceivedPerSec,
		LastPing:   n.lastRTT(),
		Jitter:     n.jitter(),
		AvgPing:    n.avgRTT(),
	}
}

const advantageHistorySize = 26

type advantageHistory struct {
	localAdv, remoteAdv int8
	local, remote       [advantageHistorySize]int8
}

func (a *advantageHistory) update(frame Frame) {
	idx := max(frame, 0) % advantageHistorySize
	a.local[idx] = a.localAdv
	a.remote[idx] = a.remoteAdv
}

func (a *advantageHistory) average() float32 {
	var sl, sr float32
	for i := range advantageHistorySize {
		sl += float32(a.local[i])
		sr += float32(a.remote[i])
	}
	// halved: each peer corrects its share of the gap
	return (sl/advantageHistorySize - sr/advantageHistorySize) / 2
}

type playerStatus int

const (
	statusInitiating playerStatus = iota
	statusConnected
	statusDisconnected
)

type inputCache struct {
	lastAckedFrame Frame
	lastInputFrame Frame
	packets        []*inputMsg
	// pool keeps the messages of earlier caches for reuse.
	pool []*inputMsg
}

func (c *inputCache) valid(ack, lastInput Frame) bool {
	return len(c.packets) > 0 && c.lastAckedFrame == ack && c.lastInputFrame == lastInput
}

type player struct {
	handle       int
	typ          PlayerType
	status       playerStatus
	syncNum      uint8
	sessionMagic uint16
	stats        netStats
	address      Address // empty when the actor has none

	sessionHealth map[Frame]uint32
	cache         inputCache

	lastInputSendTime     uint64
	disconnectMsgsLeft    uint8
	lastDisconnectMsgTime uint64

	// late spectators load this state before the host sends inputs.
	requiresSpectatorState     bool
	spectatorStateConfigured   bool
	spectatorStateAcked        bool
	spectatorStateFrame        Frame
	spectatorState             []byte
	lastSpectatorStateSendTime uint64

	// the disconnect frames this peer last claimed per disconnected player.
	peerClaims map[int]Frame
	// the disconnect frames we last claimed towards this peer.
	peerClaimsSent map[int]Frame
	// the agreed frame after which this players inputs are voided.
	disconnectFrame Frame
	// the disconnect frame the inputs fed to the session are based on.
	appliedDisconnectFrame Frame

	lastClaimSentTime  uint64
	lastClaimRaiseTime uint64

	adv advantageHistory
}

func newPlayer(handle int, typ PlayerType, addr Address) *player {
	p := &player{
		handle:                 handle,
		typ:                    typ,
		address:                addr,
		status:                 statusInitiating,
		sessionHealth:          map[Frame]uint32{},
		peerClaims:             map[int]Frame{},
		peerClaimsSent:         map[int]Frame{},
		spectatorStateAcked:    true,
		spectatorStateFrame:    NullFrame,
		disconnectFrame:        maxFrame,
		appliedDisconnectFrame: maxFrame,
		cache:                  inputCache{lastAckedFrame: -1, lastInputFrame: -1},
	}
	p.stats.lastAckedFrame = -1
	if typ == LocalPlayer {
		p.status = statusConnected
	}
	return p
}

// sameAddress mirrors NetAddress::Equals: two empty addresses are equal.
func (p *player) sameAddress(addr Address) bool { return p.address == addr }
