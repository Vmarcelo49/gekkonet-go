package gekkonet

import "time"

const (
	defaultDisconnectTimeout = 5 * time.Second
	disconnectMsgDelay       = 200 * time.Millisecond
	disconnectClaimHold      = 2 * time.Second
	syncMsgDelay             = 200 * time.Millisecond
	netCheckDelay            = 500 * time.Millisecond
	inputRetryInterval       = 200 * time.Millisecond
	rttHistorySize           = 10
)

type netStats struct {
	lastAckedFrame      Frame
	lastSentSyncMessage time.Duration
	lastReceivedMessage time.Duration
	lastReceivedFrame   time.Duration
	kbSentPerSec        float64
	kbReceivedPerSec    float64
	bytesSentAccum      int
	bytesReceivedAccum  int
	lastBandwidthUpdate time.Duration
	rtt                 []time.Duration
}

func (n *netStats) addRTT(rtt time.Duration) {
	n.rtt = append(n.rtt, rtt)
	if len(n.rtt) > rttHistorySize {
		n.rtt = append(n.rtt[:0], n.rtt[len(n.rtt)-rttHistorySize:]...)
	}
}

func (n *netStats) updateBandwidth(now time.Duration) {
	if n.lastBandwidthUpdate == 0 {
		n.lastBandwidthUpdate = now
		return
	}
	elapsed := now - n.lastBandwidthUpdate
	if elapsed >= time.Second {
		n.kbSentPerSec = float64(n.bytesSentAccum) / elapsed.Seconds() / 1024
		n.kbReceivedPerSec = float64(n.bytesReceivedAccum) / elapsed.Seconds() / 1024
		n.bytesSentAccum = 0
		n.bytesReceivedAccum = 0
		n.lastBandwidthUpdate = now
	}
}

func (n *netStats) jitter() time.Duration {
	if len(n.rtt) < 2 {
		return 0
	}
	var sum time.Duration
	for i := 1; i < len(n.rtt); i++ {
		sum += (n.rtt[i] - n.rtt[i-1]).Abs()
	}
	return sum / time.Duration(len(n.rtt)-1)
}

func (n *netStats) avgRTT() time.Duration {
	if len(n.rtt) == 0 {
		return 0
	}
	var sum time.Duration
	for _, v := range n.rtt {
		sum += v
	}
	return sum / time.Duration(len(n.rtt))
}

func (n *netStats) lastRTT() time.Duration {
	if len(n.rtt) == 0 {
		return 0
	}
	return n.rtt[len(n.rtt)-1]
}

func (n *netStats) snapshot(now time.Duration) NetworkStats {
	n.updateBandwidth(now)
	return NetworkStats{
		LastPing:         n.lastRTT(),
		AvgPing:          n.avgRTT(),
		Jitter:           n.jitter(),
		KBSentPerSec:     n.kbSentPerSec,
		KBReceivedPerSec: n.kbReceivedPerSec,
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

func (a *advantageHistory) average() float64 {
	var sl, sr float64
	for i := range advantageHistorySize {
		sl += float64(a.local[i])
		sr += float64(a.remote[i])
	}
	// halved: each peer corrects its share of the gap
	return (sl/advantageHistorySize - sr/advantageHistorySize) / 2
}

// actorKind is the role of an actor in a session.
type actorKind uint8

const (
	localPlayer actorKind = iota
	remotePlayer
	spectatorActor
)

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
	kind         actorKind
	status       playerStatus
	syncNum      uint8
	sessionMagic uint16
	stats        netStats
	address      Address // empty when the actor has none

	sessionHealth map[Frame]uint32
	cache         inputCache

	lastInputSendTime     time.Duration
	disconnectMsgsLeft    uint8
	lastDisconnectMsgTime time.Duration

	// late spectators load this state before the host sends inputs.
	requiresSpectatorState     bool
	spectatorStateConfigured   bool
	spectatorStateAcked        bool
	spectatorStateFrame        Frame
	spectatorState             []byte
	lastSpectatorStateSendTime time.Duration

	// the disconnect frames this peer last claimed per disconnected player.
	peerClaims map[int]Frame
	// the disconnect frames we last claimed towards this peer.
	peerClaimsSent map[int]Frame
	// the agreed frame after which the inputs of this player are voided.
	disconnectFrame Frame
	// the disconnect frame the inputs fed to the session are based on.
	appliedDisconnectFrame Frame

	lastClaimSentTime  time.Duration
	lastClaimRaiseTime time.Duration

	adv advantageHistory
}

func newPlayer(handle int, kind actorKind, addr Address) *player {
	p := &player{
		handle:                 handle,
		kind:                   kind,
		address:                addr,
		status:                 statusInitiating,
		sessionHealth:          map[Frame]uint32{},
		peerClaims:             map[int]Frame{},
		peerClaimsSent:         map[int]Frame{},
		spectatorStateAcked:    true,
		spectatorStateFrame:    nullFrame,
		disconnectFrame:        maxFrame,
		appliedDisconnectFrame: maxFrame,
		cache:                  inputCache{lastAckedFrame: -1, lastInputFrame: -1},
	}
	p.stats.lastAckedFrame = -1
	if kind == localPlayer {
		p.status = statusConnected
	}
	return p
}

// sameAddress reports whether the actor is reached at addr.
func (p *player) sameAddress(addr Address) bool { return p.address == addr }
