package gekkonet

import (
	"slices"
	"time"
)

const healthCheckInterval Frame = 16

// GameSession is a session for active players. Without remote players it
// runs locally; with remote players it runs rollback (or lockstep when the
// prediction window is 0) netcode over a [NetAdapter].
type GameSession struct {
	started          bool
	lastSavedFrame   Frame
	lastSentHealth   Frame
	runaheadStart    Frame
	runaheadFrames   uint8
	predictionWindow uint8
	healthFrame      Frame
	healthCaptured   bool

	disconnectedInput []byte
	inputScratch      []byte
	spectatorScratch  []byte

	config  Config
	sync    syncSystem
	host    NetAdapter
	msg     *messageSystem
	storage stateStorage
	events  gameEventSystem
	replay  replaySystem

	spectatorState *stateEntry
	healthState    *stateEntry

	// with limited saving, the confirmed frames a recording wants checksums of.
	checksumStates      []*stateEntry
	checksumCaptures    int
	lastChecksumCapture Frame

	healthMatches []healthMatch

	rollback struct {
		count, lastFrames, maxFrames, stalls uint32
		totalFrames                          uint64
	}
}

// NewGameSession creates a game session.
func NewGameSession(cfg Config) (*GameSession, error) {
	return newGameSession(cfg, monotonicMillis)
}

func newGameSession(cfg Config, now clock) (*GameSession, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.MaxInputPredictionWindow = min(cfg.MaxInputPredictionWindow, defaultInputBufferSize/2)
	g := &GameSession{
		lastSavedFrame:      NullFrame - 1,
		lastSentHealth:      NullFrame,
		runaheadStart:       NullFrame,
		lastChecksumCapture: NullFrame,
		config:              cfg,
		predictionWindow:    cfg.MaxInputPredictionWindow,
	}
	g.replay.reset()
	g.sync.init(cfg.NumPlayers, cfg.InputSize, defaultInputBufferSize)
	g.msg = newMessageSystem(now, cfg.NumPlayers, cfg.InputSize, cfg.StateSize, false)
	g.events.init(cfg.InputSize * uint32(cfg.NumPlayers))
	g.storage.init(uint32(cfg.MaxInputPredictionWindow), cfg.StateSize, cfg.LimitedSaving)
	g.spectatorState = newStateEntry(cfg.StateSize)
	g.healthState = newStateEntry(cfg.StateSize)
	g.disconnectedInput = make([]byte, cfg.InputSize)
	g.inputScratch = make([]byte, cfg.InputSize)
	g.spectatorScratch = make([]byte, int(cfg.InputSize)*int(cfg.NumPlayers))
	return g, nil
}

// Config returns the configuration of the session.
func (g *GameSession) Config() Config { return g.config }

// SetNetAdapter sets the adapter the session sends and receives packets with.
func (g *GameSession) SetNetAdapter(adapter NetAdapter) { g.host = adapter }

// SetRunahead simulates the given amount of frames ahead every update and
// rewinds them on the next one, which hides local input delay.
func (g *GameSession) SetRunahead(frames uint8) { g.runaheadFrames = frames }

// SetInputPredictionWindow sets how many frames the session may predict
// ahead of its remote players, clamped to MaxInputPredictionWindow. A window
// of 0 stops predicting but still corrects earlier mispredictions. It has no
// effect on lockstep sessions.
func (g *GameSession) SetInputPredictionWindow(window uint8) {
	if g.isLockstep() {
		return
	}
	g.predictionWindow = min(window, g.config.MaxInputPredictionWindow)
	for _, r := range g.msg.remotes {
		g.sync.setPredictionWindow(r.handle, g.predictionWindow)
	}
}

// SetLocalDelay holds the input of a local player back by delay frames,
// trading input lag for fewer mispredictions.
func (g *GameSession) SetLocalDelay(player int, delay uint8) {
	for _, l := range g.msg.locals {
		if l.handle == player {
			g.sync.setLocalDelay(player, delay)
		}
	}
}

// AddLocalPlayer adds a player playing on this machine and returns its handle.
func (g *GameSession) AddLocalPlayer() (int, error) {
	return g.addPlayer(LocalPlayer, "")
}

// AddRemotePlayer adds a player playing on the peer at addr and returns its
// handle. Several players may share an address.
func (g *GameSession) AddRemotePlayer(addr Address) (int, error) {
	if addr == "" {
		return -1, ErrAddressRequired
	}
	return g.addPlayer(RemotePlayer, addr)
}

func (g *GameSession) addPlayer(typ PlayerType, addr Address) (int, error) {
	if g.started {
		return -1, ErrSessionStarted
	}
	if len(g.msg.locals)+len(g.msg.remotes) >= int(g.config.NumPlayers) {
		return -1, ErrSessionFull
	}
	handle := len(g.msg.locals) + len(g.msg.remotes)
	if typ == LocalPlayer {
		g.msg.locals = append(g.msg.locals, newPlayer(handle, typ, addr))
	} else {
		g.msg.remotes = append(g.msg.remotes, newPlayer(handle, typ, addr))
		g.sync.setPredictionWindow(handle, g.predictionWindow)
	}
	return handle, nil
}

// AddSpectator adds a spectator at addr and returns its handle. Spectators
// joining after the session started receive a saved state first, which
// requires a nonzero StateSize.
func (g *GameSession) AddSpectator(addr Address) (int, error) {
	if addr == "" {
		return -1, ErrAddressRequired
	}
	if g.started && g.config.StateSize == 0 {
		return -1, ErrStateSizeNeeded
	}
	// disconnected spectators no longer occupy a slot.
	g.msg.reclaimDisconnectedSpectators()
	if len(g.msg.spectators) >= int(g.config.MaxSpectators) {
		return -1, ErrSessionFull
	}
	handle := int(g.config.NumPlayers)
	end := int(g.config.NumPlayers) + int(g.config.MaxSpectators)
	for ; handle < end; handle++ {
		if !slices.ContainsFunc(g.msg.spectators, func(p *player) bool { return p.handle == handle }) {
			break
		}
	}
	s := newPlayer(handle, Spectator, addr)
	s.requiresSpectatorState = g.started
	s.spectatorStateAcked = !g.started
	g.msg.spectators = append(g.msg.spectators, s)
	return handle, nil
}

// DisconnectActor disconnects an actor. Disconnecting a remote actor drops
// every actor sharing its address; disconnecting a local player leaves the
// session, dropping every remote actor and spectator.
func (g *GameSession) DisconnectActor(handle int) bool {
	if !g.msg.disconnectActor(handle) {
		return false
	}
	// flush right away so the disconnect is sent even without another update.
	if g.host != nil {
		g.msg.sendPendingOutput(g.host)
	}
	return true
}

// SetDisconnectTimeout sets how long an actor may stay silent before it is
// disconnected. 0 disables automatic disconnects. Defaults to 5 seconds.
func (g *GameSession) SetDisconnectTimeout(timeout time.Duration) {
	g.msg.disconnectTimeout = uint64(timeout.Milliseconds())
}

// AddLocalInput hands the input of a local player to the session, once per
// player per frame. input must be InputSize bytes.
func (g *GameSession) AddLocalInput(player int, input []byte) {
	if len(input) < int(g.config.InputSize) {
		return
	}
	for _, l := range g.msg.locals {
		if l.handle == player {
			g.sync.addLocalInput(player, input)
			break
		}
	}
}

// Update advances the session and returns the events the game has to handle.
func (g *GameSession) Update() []*GameEvent {
	g.msg.events.reset()
	g.poll()
	g.events.clear()

	if g.allActorsValid() {
		g.events.reset()
		g.sendSessionHealthCheck()
		g.addDisconnectedPlayerInputs()
		g.rewindRunahead()
		g.updateRecording()
		g.handleRollback()
		g.handleSavingConfirmedFrame()
		g.sessionIntegrityCheck()
		g.captureSpectatorState()

		if g.shouldStallAdvance() || !g.events.addAdvance(&g.sync, false, g.runaheadFrames > 0) {
			g.rollback.stalls++
		} else {
			if !g.config.LimitedSaving {
				g.events.addSave(&g.sync, &g.storage, &g.lastSavedFrame)
			}
			g.captureHealthState(g.sync.currentFrame)
			g.captureChecksumState(g.sync.currentFrame)
			g.sync.incrementFrame()
		}
		g.handleRunahead()
	}
	return g.events.events
}

// Events returns the session events raised by the last Update or
// NetworkPoll.
func (g *GameSession) Events() []SessionEvent { return g.msg.events.recent() }

// FramesAhead returns how many frames this session runs ahead of its
// slowest remote player, input delay included. Games usually slow down
// slightly while it is above 1.
func (g *GameSession) FramesAhead() float32 {
	if !g.started {
		return 0
	}
	found := false
	var ahead float32
	for _, r := range g.msg.remotes {
		if r.status == statusConnected {
			adv := r.adv.average()
			if !found || adv > ahead {
				ahead = adv
			}
			found = true
		}
	}
	return ahead
}

// NetworkStats returns the network stats of a remote player or spectator.
func (g *GameSession) NetworkStats(handle int) NetworkStats {
	for actor := range g.msg.actors {
		if actor.handle == handle {
			return actor.stats.snapshot(g.msg.now())
		}
	}
	return NetworkStats{}
}

// RollbackStats returns the rollback stats of the session.
func (g *GameSession) RollbackStats() RollbackStats {
	s := RollbackStats{
		TotalCount:  g.rollback.count,
		LastFrames:  g.rollback.lastFrames,
		MaxFrames:   g.rollback.maxFrames,
		TotalStalls: g.rollback.stalls,
	}
	if g.rollback.count > 0 {
		s.AvgFrames = float32(g.rollback.totalFrames) / float32(g.rollback.count)
	}
	return s
}

// NetworkPoll sends and receives packets without advancing the session.
func (g *GameSession) NetworkPoll() { g.poll() }

// StartRecording implements [Recorder].
func (g *GameSession) StartRecording(saveInitialState, disableCompression bool) error {
	g.checksumCaptures = 0
	g.lastChecksumCapture = NullFrame
	return g.replay.startRecording(g.config, g.sync.currentFrame, saveInitialState, disableCompression)
}

// StopRecording implements [Recorder].
func (g *GameSession) StopRecording() []byte {
	g.flushRecording()
	return g.replay.stopRecording()
}

// PeekRecording implements [Recorder].
func (g *GameSession) PeekRecording() []byte {
	g.flushRecording()
	return g.replay.peekRecording()
}

// RecordChecksums implements [Recorder].
func (g *GameSession) RecordChecksums(interval uint32) error {
	return g.replay.setChecksumInterval(interval)
}

// SetReplayUserData implements [Recorder].
func (g *GameSession) SetReplayUserData(data []byte) error {
	return g.replay.setUserData(data)
}

func (g *GameSession) flushRecording() {
	// the game handled the events of the last update by now.
	if g.replay.isRecording() && !g.replay.needsStateNow() {
		g.replay.recordInputs(&g.sync)
		g.recordConfirmedChecksums()
	}
}

func (g *GameSession) updateRecording() {
	if !g.replay.isRecording() {
		return
	}
	if g.replay.needsStateNow() {
		g.recordInitialState()
	}
	g.replay.recordInputs(&g.sync)
	g.recordConfirmedChecksums()
}

func (g *GameSession) recordConfirmedChecksums() {
	if g.config.LimitedSaving {
		for i := range g.checksumCaptures {
			e := g.checksumStates[i]
			g.replay.recordChecksum(e.frame, e.checksum)
		}
		g.checksumCaptures = 0
		return
	}
	// a saved frame is final once its inputs are confirmed and no rollback
	// is pending before it.
	upTo := min(g.confirmedFrame(), g.sync.currentFrame-1)
	if incorrect := g.sync.minIncorrectFrame(); incorrect != NullFrame {
		upTo = min(upTo, incorrect-1)
	}
	g.replay.recordChecksums(&g.storage, upTo)
}

func (g *GameSession) recordInitialState() {
	current := g.sync.currentFrame
	confirmed := g.confirmedFrame()
	incorrect := g.sync.minIncorrectFrame()
	stored := confirmed
	if incorrect != NullFrame {
		stored = min(stored, incorrect-1)
	}
	if g.config.LimitedSaving {
		stored = min(stored, g.lastSavedFrame)
	}
	if stored >= 0 {
		if saved := g.storage.get(stored); saved.frame == stored && len(saved.state) > 0 {
			g.replay.recordState(saved.state, stored)
			return
		}
	}
	if current-1 > confirmed || incorrect != NullFrame {
		return
	}
	g.events.addStateSave(current-1, g.replay.pendingStateEntry(), false)
}

func (g *GameSession) captureChecksumState(frame Frame) {
	// without limited saving the rollback saves already hold every frame.
	if !g.config.LimitedSaving || frame <= g.lastChecksumCapture ||
		frame > g.confirmedFrame() || !g.replay.wantsChecksum(frame) {
		return
	}
	if g.checksumCaptures == len(g.checksumStates) {
		g.checksumStates = append(g.checksumStates, newStateEntry(g.config.StateSize))
	}
	g.events.addStateSave(frame, g.checksumStates[g.checksumCaptures], false)
	g.checksumCaptures++
	g.lastChecksumCapture = frame
}

func (g *GameSession) handleSavingConfirmedFrame() {
	if !g.confirmedSaveDue() {
		return
	}
	confirmed := g.confirmedFrame()
	current := g.sync.currentFrame
	syncFrame := g.lastSavedFrame
	toSave := min(current-1, confirmed)

	g.sync.currentFrame = syncFrame
	g.events.addLoad(&g.sync, &g.storage)
	g.sync.incrementFrame()
	for f := syncFrame + 1; f < current; f++ {
		g.events.addAdvance(&g.sync, true, false)
		if f == toSave {
			g.events.addSave(&g.sync, &g.storage, &g.lastSavedFrame)
		}
		g.captureHealthState(f)
		g.captureChecksumState(f)
		g.sync.incrementFrame()
	}
}

// desyncChecking reports whether checksums are exchanged. Sessions without
// remote players have nobody to compare with.
func (g *GameSession) desyncChecking() bool {
	return g.config.DesyncDetection && len(g.msg.remotes) > 0
}

func (g *GameSession) sendSessionHealthCheck() {
	if !g.desyncChecking() {
		return
	}
	var confirmed Frame
	var checksum uint32
	if g.config.LimitedSaving {
		if !g.healthCaptured {
			g.skipUnreachableHealthFrame()
			return
		}
		confirmed = g.healthState.frame
		checksum = g.healthState.checksum
		g.healthCaptured = false
		g.healthFrame = confirmed + healthCheckInterval
		g.skipUnreachableHealthFrame()
	} else {
		confirmed = g.sync.currentFrame - Frame(g.config.MaxInputPredictionWindow) - 1
		if confirmed <= NullFrame || confirmed <= g.lastSentHealth {
			return
		}
		checksum = g.storage.get(confirmed).checksum
	}
	g.lastSentHealth = confirmed
	g.msg.localHealth.put(confirmed, checksum)
	g.msg.sendSessionHealth(confirmed, checksum)
}

func (g *GameSession) captureHealthState(frame Frame) {
	if !g.desyncChecking() || !g.config.LimitedSaving || g.healthCaptured ||
		frame != g.healthFrame || frame > g.confirmedFrame() {
		return
	}
	g.events.addStateSave(frame, g.healthState, false)
	g.healthCaptured = true
}

func (g *GameSession) skipUnreachableHealthFrame() {
	current := g.sync.currentFrame
	resimulates := !g.isLockstep() && !g.isPlayingLocally()
	if g.healthFrame >= current || (resimulates && g.healthFrame > g.lastSavedFrame) {
		return
	}
	g.healthFrame = current + (healthCheckInterval-current%healthCheckInterval)%healthCheckInterval
}

func (g *GameSession) sessionIntegrityCheck() {
	if !g.desyncChecking() {
		return
	}
	// only the few frames the remotes reported need checking; matched ones
	// are removed, so the remote maps stay tiny.
	matches := g.healthMatches[:0]
	for i, p := range g.msg.remotes {
		for f, remote := range p.sessionHealth {
			if local, ok := g.msg.localHealth.get(f, g.lastSentHealth); ok {
				matches = append(matches, healthMatch{frame: f, remote: i, local: local, remoteSum: remote})
			}
		}
	}
	// report in frame order, then remote order, like a sorted walk would.
	slices.SortFunc(matches, func(a, b healthMatch) int {
		if a.frame != b.frame {
			return int(a.frame - b.frame)
		}
		return a.remote - b.remote
	})
	for _, m := range matches {
		p := g.msg.remotes[m.remote]
		if m.remoteSum != m.local {
			g.msg.events.desyncDetected(m.frame, p.handle, m.local, m.remoteSum)
		}
		delete(p.sessionHealth, m.frame)
	}
	g.healthMatches = matches
}

type healthMatch struct {
	frame            Frame
	remote           int
	local, remoteSum uint32
}

func (g *GameSession) addDisconnectedPlayerInputs() {
	current := g.sync.currentFrame
	for _, p := range g.msg.remotes {
		if p.status != statusDisconnected {
			continue
		}
		h := p.handle
		discFrame := p.disconnectFrame
		q := &g.msg.playerQueues[h]
		lastAdded := q.lastAdded
		oldest := q.oldest()
		// when a claim raised the agreed frame, replace the neutral inputs the
		// session already used with the real ones so a rollback corrects it.
		if p.appliedDisconnectFrame != maxFrame && p.appliedDisconnectFrame < discFrame {
			raisedUpTo := min(discFrame, g.sync.lastReceivedFrom(h))
			for f := p.appliedDisconnectFrame + 1; f <= raisedUpTo; f++ {
				if f >= oldest && f <= lastAdded {
					g.sync.overwriteInput(h, q.frame(f), f)
				}
			}
		}
		p.appliedDisconnectFrame = discFrame
		// use the inputs held up to the agreed frame, neutral input afterwards.
		for f := g.sync.lastReceivedFrom(h) + 1; f <= current; f++ {
			if f <= discFrame && f >= oldest && f <= lastAdded {
				g.sync.addRemoteInput(h, q.frame(f), f)
			} else {
				g.sync.addRemoteInput(h, g.disconnectedInput, f)
			}
		}
	}
}

func (g *GameSession) sendSpectatorInputs() {
	// without spectator slots nobody can consume the spectator queue.
	if g.config.MaxSpectators == 0 {
		return
	}
	confirmed := g.confirmedFrame()
	for f := g.msg.lastAddedInput(true) + 1; f <= confirmed; f++ {
		if !g.sync.spectatorInputs(g.spectatorScratch, f) {
			break
		}
		g.msg.addSpectatorInput(f, g.spectatorScratch)
	}
}

func (g *GameSession) prepareSpectatorStates() {
	if !g.started || g.config.StateSize == 0 {
		return
	}
	oldestInput := g.msg.oldestSpectatorInput()
	for _, s := range g.msg.spectators {
		if s.status != statusConnected || !s.requiresSpectatorState || s.spectatorStateAcked {
			continue
		}
		tooOld := s.spectatorStateConfigured && s.spectatorStateFrame+1 < oldestInput
		if s.spectatorStateConfigured && !tooOld {
			continue
		}
		// states from the earliest mispredicted frame on are not rolled back yet.
		newestCorrect := g.confirmedFrame()
		if incorrect := g.sync.minIncorrectFrame(); incorrect != NullFrame {
			newestCorrect = min(newestCorrect, incorrect-1)
		}
		stateFrame := newestCorrect
		oldestState := max(-1, stateFrame-Frame(g.config.MaxInputPredictionWindow)-1)
		if g.config.LimitedSaving {
			stateFrame = g.lastSavedFrame
			oldestState = stateFrame
		}
		var state *stateEntry
		for f := stateFrame; f >= oldestState; f-- {
			c := g.storage.get(f)
			if c.frame == f && len(c.state) > 0 && uint32(len(c.state)) <= g.config.StateSize {
				stateFrame = f
				state = c
				break
			}
		}
		confirmed := g.confirmedFrame()
		ss := g.spectatorState
		if ss.frame >= oldestState && ss.frame <= confirmed && len(ss.state) > 0 &&
			uint32(len(ss.state)) <= g.config.StateSize && (state == nil || ss.frame > stateFrame) {
			stateFrame = ss.frame
			state = ss
		}
		if state == nil || stateFrame+1 < oldestInput ||
			(s.spectatorStateConfigured && stateFrame <= s.spectatorStateFrame) {
			continue
		}
		g.msg.setSpectatorState(s.handle, stateFrame, state.state)
	}
}

func (g *GameSession) captureSpectatorState() {
	if g.config.StateSize == 0 {
		return
	}
	oldestInput := g.msg.oldestSpectatorInput()
	needed := false
	for _, s := range g.msg.spectators {
		if s.status != statusConnected || !s.requiresSpectatorState || s.spectatorStateAcked {
			continue
		}
		if !s.spectatorStateConfigured || s.spectatorStateFrame+1 < oldestInput {
			needed = true
			break
		}
	}
	current := g.sync.currentFrame
	stateFrame := min(current-1, g.confirmedFrame())
	if !needed || stateFrame+1 < oldestInput || stateFrame <= g.spectatorState.frame {
		return
	}
	// lockstep and local sessions already sit on the confirmed state.
	if stateFrame == current-1 {
		g.events.addStateSave(stateFrame, g.spectatorState, true)
		return
	}
	// a rollback session may be ahead of its confirmed frame: resimulate from
	// its latest save, capturing the confirmed state along the way.
	syncFrame := g.lastSavedFrame
	if syncFrame >= stateFrame {
		return
	}
	if saved := g.storage.get(syncFrame); saved.frame != syncFrame || len(saved.state) == 0 {
		return
	}
	g.sync.currentFrame = syncFrame
	g.events.addLoad(&g.sync, &g.storage)
	g.sync.incrementFrame()
	for f := syncFrame + 1; f < current; f++ {
		g.events.addAdvance(&g.sync, true, false)
		if f == stateFrame {
			g.events.addStateSave(f, g.spectatorState, true)
		}
		g.captureHealthState(f)
		g.captureChecksumState(f)
		g.sync.incrementFrame()
	}
}

func (g *GameSession) handleRollback() {
	current := g.sync.currentFrame
	if g.lastSavedFrame == NullFrame-1 {
		g.sync.currentFrame = current - 1
		g.events.addSave(&g.sync, &g.storage, &g.lastSavedFrame)
		g.sync.incrementFrame()
	}
	if !g.rollbackPending() {
		return
	}
	current = g.sync.currentFrame
	minIncorrect := g.sync.minIncorrectFrame()
	syncFrame := minIncorrect - 1
	if g.config.LimitedSaving {
		syncFrame = g.lastSavedFrame
	}
	// never keep a save beyond the confirmed frame, a disconnect claim may
	// still change inputs past it.
	toSave := min(current-1, minIncorrect, g.confirmedFrame())

	g.sync.currentFrame = syncFrame
	g.events.addLoad(&g.sync, &g.storage)
	g.sync.incrementFrame()
	for f := syncFrame + 1; f < current; f++ {
		g.events.addAdvance(&g.sync, true, false)
		if !g.config.LimitedSaving || f == toSave {
			g.events.addSave(&g.sync, &g.storage, &g.lastSavedFrame)
		}
		g.captureHealthState(f)
		g.captureChecksumState(f)
		g.sync.incrementFrame()
	}
	resim := uint32(current - syncFrame - 1)
	g.rollback.count++
	g.rollback.lastFrames = resim
	g.rollback.maxFrames = max(g.rollback.maxFrames, resim)
	g.rollback.totalFrames += uint64(resim)
	g.sync.clearIncorrectFramesUpTo(current)
}

func (g *GameSession) poll() {
	if g.host == nil {
		return
	}
	g.msg.handleData(g.host.Receive())
	// existing sessions keep handshaking newly added spectators.
	g.msg.checkStatusActors()
	g.handleReceivedInputs()
	g.sendLocalInputs()
	g.sendSpectatorInputs()
	g.prepareSpectatorStates()
	g.msg.sendNetworkHealth()
	g.msg.sendPendingOutput(g.host)
}

func (g *GameSession) allActorsValid() bool {
	if g.started {
		return true
	}
	if !g.msg.checkStatusActors() {
		return false
	}
	g.msg.events.sessionStarted()
	g.started = true
	return true
}

func (g *GameSession) handleReceivedInputs() {
	for _, r := range g.msg.remotes {
		if r.status != statusConnected {
			continue
		}
		h := r.handle
		q := &g.msg.playerQueues[h]
		minFrame := q.oldest()
		current := g.sync.currentFrame
		delay := Frame(g.minLocalDelay())
		acked := NullFrame
		for f := g.sync.lastReceivedFrom(h) + 1; f <= q.lastAdded; f++ {
			if f < minFrame {
				continue
			}
			g.sync.addRemoteInput(h, q.frame(f), f)
			acked = f
		}
		// acks are cumulative, the newest one covers the frames before it.
		if acked != NullFrame {
			// + delay: each peer then rolls back latency - own delay
			g.msg.sendInputAck(h, acked, int8(current-acked+delay))
		}
	}
}

func (g *GameSession) sendLocalInputs() {
	if len(g.msg.locals) == 0 || !g.started {
		return
	}
	current := g.msg.lastAddedInput(false) + 1
	delay := Frame(g.minLocalDelay())
	for f := current; f <= current+delay; f++ {
		for _, l := range g.msg.locals {
			if !g.sync.localInput(l.handle, g.inputScratch, f) {
				return
			}
			g.msg.addInput(f, l.handle, g.inputScratch, false)
		}
		// record the per peer advantage once per game frame
		if f == current {
			cf := g.sync.currentFrame
			for _, r := range g.msg.remotes {
				if r.status == statusConnected {
					r.adv.localAdv = int8(cf - g.sync.lastReceivedFrom(r.handle) + delay)
					r.adv.update(f)
				}
			}
		}
	}
}

func (g *GameSession) minLocalDelay() uint8 {
	m := uint8(255)
	for _, l := range g.msg.locals {
		m = min(m, g.sync.localDelay(l.handle))
	}
	return m
}

func (g *GameSession) isPlayingLocally() bool {
	return len(g.msg.remotes) == 0 && len(g.msg.locals) > 0
}

func (g *GameSession) isLockstep() bool { return g.config.MaxInputPredictionWindow == 0 }

func (g *GameSession) rollbackPending() bool {
	if g.isLockstep() || g.isPlayingLocally() {
		return false
	}
	return g.sync.minIncorrectFrame() != NullFrame
}

func (g *GameSession) confirmedSaveDue() bool {
	if g.isLockstep() || !g.config.LimitedSaving || g.isPlayingLocally() {
		return false
	}
	return g.sync.currentFrame-(g.lastSavedFrame+1) > Frame(g.config.MaxInputPredictionWindow)
}

func (g *GameSession) confirmedFrame() Frame {
	// hold back confirmation while a disconnected players inputs may still grow.
	return min(g.msg.disconnectHoldFrame(), g.sync.minReceivedFrame())
}

func (g *GameSession) shouldStallAdvance() bool {
	// while disconnect claims are settling a peer may still carry more
	// inputs, dont outrun what the session can roll back to.
	hold := g.msg.disconnectHoldFrame()
	if hold == maxFrame {
		return false
	}
	return g.sync.currentFrame-hold > Frame(g.predictionWindow)
}

func (g *GameSession) rewindRunahead() {
	if g.runaheadStart == NullFrame {
		return
	}
	g.runaheadStart = NullFrame
	// a rollback or confirmed save will load and resimulate this frame.
	if g.rollbackPending() || g.confirmedSaveDue() {
		return
	}
	g.events.addRunaheadLoad(&g.storage)
}

func (g *GameSession) handleRunahead() {
	if (g.isLockstep() && !g.isPlayingLocally()) || g.runaheadFrames == 0 {
		return
	}
	g.runaheadStart = g.sync.currentFrame
	g.events.addRunaheadSave(&g.sync, &g.storage)
	g.sync.setRunaheadMode(true)
	for i := range g.runaheadFrames {
		display := i == g.runaheadFrames-1
		if !g.events.addAdvance(&g.sync, false, !display) {
			break
		}
		g.sync.incrementFrame()
	}
	g.sync.setRunaheadMode(false)
	// back to the real frame so local input and networking see the right one.
	g.sync.currentFrame = g.runaheadStart
}
