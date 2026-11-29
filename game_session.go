package gekkonet

import (
	"fmt"
	"slices"
	"time"
)

const healthCheckInterval Frame = 16

// GameSession is a session for active players. Without remote players it
// runs locally; with remote players it runs rollback (or lockstep when the
// prediction window is 0) netcode over a [NetAdapter]. Create it with
// [NewGameSession]; the zero value is not usable.
type GameSession struct {
	started          bool
	lastSavedFrame   Frame
	lastSentHealth   Frame
	runaheadStart    Frame
	runaheadFrames   int
	predictionWindow int
	healthFrame      Frame
	healthCaptured   bool

	disconnectedInput []byte
	inputScratch      []byte
	spectatorScratch  []byte

	config Config
	in     inputSync
	host   NetAdapter
	proto  *protocol
	states stateRing
	events eventQueue
	rec    recorder

	spectatorState *stateEntry
	healthState    *stateEntry

	// with limited saving, the confirmed frames a recording wants checksums of.
	checksumStates      []*stateEntry
	checksumCaptures    int
	lastChecksumCapture Frame

	healthMatches []healthMatch

	rollback struct {
		count, lastFrames, maxFrames, stalls, totalFrames int
	}
}

// NewGameSession creates a game session.
func NewGameSession(cfg Config) (*GameSession, error) {
	return newGameSession(cfg, monotonicClock)
}

func newGameSession(cfg Config, now clock) (*GameSession, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &GameSession{
		lastSavedFrame:      nullFrame - 1,
		lastSentHealth:      nullFrame,
		runaheadStart:       nullFrame,
		lastChecksumCapture: nullFrame,
		config:              cfg,
		predictionWindow:    cfg.PredictionWindow,
		rec:                 newRecorder(),
		in:                  newInputSync(cfg.NumPlayers, cfg.InputSize, defaultInputBufferSize),
		proto:               newProtocol(now, cfg.NumPlayers, cfg.InputSize, cfg.StateSize, false),
		events:              newEventQueue(cfg.frameInputSize()),
		states:              newStateRing(cfg.PredictionWindow, cfg.StateSize, cfg.LimitedSaving),
		spectatorState:      newStateEntry(cfg.StateSize),
		healthState:         newStateEntry(cfg.StateSize),
		disconnectedInput:   make([]byte, cfg.InputSize),
		inputScratch:        make([]byte, cfg.InputSize),
		spectatorScratch:    make([]byte, cfg.frameInputSize()),
	}, nil
}

// Config returns the configuration of the session.
func (g *GameSession) Config() Config { return g.config }

// SetNetAdapter sets the adapter the session sends and receives packets with.
func (g *GameSession) SetNetAdapter(adapter NetAdapter) { g.host = adapter }

// SetRunahead simulates the given number of frames ahead every update, at
// most [MaxRunahead], and rewinds them on the next one, which hides local
// input delay.
func (g *GameSession) SetRunahead(frames int) error {
	if err := checkRange("runahead", frames, 0, MaxRunahead); err != nil {
		return err
	}
	g.runaheadFrames = frames
	return nil
}

// SetInputPredictionWindow sets how many frames the session may predict
// ahead of its remote players, at most Config.PredictionWindow. A window of
// 0 stops predicting but still corrects earlier mispredictions. Lockstep
// sessions return [ErrLockstep].
func (g *GameSession) SetInputPredictionWindow(window int) error {
	if g.isLockstep() {
		return ErrLockstep
	}
	if err := checkRange("prediction window", window, 0, g.config.PredictionWindow); err != nil {
		return err
	}
	g.predictionWindow = window
	for _, r := range g.proto.remotes {
		g.in.setPredictionWindow(r.handle, window)
	}
	return nil
}

// SetLocalDelay holds the input of a local player back by delay frames, at
// most [MaxLocalDelay], trading input lag for fewer mispredictions.
func (g *GameSession) SetLocalDelay(player, delay int) error {
	if err := g.checkLocal(player); err != nil {
		return err
	}
	if err := checkRange("local delay", delay, 0, MaxLocalDelay); err != nil {
		return err
	}
	g.in.setLocalDelay(player, delay)
	return nil
}

func (g *GameSession) checkLocal(player int) error {
	for _, l := range g.proto.locals {
		if l.handle == player {
			return nil
		}
	}
	if g.proto.playerByHandle(player) != nil {
		return ErrNotLocalPlayer
	}
	return ErrUnknownPlayer
}

// AddLocalPlayer adds a player playing on this machine and returns its handle.
func (g *GameSession) AddLocalPlayer() (int, error) {
	return g.addPlayer(localPlayer, "")
}

// AddRemotePlayer adds a player playing on the peer at addr and returns its
// handle. Several players may share an address.
func (g *GameSession) AddRemotePlayer(addr Address) (int, error) {
	if addr == "" {
		return 0, ErrAddressRequired
	}
	return g.addPlayer(remotePlayer, addr)
}

func (g *GameSession) addPlayer(kind actorKind, addr Address) (int, error) {
	if g.started {
		return 0, ErrSessionStarted
	}
	handle := len(g.proto.locals) + len(g.proto.remotes)
	if handle >= g.config.NumPlayers {
		return 0, ErrSessionFull
	}
	if kind == localPlayer {
		g.proto.locals = append(g.proto.locals, newPlayer(handle, kind, addr))
	} else {
		g.proto.remotes = append(g.proto.remotes, newPlayer(handle, kind, addr))
		g.in.setPredictionWindow(handle, g.predictionWindow)
	}
	return handle, nil
}

// AddSpectator adds a spectator at addr and returns its handle. Spectators
// joining after the session started receive a saved state first, which
// requires a nonzero StateSize.
func (g *GameSession) AddSpectator(addr Address) (int, error) {
	if addr == "" {
		return 0, ErrAddressRequired
	}
	if g.started && g.config.StateSize == 0 {
		return 0, ErrStateSizeNeeded
	}
	// disconnected spectators no longer occupy a slot.
	g.proto.reclaimDisconnectedSpectators()
	if len(g.proto.spectators) >= g.config.MaxSpectators {
		return 0, ErrSessionFull
	}
	handle := g.config.NumPlayers
	end := g.config.NumPlayers + g.config.MaxSpectators
	for ; handle < end; handle++ {
		if !slices.ContainsFunc(g.proto.spectators, func(p *player) bool { return p.handle == handle }) {
			break
		}
	}
	s := newPlayer(handle, spectatorActor, addr)
	s.requiresSpectatorState = g.started
	s.spectatorStateAcked = !g.started
	g.proto.spectators = append(g.proto.spectators, s)
	return handle, nil
}

// Disconnect disconnects an actor. Disconnecting a remote actor drops every
// actor sharing its address; disconnecting a local player leaves the
// session, dropping every remote actor and spectator.
func (g *GameSession) Disconnect(handle int) error {
	if err := g.proto.disconnectActor(handle); err != nil {
		return err
	}
	// flush right away so the disconnect is sent even without another update.
	if g.host != nil {
		g.proto.sendPendingOutput(g.host)
	}
	return nil
}

// SetDisconnectTimeout sets how long an actor may stay silent before it is
// disconnected. A timeout of 0 or less disables automatic disconnects. It
// defaults to 5 seconds.
func (g *GameSession) SetDisconnectTimeout(timeout time.Duration) {
	g.proto.disconnectTimeout = max(timeout, 0)
}

// AddLocalInput hands the input of a local player to the session, once per
// player per frame. input must be InputSize bytes long.
func (g *GameSession) AddLocalInput(player int, input []byte) error {
	if err := g.checkLocal(player); err != nil {
		return err
	}
	if len(input) != g.config.InputSize {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrInputSize, len(input), g.config.InputSize)
	}
	g.in.addLocalInput(player, input)
	return nil
}

// Update advances the session and returns the events the game has to handle.
func (g *GameSession) Update() []*GameEvent {
	g.proto.events.reset()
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

		if g.shouldStallAdvance() || !g.events.addAdvance(&g.in, false, g.runaheadFrames > 0) {
			g.rollback.stalls++
		} else {
			if !g.config.LimitedSaving {
				g.events.addSave(&g.in, &g.states, &g.lastSavedFrame)
			}
			g.captureHealthState(g.in.currentFrame)
			g.captureChecksumState(g.in.currentFrame)
			g.in.incrementFrame()
		}
		g.handleRunahead()
	}
	return g.events.events
}

// Events returns the session events raised by the last Update or
// NetworkPoll.
func (g *GameSession) Events() []SessionEvent { return g.proto.events.recent() }

// FramesAhead returns how many frames this session runs ahead of its
// slowest remote player, input delay included. Games usually slow down
// slightly while it is above 1.
func (g *GameSession) FramesAhead() float64 {
	if !g.started {
		return 0
	}
	found := false
	var ahead float64
	for _, r := range g.proto.remotes {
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

// NetworkStats returns the network stats of a remote player or spectator,
// and false when handle is neither.
func (g *GameSession) NetworkStats(handle int) (NetworkStats, bool) {
	for actor := range g.proto.actors() {
		if actor.handle == handle {
			return actor.stats.snapshot(g.proto.now()), true
		}
	}
	return NetworkStats{}, false
}

// RollbackStats returns the rollback stats of the session.
func (g *GameSession) RollbackStats() RollbackStats {
	s := RollbackStats{
		Count:      g.rollback.count,
		LastFrames: g.rollback.lastFrames,
		MaxFrames:  g.rollback.maxFrames,
		Stalls:     g.rollback.stalls,
	}
	if g.rollback.count > 0 {
		s.AvgFrames = float64(g.rollback.totalFrames) / float64(g.rollback.count)
	}
	return s
}

// NetworkPoll sends and receives packets without advancing the session.
func (g *GameSession) NetworkPoll() { g.poll() }

// StartRecording implements [Recorder].
func (g *GameSession) StartRecording(opts RecordOptions) error {
	g.checksumCaptures = 0
	g.lastChecksumCapture = nullFrame
	return g.rec.startRecording(g.config, g.in.currentFrame, opts)
}

// StopRecording implements [Recorder].
func (g *GameSession) StopRecording() []byte {
	g.flushRecording()
	return g.rec.stopRecording()
}

// PeekRecording implements [Recorder].
func (g *GameSession) PeekRecording() []byte {
	g.flushRecording()
	return g.rec.peekRecording()
}

// SetReplayUserData implements [Recorder].
func (g *GameSession) SetReplayUserData(data []byte) error {
	return g.rec.setUserData(data)
}

func (g *GameSession) flushRecording() {
	// the game handled the events of the last update by now.
	if g.rec.isRecording() && !g.rec.needsStateNow() {
		g.rec.recordInputs(&g.in)
		g.recordConfirmedChecksums()
	}
}

func (g *GameSession) updateRecording() {
	if !g.rec.isRecording() {
		return
	}
	if g.rec.needsStateNow() {
		g.recordInitialState()
	}
	g.rec.recordInputs(&g.in)
	g.recordConfirmedChecksums()
}

func (g *GameSession) recordConfirmedChecksums() {
	if g.config.LimitedSaving {
		for i := range g.checksumCaptures {
			e := g.checksumStates[i]
			g.rec.recordChecksum(e.frame, e.checksum)
		}
		g.checksumCaptures = 0
		return
	}
	// a saved frame is final once its inputs are confirmed and no rollback
	// is pending before it.
	upTo := min(g.confirmedFrame(), g.in.currentFrame-1)
	if incorrect := g.in.minIncorrectFrame(); incorrect != nullFrame {
		upTo = min(upTo, incorrect-1)
	}
	g.rec.recordChecksums(&g.states, upTo)
}

func (g *GameSession) recordInitialState() {
	current := g.in.currentFrame
	confirmed := g.confirmedFrame()
	incorrect := g.in.minIncorrectFrame()
	stored := confirmed
	if incorrect != nullFrame {
		stored = min(stored, incorrect-1)
	}
	if g.config.LimitedSaving {
		stored = min(stored, g.lastSavedFrame)
	}
	if stored >= 0 {
		if saved := g.states.get(stored); saved.frame == stored && len(saved.state) > 0 {
			g.rec.recordState(saved.state, stored)
			return
		}
	}
	if current-1 > confirmed || incorrect != nullFrame {
		return
	}
	g.events.addStateSave(current-1, g.rec.pendingStateEntry(), false)
}

func (g *GameSession) captureChecksumState(frame Frame) {
	// without limited saving the rollback saves already hold every frame.
	if !g.config.LimitedSaving || frame <= g.lastChecksumCapture ||
		frame > g.confirmedFrame() || !g.rec.wantsChecksum(frame) {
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
	current := g.in.currentFrame
	syncFrame := g.lastSavedFrame
	toSave := min(current-1, confirmed)

	g.in.currentFrame = syncFrame
	g.events.addLoad(&g.in, &g.states)
	g.in.incrementFrame()
	for f := syncFrame + 1; f < current; f++ {
		g.events.addAdvance(&g.in, true, false)
		if f == toSave {
			g.events.addSave(&g.in, &g.states, &g.lastSavedFrame)
		}
		g.captureHealthState(f)
		g.captureChecksumState(f)
		g.in.incrementFrame()
	}
}

// desyncChecking reports whether checksums are exchanged. Sessions without
// remote players have nobody to compare with.
func (g *GameSession) desyncChecking() bool {
	return g.config.DesyncDetection && len(g.proto.remotes) > 0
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
		confirmed = g.in.currentFrame - Frame(g.config.PredictionWindow) - 1
		if confirmed <= nullFrame || confirmed <= g.lastSentHealth {
			return
		}
		checksum = g.states.get(confirmed).checksum
	}
	g.lastSentHealth = confirmed
	g.proto.localHealth.put(confirmed, checksum)
	g.proto.sendSessionHealth(confirmed, checksum)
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
	current := g.in.currentFrame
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
	for i, p := range g.proto.remotes {
		for f, remote := range p.sessionHealth {
			if local, ok := g.proto.localHealth.get(f, g.lastSentHealth); ok {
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
		p := g.proto.remotes[m.remote]
		if m.remoteSum != m.local {
			g.proto.events.desyncDetected(m.frame, p.handle, m.local, m.remoteSum)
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
	current := g.in.currentFrame
	for _, p := range g.proto.remotes {
		if p.status != statusDisconnected {
			continue
		}
		h := p.handle
		discFrame := p.disconnectFrame
		q := &g.proto.playerQueues[h]
		lastAdded := q.lastAdded
		oldest := q.oldest()
		// when a claim raised the agreed frame, replace the neutral inputs the
		// session already used with the real ones so a rollback corrects it.
		if p.appliedDisconnectFrame != maxFrame && p.appliedDisconnectFrame < discFrame {
			raisedUpTo := min(discFrame, g.in.lastReceivedFrom(h))
			for f := p.appliedDisconnectFrame + 1; f <= raisedUpTo; f++ {
				if f >= oldest && f <= lastAdded {
					g.in.overwriteInput(h, q.frame(f), f)
				}
			}
		}
		p.appliedDisconnectFrame = discFrame
		// use the inputs held up to the agreed frame, neutral input afterwards.
		for f := g.in.lastReceivedFrom(h) + 1; f <= current; f++ {
			if f <= discFrame && f >= oldest && f <= lastAdded {
				g.in.addRemoteInput(h, q.frame(f), f)
			} else {
				g.in.addRemoteInput(h, g.disconnectedInput, f)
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
	for f := g.proto.lastAddedInput(true) + 1; f <= confirmed; f++ {
		if !g.in.spectatorInputs(g.spectatorScratch, f) {
			break
		}
		g.proto.addSpectatorInput(f, g.spectatorScratch)
	}
}

func (g *GameSession) prepareSpectatorStates() {
	if !g.started || g.config.StateSize == 0 {
		return
	}
	oldestInput := g.proto.oldestSpectatorInput()
	for _, s := range g.proto.spectators {
		if s.status != statusConnected || !s.requiresSpectatorState || s.spectatorStateAcked {
			continue
		}
		tooOld := s.spectatorStateConfigured && s.spectatorStateFrame+1 < oldestInput
		if s.spectatorStateConfigured && !tooOld {
			continue
		}
		// states from the earliest mispredicted frame on are not rolled back yet.
		newestCorrect := g.confirmedFrame()
		if incorrect := g.in.minIncorrectFrame(); incorrect != nullFrame {
			newestCorrect = min(newestCorrect, incorrect-1)
		}
		stateFrame := newestCorrect
		oldestState := max(-1, stateFrame-Frame(g.config.PredictionWindow)-1)
		if g.config.LimitedSaving {
			stateFrame = g.lastSavedFrame
			oldestState = stateFrame
		}
		var state *stateEntry
		for f := stateFrame; f >= oldestState; f-- {
			c := g.states.get(f)
			if c.frame == f && len(c.state) > 0 && len(c.state) <= g.config.StateSize {
				stateFrame = f
				state = c
				break
			}
		}
		confirmed := g.confirmedFrame()
		ss := g.spectatorState
		if ss.frame >= oldestState && ss.frame <= confirmed && len(ss.state) > 0 &&
			len(ss.state) <= g.config.StateSize && (state == nil || ss.frame > stateFrame) {
			stateFrame = ss.frame
			state = ss
		}
		if state == nil || stateFrame+1 < oldestInput ||
			(s.spectatorStateConfigured && stateFrame <= s.spectatorStateFrame) {
			continue
		}
		g.proto.setSpectatorState(s.handle, stateFrame, state.state)
	}
}

func (g *GameSession) captureSpectatorState() {
	if g.config.StateSize == 0 {
		return
	}
	oldestInput := g.proto.oldestSpectatorInput()
	needed := false
	for _, s := range g.proto.spectators {
		if s.status != statusConnected || !s.requiresSpectatorState || s.spectatorStateAcked {
			continue
		}
		if !s.spectatorStateConfigured || s.spectatorStateFrame+1 < oldestInput {
			needed = true
			break
		}
	}
	current := g.in.currentFrame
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
	if saved := g.states.get(syncFrame); saved.frame != syncFrame || len(saved.state) == 0 {
		return
	}
	g.in.currentFrame = syncFrame
	g.events.addLoad(&g.in, &g.states)
	g.in.incrementFrame()
	for f := syncFrame + 1; f < current; f++ {
		g.events.addAdvance(&g.in, true, false)
		if f == stateFrame {
			g.events.addStateSave(f, g.spectatorState, true)
		}
		g.captureHealthState(f)
		g.captureChecksumState(f)
		g.in.incrementFrame()
	}
}

func (g *GameSession) handleRollback() {
	current := g.in.currentFrame
	if g.lastSavedFrame == nullFrame-1 {
		g.in.currentFrame = current - 1
		g.events.addSave(&g.in, &g.states, &g.lastSavedFrame)
		g.in.incrementFrame()
	}
	if !g.rollbackPending() {
		return
	}
	current = g.in.currentFrame
	minIncorrect := g.in.minIncorrectFrame()
	syncFrame := minIncorrect - 1
	if g.config.LimitedSaving {
		syncFrame = g.lastSavedFrame
	}
	// never keep a save beyond the confirmed frame, a disconnect claim may
	// still change inputs past it.
	toSave := min(current-1, minIncorrect, g.confirmedFrame())

	g.in.currentFrame = syncFrame
	g.events.addLoad(&g.in, &g.states)
	g.in.incrementFrame()
	for f := syncFrame + 1; f < current; f++ {
		g.events.addAdvance(&g.in, true, false)
		if !g.config.LimitedSaving || f == toSave {
			g.events.addSave(&g.in, &g.states, &g.lastSavedFrame)
		}
		g.captureHealthState(f)
		g.captureChecksumState(f)
		g.in.incrementFrame()
	}
	resim := int(current - syncFrame - 1)
	g.rollback.count++
	g.rollback.lastFrames = resim
	g.rollback.maxFrames = max(g.rollback.maxFrames, resim)
	g.rollback.totalFrames += resim
	g.in.clearIncorrectFramesUpTo(current)
}

func (g *GameSession) poll() {
	if g.host == nil {
		return
	}
	g.proto.handleData(g.host.Receive())
	// existing sessions keep handshaking newly added spectators.
	g.proto.checkStatusActors()
	g.handleReceivedInputs()
	g.sendLocalInputs()
	g.sendSpectatorInputs()
	g.prepareSpectatorStates()
	g.proto.sendNetworkHealth()
	g.proto.sendPendingOutput(g.host)
}

func (g *GameSession) allActorsValid() bool {
	if g.started {
		return true
	}
	if !g.proto.checkStatusActors() {
		return false
	}
	g.proto.events.sessionStarted()
	g.started = true
	return true
}

func (g *GameSession) handleReceivedInputs() {
	for _, r := range g.proto.remotes {
		if r.status != statusConnected {
			continue
		}
		h := r.handle
		q := &g.proto.playerQueues[h]
		minFrame := q.oldest()
		current := g.in.currentFrame
		delay := Frame(g.minLocalDelay())
		acked := nullFrame
		for f := g.in.lastReceivedFrom(h) + 1; f <= q.lastAdded; f++ {
			if f < minFrame {
				continue
			}
			g.in.addRemoteInput(h, q.frame(f), f)
			acked = f
		}
		// acks are cumulative, the newest one covers the frames before it.
		if acked != nullFrame {
			// + delay: each peer then rolls back latency - own delay
			g.proto.sendInputAck(h, acked, int8(current-acked+delay))
		}
	}
}

func (g *GameSession) sendLocalInputs() {
	if len(g.proto.locals) == 0 || !g.started {
		return
	}
	current := g.proto.lastAddedInput(false) + 1
	delay := Frame(g.minLocalDelay())
	for f := current; f <= current+delay; f++ {
		for _, l := range g.proto.locals {
			if !g.in.localInput(l.handle, g.inputScratch, f) {
				return
			}
			g.proto.addInput(f, l.handle, g.inputScratch, false)
		}
		// record the per peer advantage once per game frame
		if f == current {
			cf := g.in.currentFrame
			for _, r := range g.proto.remotes {
				if r.status == statusConnected {
					r.adv.localAdv = int8(cf - g.in.lastReceivedFrom(r.handle) + delay)
					r.adv.update(f)
				}
			}
		}
	}
}

func (g *GameSession) minLocalDelay() int {
	m := MaxLocalDelay
	for _, l := range g.proto.locals {
		m = min(m, g.in.localDelay(l.handle))
	}
	return m
}

func (g *GameSession) isPlayingLocally() bool {
	return len(g.proto.remotes) == 0 && len(g.proto.locals) > 0
}

func (g *GameSession) isLockstep() bool { return g.config.PredictionWindow == 0 }

func (g *GameSession) rollbackPending() bool {
	if g.isLockstep() || g.isPlayingLocally() {
		return false
	}
	return g.in.minIncorrectFrame() != nullFrame
}

func (g *GameSession) confirmedSaveDue() bool {
	if g.isLockstep() || !g.config.LimitedSaving || g.isPlayingLocally() {
		return false
	}
	return g.in.currentFrame-(g.lastSavedFrame+1) > Frame(g.config.PredictionWindow)
}

func (g *GameSession) confirmedFrame() Frame {
	// hold back confirmation while the inputs of a disconnected player may still grow.
	return min(g.proto.disconnectHoldFrame(), g.in.minReceivedFrame())
}

func (g *GameSession) shouldStallAdvance() bool {
	// while disconnect claims are settling a peer may still carry more
	// inputs, do not outrun what the session can roll back to.
	hold := g.proto.disconnectHoldFrame()
	if hold == maxFrame {
		return false
	}
	return g.in.currentFrame-hold > Frame(g.predictionWindow)
}

func (g *GameSession) rewindRunahead() {
	if g.runaheadStart == nullFrame {
		return
	}
	g.runaheadStart = nullFrame
	// a rollback or confirmed save will load and resimulate this frame.
	if g.rollbackPending() || g.confirmedSaveDue() {
		return
	}
	g.events.addRunaheadLoad(&g.states)
}

func (g *GameSession) handleRunahead() {
	if (g.isLockstep() && !g.isPlayingLocally()) || g.runaheadFrames == 0 {
		return
	}
	g.runaheadStart = g.in.currentFrame
	g.events.addRunaheadSave(&g.in, &g.states)
	g.in.setRunaheadMode(true)
	for i := range g.runaheadFrames {
		display := i == g.runaheadFrames-1
		if !g.events.addAdvance(&g.in, false, !display) {
			break
		}
		g.in.incrementFrame()
	}
	g.in.setRunaheadMode(false)
	// back to the real frame so local input and networking see the right one.
	g.in.currentFrame = g.runaheadStart
}
