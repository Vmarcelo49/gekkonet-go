package gekkonet

import "time"

// spectatorCatchUpFrames is extra room in the spectator input buffers for
// falling behind the host.
const spectatorCatchUpFrames = 3600

// SpectatorSession watches a host [GameSession] which plays. It only plays
// confirmed inputs, so it never rolls back.
type SpectatorSession struct {
	started        bool
	delaySpectator bool

	config Config
	sync   syncSystem
	host   NetAdapter
	msg    *messageSystem
	events gameEventSystem
	replay replaySystem

	statePending    bool
	loadState       *stateEntry
	checksumState   *stateEntry
	checksumPending bool
}

// NewSpectatorSession creates a spectator session. The config must match the
// one of the host.
func NewSpectatorSession(cfg Config) (*SpectatorSession, error) {
	return newSpectatorSession(cfg, monotonicMillis)
}

func newSpectatorSession(cfg Config, now clock) (*SpectatorSession, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	s := &SpectatorSession{config: cfg}
	s.replay.reset()
	s.sync.init(cfg.NumPlayers, cfg.InputSize, s.inputBufferSize())
	s.msg = newMessageSystem(now, cfg.NumPlayers, cfg.InputSize, cfg.StateSize, true)
	s.events.init(cfg.InputSize * uint32(cfg.NumPlayers))
	s.checksumState = newStateEntry(cfg.StateSize)
	s.loadState = &stateEntry{frame: NullFrame}
	// start paused so the buffer fills before playback begins
	s.delaySpectator = cfg.SpectatorDelay > 0
	return s, nil
}

func (s *SpectatorSession) inputBufferSize() uint32 {
	return defaultInputBufferSize + s.config.SpectatorDelay + spectatorCatchUpFrames
}

// Config returns the configuration of the session.
func (s *SpectatorSession) Config() Config { return s.config }

// SetNetAdapter sets the adapter the session sends and receives packets with.
func (s *SpectatorSession) SetNetAdapter(adapter NetAdapter) { s.host = adapter }

// SetHost sets the address of the session to watch and returns its handle.
func (s *SpectatorSession) SetHost(addr Address) (int, error) {
	if addr == "" {
		return -1, ErrAddressRequired
	}
	if len(s.msg.remotes) > 0 {
		return -1, ErrHostAlreadySet
	}
	s.msg.remotes = append(s.msg.remotes, newPlayer(0, RemotePlayer, addr))
	return 0, nil
}

// DisconnectActor disconnects from the host, stopping the session.
func (s *SpectatorSession) DisconnectActor(handle int) bool {
	if !s.msg.disconnectActor(handle) {
		return false
	}
	if s.host != nil {
		s.msg.sendPendingOutput(s.host)
	}
	return true
}

// SetDisconnectTimeout sets how long the host may stay silent before it is
// disconnected. 0 disables automatic disconnects.
func (s *SpectatorSession) SetDisconnectTimeout(timeout time.Duration) {
	s.msg.disconnectTimeout = uint64(timeout.Milliseconds())
}

// Update advances the session and returns the events the game has to handle.
func (s *SpectatorSession) Update() []*GameEvent {
	s.msg.events.reset()
	s.poll()
	s.events.clear()

	if s.allActorsValid() {
		s.events.reset()
		if s.statePending {
			s.events.addStateLoad(s.loadState.frame, s.loadState)
			s.statePending = false
		}
		s.updateRecording()
		if s.shouldDelay() {
			return s.events.events
		}
		if s.events.addAdvance(&s.sync, false, false) {
			frame := s.sync.currentFrame
			if s.replay.wantsChecksum(frame) {
				s.events.addStateSave(frame, s.checksumState, false)
				s.checksumPending = true
			}
			s.sync.incrementFrame()
		}
	}
	return s.events.events
}

// Events returns the session events raised by the last Update.
func (s *SpectatorSession) Events() []SessionEvent { return s.msg.events.recent() }

// BufferedFrames returns the amount of received frames not played yet.
func (s *SpectatorSession) BufferedFrames() int {
	received := s.sync.minReceivedFrame()
	if received == NullFrame {
		return 0
	}
	return max(0, int(received-s.sync.currentFrame+1))
}

// NetworkStats returns the network stats of the connection to the host.
func (s *SpectatorSession) NetworkStats(handle int) NetworkStats {
	for _, a := range s.msg.remotes {
		if a.handle == handle {
			return a.stats.snapshot(s.msg.now())
		}
	}
	return NetworkStats{}
}

// NetworkPoll sends and receives packets without advancing the session.
func (s *SpectatorSession) NetworkPoll() { s.poll() }

// StartRecording implements [Recorder].
func (s *SpectatorSession) StartRecording(saveInitialState, disableCompression bool) error {
	return s.replay.startRecording(s.config, s.sync.currentFrame, saveInitialState, disableCompression)
}

// StopRecording implements [Recorder].
func (s *SpectatorSession) StopRecording() []byte {
	s.flushRecording()
	return s.replay.stopRecording()
}

// PeekRecording implements [Recorder].
func (s *SpectatorSession) PeekRecording() []byte {
	s.flushRecording()
	return s.replay.peekRecording()
}

// RecordChecksums implements [Recorder]. The session issues a save event for
// every frame whose checksum is recorded.
func (s *SpectatorSession) RecordChecksums(interval uint32) error {
	return s.replay.setChecksumInterval(interval)
}

// SetReplayUserData implements [Recorder].
func (s *SpectatorSession) SetReplayUserData(data []byte) error {
	return s.replay.setUserData(data)
}

func (s *SpectatorSession) flushRecording() {
	if s.replay.isRecording() && !s.replay.needsStateNow() {
		s.replay.recordInputs(&s.sync)
		s.recordPendingChecksum()
	}
}

func (s *SpectatorSession) recordPendingChecksum() {
	if !s.checksumPending {
		return
	}
	s.checksumPending = false
	s.replay.recordChecksum(s.checksumState.frame, s.checksumState.checksum)
}

func (s *SpectatorSession) updateRecording() {
	if !s.replay.isRecording() {
		return
	}
	if s.replay.needsStateNow() {
		s.events.addStateSave(s.sync.currentFrame-1, s.replay.pendingStateEntry(), false)
	}
	s.replay.recordInputs(&s.sync)
	// spectators only play confirmed inputs, so last updates save is final.
	s.recordPendingChecksum()
}

func (s *SpectatorSession) poll() {
	if s.host == nil {
		return
	}
	s.msg.handleData(s.host.Receive())
	s.msg.checkStatusActors()
	if frame, state, ok := s.msg.takeSpectatorState(); ok {
		// the snapshot holds the state after frame, playback continues with
		// the next input frame.
		s.sync.init(s.config.NumPlayers, s.config.InputSize, s.inputBufferSize())
		s.sync.currentFrame = frame + 1
		s.sync.setLastReceivedFrame(frame)
		s.loadState = &stateEntry{frame: frame, state: state}
		s.statePending = true
		s.delaySpectator = s.config.SpectatorDelay > 0
	}
	s.handleReceivedInputs()
	s.msg.sendNetworkHealth()
	s.msg.sendPendingOutput(s.host)
}

func (s *SpectatorSession) allActorsValid() bool {
	if s.started {
		return true
	}
	if !s.msg.checkStatusActors() {
		return false
	}
	s.msg.events.sessionStarted()
	if s.config.SpectatorDelay > 0 {
		s.msg.events.spectatorPaused()
	}
	s.started = true
	return true
}

func (s *SpectatorSession) handleReceivedInputs() {
	for _, r := range s.msg.remotes {
		if r.status != statusConnected {
			continue
		}
		// spectators receive the inputs of every player from the host.
		for h := range int(s.config.NumPlayers) {
			q := &s.msg.playerQueues[h]
			minFrame := q.oldest()
			acked := NullFrame
			for f := s.sync.lastReceivedFrom(h) + 1; f <= q.lastAdded; f++ {
				if f < minFrame {
					continue
				}
				s.sync.addRemoteInput(h, q.frame(f), f)
				acked = f
			}
			// acks are cumulative, the newest one covers the frames before it.
			if acked != NullFrame {
				s.msg.sendInputAck(h, acked, 0)
			}
		}
	}
}

func (s *SpectatorSession) shouldDelay() bool {
	if s.config.SpectatorDelay == 0 {
		return false
	}
	diff := s.sync.minReceivedFrame() - s.sync.currentFrame
	if diff < 0 {
		diff = -diff
	}
	if s.delaySpectator {
		if uint32(diff) >= s.config.SpectatorDelay {
			s.delaySpectator = false
			s.msg.events.spectatorUnpaused()
			return false
		}
		return true
	}
	// re-pause only once the buffer is exhausted
	if diff == 0 {
		s.delaySpectator = true
		s.msg.events.spectatorPaused()
		return true
	}
	return false
}
