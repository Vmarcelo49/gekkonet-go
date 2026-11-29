package gekkonet

import "time"

// spectatorCatchUpFrames is extra room in the spectator input buffers for
// falling behind the host.
const spectatorCatchUpFrames = 3600

// SpectatorSession watches a host [GameSession] which plays. It only plays
// confirmed inputs, so it never rolls back. Create it with
// [NewSpectatorSession]; the zero value is not usable.
type SpectatorSession struct {
	started        bool
	delaySpectator bool
	delay          int

	config Config
	in     inputSync
	host   NetAdapter
	proto  *protocol
	events eventQueue
	rec    recorder

	statePending    bool
	loadState       *stateEntry
	checksumState   *stateEntry
	checksumPending bool
}

// MaxSpectatorDelay is the largest delay of a [SpectatorSession].
const MaxSpectatorDelay = 600

// NewSpectatorSession creates a spectator session. The config must match the
// one of the host. Playback starts once delay frames are buffered, at most
// [MaxSpectatorDelay], and pauses again when the buffer runs out.
func NewSpectatorSession(cfg Config, delay int) (*SpectatorSession, error) {
	return newSpectatorSession(cfg, delay, monotonicClock)
}

func newSpectatorSession(cfg Config, delay int, now clock) (*SpectatorSession, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := checkRange("spectator delay", delay, 0, MaxSpectatorDelay); err != nil {
		return nil, err
	}
	s := &SpectatorSession{
		config:        cfg,
		delay:         delay,
		rec:           newRecorder(),
		proto:         newProtocol(now, cfg.NumPlayers, cfg.InputSize, cfg.StateSize, true),
		events:        newEventQueue(cfg.frameInputSize()),
		checksumState: newStateEntry(cfg.StateSize),
		loadState:     &stateEntry{frame: nullFrame},
		// start paused so the buffer fills before playback begins
		delaySpectator: delay > 0,
	}
	s.in = newInputSync(cfg.NumPlayers, cfg.InputSize, s.inputBufferSize())
	return s, nil
}

func (s *SpectatorSession) inputBufferSize() int {
	return defaultInputBufferSize + s.delay + spectatorCatchUpFrames
}

// Config returns the configuration of the session.
func (s *SpectatorSession) Config() Config { return s.config }

// SetNetAdapter sets the adapter the session sends and receives packets with.
func (s *SpectatorSession) SetNetAdapter(adapter NetAdapter) { s.host = adapter }

// SetHost sets the address of the session to watch.
func (s *SpectatorSession) SetHost(addr Address) error {
	if addr == "" {
		return ErrAddressRequired
	}
	if len(s.proto.remotes) > 0 {
		return ErrHostAlreadySet
	}
	s.proto.remotes = append(s.proto.remotes, newPlayer(hostHandle, remotePlayer, addr))
	return nil
}

// hostHandle is the handle of the host in the events of a spectator session.
const hostHandle = 0

// Disconnect disconnects from the host, stopping the session.
func (s *SpectatorSession) Disconnect() error {
	if len(s.proto.remotes) == 0 {
		return ErrUnknownPlayer
	}
	if err := s.proto.disconnectActor(hostHandle); err != nil {
		return err
	}
	if s.host != nil {
		s.proto.sendPendingOutput(s.host)
	}
	return nil
}

// SetDisconnectTimeout sets how long the host may stay silent before it is
// disconnected. A timeout of 0 or less disables automatic disconnects.
func (s *SpectatorSession) SetDisconnectTimeout(timeout time.Duration) {
	s.proto.disconnectTimeout = max(timeout, 0)
}

// Update advances the session and returns the events the game has to handle.
func (s *SpectatorSession) Update() []*GameEvent {
	s.proto.events.reset()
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
		if s.events.addAdvance(&s.in, false, false) {
			frame := s.in.currentFrame
			if s.rec.wantsChecksum(frame) {
				s.events.addStateSave(frame, s.checksumState, false)
				s.checksumPending = true
			}
			s.in.incrementFrame()
		}
	}
	return s.events.events
}

// Events returns the session events raised by the last Update.
func (s *SpectatorSession) Events() []SessionEvent { return s.proto.events.recent() }

// BufferedFrames returns the amount of received frames not played yet.
func (s *SpectatorSession) BufferedFrames() int {
	received := s.in.minReceivedFrame()
	if received == nullFrame {
		return 0
	}
	return max(0, int(received-s.in.currentFrame+1))
}

// NetworkStats returns the network stats of the connection to the host,
// and false before SetHost.
func (s *SpectatorSession) NetworkStats() (NetworkStats, bool) {
	if len(s.proto.remotes) == 0 {
		return NetworkStats{}, false
	}
	return s.proto.remotes[0].stats.snapshot(s.proto.now()), true
}

// NetworkPoll sends and receives packets without advancing the session.
func (s *SpectatorSession) NetworkPoll() { s.poll() }

// StartRecording implements [Recorder]. The session issues a save event
// for every frame whose checksum is recorded.
func (s *SpectatorSession) StartRecording(opts RecordOptions) error {
	if err := s.rec.startRecording(s.config, s.in.currentFrame, opts); err != nil {
		return err
	}
	s.rec.blob.spectatorDelay = s.delay
	return nil
}

// StopRecording implements [Recorder].
func (s *SpectatorSession) StopRecording() []byte {
	s.flushRecording()
	return s.rec.stopRecording()
}

// PeekRecording implements [Recorder].
func (s *SpectatorSession) PeekRecording() []byte {
	s.flushRecording()
	return s.rec.peekRecording()
}

// SetReplayUserData implements [Recorder].
func (s *SpectatorSession) SetReplayUserData(data []byte) error {
	return s.rec.setUserData(data)
}

func (s *SpectatorSession) flushRecording() {
	if s.rec.isRecording() && !s.rec.needsStateNow() {
		s.rec.recordInputs(&s.in)
		s.recordPendingChecksum()
	}
}

func (s *SpectatorSession) recordPendingChecksum() {
	if !s.checksumPending {
		return
	}
	s.checksumPending = false
	s.rec.recordChecksum(s.checksumState.frame, s.checksumState.checksum)
}

func (s *SpectatorSession) updateRecording() {
	if !s.rec.isRecording() {
		return
	}
	if s.rec.needsStateNow() {
		s.events.addStateSave(s.in.currentFrame-1, s.rec.pendingStateEntry(), false)
	}
	s.rec.recordInputs(&s.in)
	// spectators only play confirmed inputs, so last updates save is final.
	s.recordPendingChecksum()
}

func (s *SpectatorSession) poll() {
	if s.host == nil {
		return
	}
	s.proto.handleData(s.host.Receive())
	s.proto.checkStatusActors()
	if frame, state, ok := s.proto.takeSpectatorState(); ok {
		// the snapshot holds the state after frame, playback continues with
		// the next input frame.
		s.in = newInputSync(s.config.NumPlayers, s.config.InputSize, s.inputBufferSize())
		s.in.currentFrame = frame + 1
		s.in.setLastReceivedFrame(frame)
		s.loadState = &stateEntry{frame: frame, state: state}
		s.statePending = true
		s.delaySpectator = s.delay > 0
	}
	s.handleReceivedInputs()
	s.proto.sendNetworkHealth()
	s.proto.sendPendingOutput(s.host)
}

func (s *SpectatorSession) allActorsValid() bool {
	if s.started {
		return true
	}
	if !s.proto.checkStatusActors() {
		return false
	}
	s.proto.events.sessionStarted()
	if s.delay > 0 {
		s.proto.events.spectatorPaused()
	}
	s.started = true
	return true
}

func (s *SpectatorSession) handleReceivedInputs() {
	for _, r := range s.proto.remotes {
		if r.status != statusConnected {
			continue
		}
		// spectators receive the inputs of every player from the host.
		for h := range s.config.NumPlayers {
			q := &s.proto.playerQueues[h]
			minFrame := q.oldest()
			acked := nullFrame
			for f := s.in.lastReceivedFrom(h) + 1; f <= q.lastAdded; f++ {
				if f < minFrame {
					continue
				}
				s.in.addRemoteInput(h, q.frame(f), f)
				acked = f
			}
			// acks are cumulative, the newest one covers the frames before it.
			if acked != nullFrame {
				s.proto.sendInputAck(h, acked, 0)
			}
		}
	}
}

func (s *SpectatorSession) shouldDelay() bool {
	if s.delay == 0 {
		return false
	}
	diff := s.in.minReceivedFrame() - s.in.currentFrame
	if diff < 0 {
		diff = -diff
	}
	if s.delaySpectator {
		if int(diff) >= s.delay {
			s.delaySpectator = false
			s.proto.events.spectatorUnpaused()
			return false
		}
		return true
	}
	// re-pause only once the buffer is exhausted
	if diff == 0 {
		s.delaySpectator = true
		s.proto.events.spectatorPaused()
		return true
	}
	return false
}
