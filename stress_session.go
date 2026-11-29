package gekkonet

// StressSession runs the game locally while rolling back CheckDistance frames
// every update, comparing the checksums of resimulated frames to find
// nondeterminism. A mismatch raises DesyncDetected.
type StressSession struct {
	config        Config
	sync          syncSystem
	storage       stateStorage
	sessionEvents sessionEventSystem
	events        gameEventSystem
	replay        replaySystem
	locals        []int
	checkDistance uint32
	history       map[Frame]uint32
	pruned        Frame // history frames below it are deleted
}

// NewStressSession creates a stress session.
func NewStressSession(cfg Config) (*StressSession, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	s := &StressSession{config: cfg, checkDistance: cfg.CheckDistance, history: map[Frame]uint32{}}
	s.replay.reset()
	s.sync.init(cfg.NumPlayers, cfg.InputSize, defaultInputBufferSize)
	s.events.init(cfg.InputSize * uint32(cfg.NumPlayers))
	s.storage.init(s.checkDistance, cfg.StateSize, false)
	return s, nil
}

// Config returns the configuration of the session.
func (s *StressSession) Config() Config { return s.config }

// AddLocalPlayer adds a local player and returns its handle.
func (s *StressSession) AddLocalPlayer() (int, error) {
	if len(s.locals) >= int(s.config.NumPlayers) {
		return -1, ErrSessionFull
	}
	h := len(s.locals)
	s.locals = append(s.locals, h)
	return h, nil
}

// SetLocalDelay holds the input of a local player back by delay frames.
func (s *StressSession) SetLocalDelay(player int, delay uint8) {
	if player >= 0 && player < len(s.locals) {
		s.sync.setLocalDelay(player, delay)
	}
}

// AddLocalInput hands the input of a local player to the session.
func (s *StressSession) AddLocalInput(player int, input []byte) {
	if player >= 0 && player < len(s.locals) && len(input) >= int(s.config.InputSize) {
		s.sync.addLocalInput(player, input)
	}
}

// Update advances the session and returns the events the game has to handle.
func (s *StressSession) Update() []*GameEvent {
	s.events.clear()
	s.sessionEvents.reset()
	s.events.reset()

	s.updateRecording()
	current := s.sync.currentFrame
	if s.checkDistance > 0 && current > Frame(s.checkDistance) {
		for f := current - Frame(s.checkDistance); f < current; f++ {
			s.checkForDesyncs(f)
		}
		s.handleRollback()
	}
	if s.events.addAdvance(&s.sync, false, false) {
		s.events.addSave(&s.sync, &s.storage, nil)
		s.sync.incrementFrame()
	}
	return s.events.events
}

// Events returns the session events raised by the last Update.
func (s *StressSession) Events() []SessionEvent { return s.sessionEvents.recent() }

// StartRecording implements [Recorder].
func (s *StressSession) StartRecording(saveInitialState, disableCompression bool) error {
	return s.replay.startRecording(s.config, s.sync.currentFrame, saveInitialState, disableCompression)
}

// StopRecording implements [Recorder].
func (s *StressSession) StopRecording() []byte {
	s.flushRecording()
	return s.replay.stopRecording()
}

// PeekRecording implements [Recorder].
func (s *StressSession) PeekRecording() []byte {
	s.flushRecording()
	return s.replay.peekRecording()
}

// RecordChecksums implements [Recorder].
func (s *StressSession) RecordChecksums(interval uint32) error {
	return s.replay.setChecksumInterval(interval)
}

// SetReplayUserData implements [Recorder].
func (s *StressSession) SetReplayUserData(data []byte) error {
	return s.replay.setUserData(data)
}

func (s *StressSession) flushRecording() {
	if s.replay.isRecording() && !s.replay.needsStateNow() {
		s.replay.recordInputs(&s.sync)
		s.replay.recordChecksums(&s.storage, s.sync.currentFrame-1)
	}
}

func (s *StressSession) updateRecording() {
	if !s.replay.isRecording() {
		return
	}
	if s.replay.needsStateNow() {
		s.events.addStateSave(s.sync.currentFrame-1, s.replay.pendingStateEntry(), false)
	}
	s.replay.recordInputs(&s.sync)
	// a local session has no unconfirmed frames, every saved frame is final.
	s.replay.recordChecksums(&s.storage, s.sync.currentFrame-1)
}

func (s *StressSession) handleRollback() {
	current := s.sync.currentFrame
	past := current - Frame(s.checkDistance)
	s.sync.currentFrame = past
	s.events.addLoad(&s.sync, &s.storage)
	s.sync.incrementFrame()
	for f := past + 1; f < current; f++ {
		s.events.addAdvance(&s.sync, true, false)
		s.events.addSave(&s.sync, &s.storage, nil)
		s.sync.incrementFrame()
	}
}

func (s *StressSession) checkForDesyncs(frame Frame) {
	// frames are checked in increasing order, so at most the frames just
	// below the window became stale since the last check.
	oldest := frame - Frame(s.checkDistance)
	for f := s.pruned; f < oldest; f++ {
		delete(s.history, f)
	}
	s.pruned = max(s.pruned, oldest)
	state := s.storage.get(frame)
	if state.frame != frame {
		return
	}
	if recorded, ok := s.history[frame]; ok {
		if state.checksum != recorded {
			s.sessionEvents.desyncDetected(frame, 0, state.checksum, recorded)
		}
		return
	}
	s.history[frame] = state.checksum
}
