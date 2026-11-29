package gekkonet

import "fmt"

// StressSession runs the game locally while rolling back a fixed number of
// frames every update, comparing the checksums of resimulated frames to find
// nondeterminism. A mismatch raises DesyncDetected. Create it with
// [NewStressSession]; the zero value is not usable.
type StressSession struct {
	config        Config
	in            inputSync
	states        stateRing
	sessionEvents sessionEventLog
	events        eventQueue
	rec           recorder
	locals        []int
	checkDistance int
	history       map[Frame]uint32
	pruned        Frame // history frames below it are deleted
}

// NewStressSession creates a stress session rolling back checkDistance
// frames every update, at most [MaxPredictionWindow].
func NewStressSession(cfg Config, checkDistance int) (*StressSession, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := checkRange("check distance", checkDistance, 0, MaxPredictionWindow); err != nil {
		return nil, err
	}
	return &StressSession{
		config:        cfg,
		checkDistance: checkDistance,
		history:       map[Frame]uint32{},
		rec:           newRecorder(),
		in:            newInputSync(cfg.NumPlayers, cfg.InputSize, defaultInputBufferSize),
		events:        newEventQueue(cfg.frameInputSize()),
		states:        newStateRing(checkDistance, cfg.StateSize, false),
	}, nil
}

// Config returns the configuration of the session.
func (s *StressSession) Config() Config { return s.config }

// AddLocalPlayer adds a local player and returns its handle.
func (s *StressSession) AddLocalPlayer() (int, error) {
	if len(s.locals) >= s.config.NumPlayers {
		return 0, ErrSessionFull
	}
	h := len(s.locals)
	s.locals = append(s.locals, h)
	return h, nil
}

// SetLocalDelay holds the input of a local player back by delay frames, at
// most [MaxLocalDelay].
func (s *StressSession) SetLocalDelay(player, delay int) error {
	if player < 0 || player >= len(s.locals) {
		return ErrUnknownPlayer
	}
	if err := checkRange("local delay", delay, 0, MaxLocalDelay); err != nil {
		return err
	}
	s.in.setLocalDelay(player, delay)
	return nil
}

// AddLocalInput hands the input of a local player to the session. input must
// be InputSize bytes long.
func (s *StressSession) AddLocalInput(player int, input []byte) error {
	if player < 0 || player >= len(s.locals) {
		return ErrUnknownPlayer
	}
	if len(input) != s.config.InputSize {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrInputSize, len(input), s.config.InputSize)
	}
	s.in.addLocalInput(player, input)
	return nil
}

// Update advances the session and returns the events the game has to handle.
func (s *StressSession) Update() []*GameEvent {
	s.events.clear()
	s.sessionEvents.reset()
	s.events.reset()

	s.updateRecording()
	current := s.in.currentFrame
	if s.checkDistance > 0 && current > Frame(s.checkDistance) {
		for f := current - Frame(s.checkDistance); f < current; f++ {
			s.checkForDesyncs(f)
		}
		s.handleRollback()
	}
	if s.events.addAdvance(&s.in, false, false) {
		s.events.addSave(&s.in, &s.states, nil)
		s.in.incrementFrame()
	}
	return s.events.events
}

// Events returns the session events raised by the last Update.
func (s *StressSession) Events() []SessionEvent { return s.sessionEvents.recent() }

// StartRecording implements [Recorder].
func (s *StressSession) StartRecording(opts RecordOptions) error {
	if err := s.rec.startRecording(s.config, s.in.currentFrame, opts); err != nil {
		return err
	}
	s.rec.blob.checkDistance = s.checkDistance
	return nil
}

// StopRecording implements [Recorder].
func (s *StressSession) StopRecording() []byte {
	s.flushRecording()
	return s.rec.stopRecording()
}

// PeekRecording implements [Recorder].
func (s *StressSession) PeekRecording() []byte {
	s.flushRecording()
	return s.rec.peekRecording()
}

// SetReplayUserData implements [Recorder].
func (s *StressSession) SetReplayUserData(data []byte) error {
	return s.rec.setUserData(data)
}

func (s *StressSession) flushRecording() {
	if s.rec.isRecording() && !s.rec.needsStateNow() {
		s.rec.recordInputs(&s.in)
		s.rec.recordChecksums(&s.states, s.in.currentFrame-1)
	}
}

func (s *StressSession) updateRecording() {
	if !s.rec.isRecording() {
		return
	}
	if s.rec.needsStateNow() {
		s.events.addStateSave(s.in.currentFrame-1, s.rec.pendingStateEntry(), false)
	}
	s.rec.recordInputs(&s.in)
	// a local session has no unconfirmed frames, every saved frame is final.
	s.rec.recordChecksums(&s.states, s.in.currentFrame-1)
}

func (s *StressSession) handleRollback() {
	current := s.in.currentFrame
	past := current - Frame(s.checkDistance)
	s.in.currentFrame = past
	s.events.addLoad(&s.in, &s.states)
	s.in.incrementFrame()
	for f := past + 1; f < current; f++ {
		s.events.addAdvance(&s.in, true, false)
		s.events.addSave(&s.in, &s.states, nil)
		s.in.incrementFrame()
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
	state := s.states.get(frame)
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
