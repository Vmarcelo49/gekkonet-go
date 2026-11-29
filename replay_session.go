package gekkonet

import "slices"

// ReplaySession plays back a replay recorded by another session. It saves
// every frame that has a recorded checksum and raises ReplayDesync at the
// first frame whose checksum differs.
type ReplaySession struct {
	started, finished, desynced bool

	checksumPending  bool
	recordedChecksum uint32
	checksumState    *stateEntry
	initialState     *stateEntry

	config        Config
	sync          syncSystem
	events        gameEventSystem
	sessionEvents sessionEventSystem
	replay        replaySystem
	inputs        []byte
}

// NewReplaySession creates a session playing back the serialized replay.
// The session is configured by the replay.
func NewReplaySession(data []byte) (*ReplaySession, error) {
	r := &ReplaySession{}
	if err := r.replay.loadReplay(data); err != nil {
		return nil, err
	}
	r.config = r.replay.replay.config
	r.sync.init(r.config.NumPlayers, r.config.InputSize, defaultInputBufferSize)
	r.events.init(r.config.InputSize * uint32(r.config.NumPlayers))
	r.inputs = make([]byte, int(r.config.InputSize)*int(r.config.NumPlayers))
	// allocated on first save, the size in the replay is untrusted.
	r.checksumState = &stateEntry{frame: NullFrame, size: r.config.StateSize}
	return r, nil
}

// Config returns the configuration stored in the replay.
func (r *ReplaySession) Config() Config { return r.config }

// UserData returns a copy of the application data stored in the replay.
func (r *ReplaySession) UserData() []byte { return slices.Clone(r.replay.replay.userData) }

// Finished reports whether every recorded input was played.
func (r *ReplaySession) Finished() bool { return r.finished }

// Update advances the session and returns the events the game has to handle.
func (r *ReplaySession) Update() []*GameEvent {
	r.sessionEvents.reset()
	r.events.clear()
	if !r.replay.isReplaying() {
		return r.events.events
	}
	r.events.reset()
	if !r.started {
		r.started = true
		r.sessionEvents.sessionStarted()
		if st := r.replay.replay.initialState; len(st) > 0 {
			r.initialState = &stateEntry{frame: r.sync.currentFrame - 1, state: st}
			r.events.addStateLoad(r.initialState.frame, r.initialState)
		}
	}
	// the game handled the save of the previous frame by now.
	r.verifyChecksum()
	if r.addNextInputs() {
		if r.events.addAdvance(&r.sync, false, false) {
			r.addChecksumSave(r.sync.currentFrame)
			r.sync.incrementFrame()
		}
	} else if !r.finished {
		r.finished = true
		r.sessionEvents.replayFinished()
	}
	return r.events.events
}

// Events returns the session events raised by the last Update.
func (r *ReplaySession) Events() []SessionEvent { return r.sessionEvents.recent() }

func (r *ReplaySession) addNextInputs() bool {
	if !r.replay.nextInput(r.inputs) {
		return false
	}
	frame := r.sync.currentFrame
	size := int(r.config.InputSize)
	for p := range int(r.config.NumPlayers) {
		r.sync.addRemoteInput(p, r.inputs[p*size:(p+1)*size], frame)
	}
	return true
}

func (r *ReplaySession) addChecksumSave(frame Frame) {
	if r.desynced {
		return
	}
	sum, ok := r.replay.recordedChecksum(frame)
	if !ok {
		return
	}
	r.recordedChecksum = sum
	r.events.addStateSave(frame, r.checksumState, false)
	r.checksumPending = true
}

func (r *ReplaySession) verifyChecksum() {
	if !r.checksumPending {
		return
	}
	r.checksumPending = false
	if r.checksumState.checksum != r.recordedChecksum {
		// only the first mismatch is reported, later frames follow from it.
		r.desynced = true
		r.sessionEvents.replayDesync(r.checksumState.frame, r.checksumState.checksum, r.recordedChecksum)
	}
}
