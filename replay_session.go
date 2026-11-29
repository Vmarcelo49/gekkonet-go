package gekkonet

import "slices"

// ReplaySession plays back a replay recorded by another session. It saves
// every frame that has a recorded checksum and raises ReplayDesync at the
// first frame whose checksum differs. Create it with [NewReplaySession];
// the zero value is not usable.
type ReplaySession struct {
	started, finished, desynced bool

	checksumPending  bool
	recordedChecksum uint32
	checksumState    *stateEntry
	initialState     *stateEntry

	config        Config
	in            inputSync
	events        eventQueue
	sessionEvents sessionEventLog
	rec           recorder
	inputs        []byte
}

// NewReplaySession creates a session playing back the serialized replay.
// The session is configured by the replay.
func NewReplaySession(data []byte) (*ReplaySession, error) {
	r := &ReplaySession{rec: newRecorder()}
	if err := r.rec.loadReplay(data); err != nil {
		return nil, err
	}
	r.config = r.rec.blob.config
	r.in = newInputSync(r.config.NumPlayers, r.config.InputSize, defaultInputBufferSize)
	r.events = newEventQueue(r.config.frameInputSize())
	r.inputs = make([]byte, r.config.frameInputSize())
	// allocated on first save, the size in the replay is untrusted.
	r.checksumState = &stateEntry{frame: nullFrame, size: r.config.StateSize}
	return r, nil
}

// Config returns the configuration stored in the replay.
func (r *ReplaySession) Config() Config { return r.config }

// UserData returns a copy of the application data stored in the replay.
func (r *ReplaySession) UserData() []byte { return slices.Clone(r.rec.blob.userData) }

// Finished reports whether every recorded input was played.
func (r *ReplaySession) Finished() bool { return r.finished }

// Update advances the session and returns the events the game has to handle.
func (r *ReplaySession) Update() []*GameEvent {
	r.sessionEvents.reset()
	r.events.clear()
	if !r.rec.isReplaying() {
		return r.events.events
	}
	r.events.reset()
	if !r.started {
		r.started = true
		r.sessionEvents.sessionStarted()
		if st := r.rec.blob.initialState; len(st) > 0 {
			r.initialState = &stateEntry{frame: r.in.currentFrame - 1, state: st}
			r.events.addStateLoad(r.initialState.frame, r.initialState)
		}
	}
	// the game handled the save of the previous frame by now.
	r.verifyChecksum()
	if r.addNextInputs() {
		if r.events.addAdvance(&r.in, false, false) {
			r.addChecksumSave(r.in.currentFrame)
			r.in.incrementFrame()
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
	if !r.rec.nextInput(r.inputs) {
		return false
	}
	frame := r.in.currentFrame
	size := r.config.InputSize
	for p := range r.config.NumPlayers {
		r.in.addRemoteInput(p, r.inputs[p*size:(p+1)*size], frame)
	}
	return true
}

func (r *ReplaySession) addChecksumSave(frame Frame) {
	if r.desynced {
		return
	}
	sum, ok := r.rec.recordedChecksum(frame)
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
