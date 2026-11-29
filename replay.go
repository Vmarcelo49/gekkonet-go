package gekkonet

import "slices"

const (
	replayMagic     uint32 = 0x474B5250 // GKRP
	replayVersion   uint32 = 2
	replayVersionV1 uint32 = 1 // version 1 replays end after the initial state.
)

type replayChecksum struct {
	frame    Frame // relative to the first recorded input
	checksum uint32
}

type replayBlob struct {
	compressed       bool
	config           Config
	inputs           []byte
	initialState     []byte
	checksumInterval uint32
	checksums        []replayChecksum
	userData         []byte
}

type replayMode int

const (
	modeNone replayMode = iota
	modeRecording
	modeReplaying
)

// replaySystem records the confirmed inputs of a session or plays them back.
type replaySystem struct {
	mode          replayMode
	needsState    bool
	pendingState  bool
	noCompression bool

	startFrame        Frame
	currentFrame      Frame
	lastRecorded      Frame
	lastChecksumFrame Frame
	nextChecksum      int

	scratch []byte
	pack    packScratch
	state   *stateEntry
	replay  replayBlob
}

func (r *replaySystem) reset() {
	*r = replaySystem{lastRecorded: NullFrame, lastChecksumFrame: NullFrame}
}

func (r *replaySystem) inputSize() int {
	return int(r.replay.config.InputSize) * int(r.replay.config.NumPlayers)
}

func (r *replaySystem) isRecording() bool { return r.mode == modeRecording }
func (r *replaySystem) isReplaying() bool { return r.mode == modeReplaying }

func (r *replaySystem) startRecording(cfg Config, frame Frame, saveState, disableCompression bool) error {
	r.reset()
	r.replay.config = cfg
	r.noCompression = disableCompression
	if r.inputSize() == 0 {
		r.reset()
		return ErrRecordingInvalid
	}
	r.startFrame = frame
	r.lastRecorded = frame - 1
	r.lastChecksumFrame = frame - 1
	r.needsState = saveState && cfg.StateSize > 0
	if r.needsState {
		r.state = &stateEntry{frame: NullFrame, state: make([]byte, 0, cfg.StateSize), size: cfg.StateSize}
	}
	r.scratch = make([]byte, r.inputSize())
	r.mode = modeRecording
	return nil
}

func (r *replaySystem) stopRecording() []byte {
	if r.mode != modeRecording {
		return nil
	}
	data := r.serialize()
	r.mode = modeNone
	return data
}

func (r *replaySystem) peekRecording() []byte {
	if r.mode != modeRecording {
		return nil
	}
	return r.serialize()
}

func (r *replaySystem) serialize() []byte {
	r.recordPendingState()
	block := r.inputSize()
	// a checksum can only be verified for a frame the replay holds inputs of.
	recorded := len(r.replay.inputs) / block
	kept := len(r.replay.checksums)
	for kept > 0 && int(r.replay.checksums[kept-1].frame) >= recorded {
		kept--
	}
	inputs := r.replay.inputs
	compressed := false
	if !r.noCompression && len(inputs) > 0 {
		// the scratch buffers are reused by later peeks of the recording.
		inputs, compressed = packInputsInto(&r.pack, inputs, block)
	}
	return encodeReplay(&replayBlob{
		compressed:       compressed,
		config:           r.replay.config,
		inputs:           inputs,
		initialState:     r.replay.initialState,
		checksumInterval: r.replay.checksumInterval,
		checksums:        r.replay.checksums[:kept],
		userData:         r.replay.userData,
	})
}

func (r *replaySystem) recordInputs(s *syncSystem) {
	if r.mode != modeRecording || r.needsState {
		return
	}
	if incorrect := s.minIncorrectFrame(); incorrect != NullFrame {
		r.lastRecorded = min(r.lastRecorded, incorrect-1)
	}
	received := s.minReceivedFrame()
	for f := r.lastRecorded + 1; f <= received; f++ {
		if !s.spectatorInputs(r.scratch, f) {
			break
		}
		r.recordInput(f, r.scratch)
		r.lastRecorded = f
	}
}

func (r *replaySystem) recordInput(frame Frame, input []byte) {
	size := r.inputSize()
	if r.mode != modeRecording || size == 0 || frame < r.startFrame {
		return
	}
	idx := int(frame - r.startFrame)
	if needed := (idx + 1) * size; len(r.replay.inputs) < needed {
		r.replay.inputs = slices.Grow(r.replay.inputs, needed-len(r.replay.inputs))[:needed]
	}
	copy(r.replay.inputs[idx*size:], input[:size])
}

func (r *replaySystem) recordState(state []byte, frame Frame) {
	if r.mode != modeRecording || len(state) == 0 || uint32(len(state)) > r.replay.config.StateSize {
		return
	}
	s := make([]byte, r.replay.config.StateSize)
	copy(s, state)
	r.replay.initialState = s
	r.startFrame = frame + 1
	r.lastRecorded = frame
	r.lastChecksumFrame = frame
	r.needsState = false
}

func (r *replaySystem) setChecksumInterval(interval uint32) error {
	if r.mode != modeRecording {
		return ErrNotRecording
	}
	r.replay.checksumInterval = interval
	return nil
}

func (r *replaySystem) setUserData(data []byte) error {
	if r.mode != modeRecording {
		return ErrNotRecording
	}
	r.replay.userData = slices.Clone(data)
	return nil
}

func (r *replaySystem) wantsChecksum(frame Frame) bool {
	if r.mode != modeRecording || r.needsState || r.replay.checksumInterval == 0 {
		return false
	}
	if frame < 0 || frame < r.startFrame || frame <= r.lastChecksumFrame {
		return false
	}
	return frame%Frame(r.replay.checksumInterval) == 0
}

// recordChecksums records the checksums of the frames up to and including
// upTo the storage still holds.
func (r *replaySystem) recordChecksums(st *stateStorage, upTo Frame) {
	if r.mode != modeRecording || r.needsState || r.replay.checksumInterval == 0 {
		return
	}
	for f := max(r.lastChecksumFrame+1, r.startFrame); f <= upTo; f++ {
		if e := st.get(f); e.frame == f {
			r.recordChecksum(f, e.checksum)
		}
	}
	r.lastChecksumFrame = max(r.lastChecksumFrame, upTo)
}

func (r *replaySystem) recordChecksum(frame Frame, checksum uint32) {
	if !r.wantsChecksum(frame) {
		return
	}
	r.replay.checksums = append(r.replay.checksums, replayChecksum{frame - r.startFrame, checksum})
	r.lastChecksumFrame = frame
}

func (r *replaySystem) needsStateNow() bool {
	r.recordPendingState()
	return r.mode == modeRecording && r.needsState
}

func (r *replaySystem) pendingStateEntry() *stateEntry {
	r.pendingState = true
	return r.state
}

func (r *replaySystem) recordPendingState() {
	if !r.pendingState {
		return
	}
	r.pendingState = false
	r.recordState(r.state.state, r.state.frame)
}

func (r *replaySystem) loadReplay(data []byte) error {
	r.reset()
	blob, err := decodeReplay(data)
	if err != nil {
		return err
	}
	r.replay = *blob
	size := r.inputSize()
	if size == 0 || r.replay.config.validate() != nil {
		r.reset()
		return ErrInvalidReplay
	}
	if len(r.replay.initialState) != 0 && uint32(len(r.replay.initialState)) != r.replay.config.StateSize {
		r.reset()
		return ErrInvalidReplay
	}
	if r.replay.compressed {
		inputs, ok := unpackInputs(r.replay.inputs, size)
		if !ok {
			r.reset()
			return ErrInvalidReplay
		}
		r.replay.inputs = inputs
		r.replay.compressed = false
	}
	if !r.validChecksums() {
		r.reset()
		return ErrInvalidReplay
	}
	r.currentFrame = 0
	r.nextChecksum = 0
	r.mode = modeReplaying
	return nil
}

func (r *replaySystem) nextInput(dst []byte) bool {
	size := r.inputSize()
	if r.mode != modeReplaying || size == 0 {
		return false
	}
	off := int(r.currentFrame) * size
	if off+size > len(r.replay.inputs) {
		return false
	}
	copy(dst, r.replay.inputs[off:off+size])
	r.currentFrame++
	return true
}

// recordedChecksum returns the recorded checksum of a playback frame. Frames
// have to be asked in order.
func (r *replaySystem) recordedChecksum(frame Frame) (uint32, bool) {
	if r.mode != modeReplaying {
		return 0, false
	}
	cs := r.replay.checksums
	for r.nextChecksum < len(cs) && cs[r.nextChecksum].frame < frame {
		r.nextChecksum++
	}
	if r.nextChecksum >= len(cs) || cs[r.nextChecksum].frame != frame {
		return 0, false
	}
	return cs[r.nextChecksum].checksum, true
}

func (r *replaySystem) validChecksums() bool {
	if len(r.replay.checksums) == 0 {
		return true
	}
	if r.replay.checksumInterval == 0 {
		return false
	}
	frames := len(r.replay.inputs) / r.inputSize()
	prev := NullFrame
	for _, e := range r.replay.checksums {
		if e.frame <= prev || int(e.frame) >= frames {
			return false
		}
		prev = e.frame
	}
	return true
}

func writeConfig(w *writer, c *Config) {
	w.u8(c.NumPlayers)
	w.u8(c.MaxSpectators)
	w.u8(c.MaxInputPredictionWindow)
	w.u32(c.SpectatorDelay)
	w.u32(c.InputSize)
	w.u32(c.StateSize)
	w.boolean(c.LimitedSaving)
	w.boolean(c.DesyncDetection)
	w.u32(c.CheckDistance)
}

func readConfig(r *reader) Config {
	var c Config
	c.NumPlayers = r.u8()
	c.MaxSpectators = r.u8()
	c.MaxInputPredictionWindow = r.u8()
	c.SpectatorDelay = r.u32()
	c.InputSize = r.u32()
	c.StateSize = r.u32()
	c.LimitedSaving = r.boolean()
	c.DesyncDetection = r.boolean()
	c.CheckDistance = r.u32()
	return c
}

func encodeReplay(b *replayBlob) []byte {
	// header, config and the length prefixes take well under 128 bytes.
	w := writer{buf: make([]byte, 0, 128+len(b.inputs)+len(b.initialState)+8*len(b.checksums)+len(b.userData))}
	w.u32(replayMagic)
	w.u32(replayVersion)
	w.boolean(b.compressed)
	writeConfig(&w, &b.config)
	w.bytes(b.inputs)
	w.bytes(b.initialState)
	w.u32(b.checksumInterval)
	w.u32(uint32(len(b.checksums)))
	for _, c := range b.checksums {
		w.i32(c.frame)
		w.u32(c.checksum)
	}
	w.bytes(b.userData)
	return w.buf
}

func decodeReplay(data []byte) (*replayBlob, error) {
	r := reader{buf: data}
	if r.u32() != replayMagic {
		return nil, ErrInvalidReplay
	}
	version := r.u32()
	if r.err != nil || (version != replayVersion && version != replayVersionV1) {
		return nil, ErrInvalidReplay
	}
	b := &replayBlob{}
	b.compressed = r.boolean()
	b.config = readConfig(&r)
	b.inputs = r.bytes()
	b.initialState = r.bytes()
	if version == replayVersion {
		b.checksumInterval = r.u32()
		n := r.u32()
		if r.err == nil && uint64(n)*8 > uint64(len(r.buf)) {
			return nil, ErrInvalidReplay
		}
		b.checksums = make([]replayChecksum, 0, n)
		for range n {
			b.checksums = append(b.checksums, replayChecksum{frame: r.i32(), checksum: r.u32()})
		}
		b.userData = r.bytes()
	}
	if r.err != nil {
		return nil, ErrInvalidReplay
	}
	return b, nil
}
