package gekkonet

import (
	"fmt"
	"slices"
)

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
	spectatorDelay   int // session parameters kept for C++ compatibility
	checkDistance    int
	inputs           []byte
	initialState     []byte
	checksumInterval int
	checksums        []replayChecksum
	userData         []byte
}

type replayMode int

const (
	modeNone replayMode = iota
	modeRecording
	modeReplaying
)

// recorder records the confirmed inputs of a session or plays them back.
type recorder struct {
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
	blob    replayBlob
}

func newRecorder() recorder {
	return recorder{lastRecorded: nullFrame, lastChecksumFrame: nullFrame}
}

func (r *recorder) reset() { *r = newRecorder() }

func (r *recorder) inputSize() int { return r.blob.config.frameInputSize() }

func (r *recorder) isRecording() bool { return r.mode == modeRecording }
func (r *recorder) isReplaying() bool { return r.mode == modeReplaying }

func (r *recorder) startRecording(cfg Config, frame Frame, opts RecordOptions) error {
	if opts.ChecksumInterval < 0 {
		return fmt.Errorf("%w: negative ChecksumInterval %d", ErrInvalidConfig, opts.ChecksumInterval)
	}
	r.reset()
	r.blob.config = cfg
	r.blob.checksumInterval = opts.ChecksumInterval
	r.blob.userData = slices.Clone(opts.UserData)
	r.noCompression = opts.NoCompression
	r.startFrame = frame
	r.lastRecorded = frame - 1
	r.lastChecksumFrame = frame - 1
	r.needsState = opts.InitialState && cfg.StateSize > 0
	if r.needsState {
		r.state = &stateEntry{frame: nullFrame, state: make([]byte, 0, cfg.StateSize), size: cfg.StateSize}
	}
	r.scratch = make([]byte, r.inputSize())
	r.mode = modeRecording
	return nil
}

func (r *recorder) stopRecording() []byte {
	if r.mode != modeRecording {
		return nil
	}
	data := r.serialize()
	r.mode = modeNone
	return data
}

func (r *recorder) peekRecording() []byte {
	if r.mode != modeRecording {
		return nil
	}
	return r.serialize()
}

func (r *recorder) serialize() []byte {
	r.recordPendingState()
	block := r.inputSize()
	// a checksum can only be verified for a frame the replay holds inputs of.
	recorded := len(r.blob.inputs) / block
	kept := len(r.blob.checksums)
	for kept > 0 && int(r.blob.checksums[kept-1].frame) >= recorded {
		kept--
	}
	inputs := r.blob.inputs
	compressed := false
	if !r.noCompression && len(inputs) > 0 {
		// the scratch buffers are reused by later peeks of the recording.
		inputs, compressed = packInputsInto(&r.pack, inputs, block)
	}
	return encodeReplay(&replayBlob{
		compressed:       compressed,
		config:           r.blob.config,
		spectatorDelay:   r.blob.spectatorDelay,
		checkDistance:    r.blob.checkDistance,
		inputs:           inputs,
		initialState:     r.blob.initialState,
		checksumInterval: r.blob.checksumInterval,
		checksums:        r.blob.checksums[:kept],
		userData:         r.blob.userData,
	})
}

func (r *recorder) recordInputs(s *inputSync) {
	if r.mode != modeRecording || r.needsState {
		return
	}
	if incorrect := s.minIncorrectFrame(); incorrect != nullFrame {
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

func (r *recorder) recordInput(frame Frame, input []byte) {
	size := r.inputSize()
	if r.mode != modeRecording || size == 0 || frame < r.startFrame {
		return
	}
	idx := int(frame - r.startFrame)
	if needed := (idx + 1) * size; len(r.blob.inputs) < needed {
		r.blob.inputs = slices.Grow(r.blob.inputs, needed-len(r.blob.inputs))[:needed]
	}
	copy(r.blob.inputs[idx*size:], input[:size])
}

func (r *recorder) recordState(state []byte, frame Frame) {
	if r.mode != modeRecording || len(state) == 0 || len(state) > r.blob.config.StateSize {
		return
	}
	s := make([]byte, r.blob.config.StateSize)
	copy(s, state)
	r.blob.initialState = s
	r.startFrame = frame + 1
	r.lastRecorded = frame
	r.lastChecksumFrame = frame
	r.needsState = false
}

func (r *recorder) setUserData(data []byte) error {
	if r.mode != modeRecording {
		return ErrNotRecording
	}
	r.blob.userData = slices.Clone(data)
	return nil
}

func (r *recorder) wantsChecksum(frame Frame) bool {
	if r.mode != modeRecording || r.needsState || r.blob.checksumInterval == 0 {
		return false
	}
	if frame < 0 || frame < r.startFrame || frame <= r.lastChecksumFrame {
		return false
	}
	return frame%Frame(r.blob.checksumInterval) == 0
}

// recordChecksums records the checksums of the frames up to and including
// upTo the storage still holds.
func (r *recorder) recordChecksums(st *stateRing, upTo Frame) {
	if r.mode != modeRecording || r.needsState || r.blob.checksumInterval == 0 {
		return
	}
	for f := max(r.lastChecksumFrame+1, r.startFrame); f <= upTo; f++ {
		if e := st.get(f); e.frame == f {
			r.recordChecksum(f, e.checksum)
		}
	}
	r.lastChecksumFrame = max(r.lastChecksumFrame, upTo)
}

func (r *recorder) recordChecksum(frame Frame, checksum uint32) {
	if !r.wantsChecksum(frame) {
		return
	}
	r.blob.checksums = append(r.blob.checksums, replayChecksum{frame - r.startFrame, checksum})
	r.lastChecksumFrame = frame
}

func (r *recorder) needsStateNow() bool {
	r.recordPendingState()
	return r.mode == modeRecording && r.needsState
}

func (r *recorder) pendingStateEntry() *stateEntry {
	r.pendingState = true
	return r.state
}

func (r *recorder) recordPendingState() {
	if !r.pendingState {
		return
	}
	r.pendingState = false
	r.recordState(r.state.state, r.state.frame)
}

func (r *recorder) loadReplay(data []byte) error {
	r.reset()
	blob, err := decodeReplay(data)
	if err != nil {
		return err
	}
	r.blob = *blob
	size := r.inputSize()
	if size == 0 || r.blob.config.Validate() != nil {
		r.reset()
		return ErrInvalidReplay
	}
	if len(r.blob.initialState) != 0 && len(r.blob.initialState) != r.blob.config.StateSize {
		r.reset()
		return ErrInvalidReplay
	}
	if r.blob.compressed {
		inputs, ok := unpackInputs(r.blob.inputs, size)
		if !ok {
			r.reset()
			return ErrInvalidReplay
		}
		r.blob.inputs = inputs
		r.blob.compressed = false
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

func (r *recorder) nextInput(dst []byte) bool {
	size := r.inputSize()
	if r.mode != modeReplaying || size == 0 {
		return false
	}
	off := int(r.currentFrame) * size
	if off+size > len(r.blob.inputs) {
		return false
	}
	copy(dst, r.blob.inputs[off:off+size])
	r.currentFrame++
	return true
}

// recordedChecksum returns the recorded checksum of a playback frame. Frames
// have to be asked in order.
func (r *recorder) recordedChecksum(frame Frame) (uint32, bool) {
	if r.mode != modeReplaying {
		return 0, false
	}
	cs := r.blob.checksums
	for r.nextChecksum < len(cs) && cs[r.nextChecksum].frame < frame {
		r.nextChecksum++
	}
	if r.nextChecksum >= len(cs) || cs[r.nextChecksum].frame != frame {
		return 0, false
	}
	return cs[r.nextChecksum].checksum, true
}

func (r *recorder) validChecksums() bool {
	if len(r.blob.checksums) == 0 {
		return true
	}
	if r.blob.checksumInterval <= 0 {
		return false
	}
	frames := len(r.blob.inputs) / r.inputSize()
	prev := nullFrame
	for _, e := range r.blob.checksums {
		if e.frame <= prev || int(e.frame) >= frames {
			return false
		}
		prev = e.frame
	}
	return true
}

// writeConfig writes the config in the layout of the C++ Config struct,
// which also holds the spectator delay and the stress check distance.
func writeConfig(w *writer, b *replayBlob) {
	c := &b.config
	w.u8(uint8(c.NumPlayers))
	w.u8(uint8(c.MaxSpectators))
	w.u8(uint8(c.PredictionWindow))
	w.u32(uint32(b.spectatorDelay))
	w.u32(uint32(c.InputSize))
	w.u32(uint32(c.StateSize))
	w.boolean(c.LimitedSaving)
	w.boolean(c.DesyncDetection)
	w.u32(uint32(b.checkDistance))
}

// readConfig reads what writeConfig wrote. Out of range values are caught by
// Config.Validate.
func readConfig(r *reader, b *replayBlob) {
	c := &b.config
	c.NumPlayers = int(r.u8())
	c.MaxSpectators = int(r.u8())
	c.PredictionWindow = int(r.u8())
	b.spectatorDelay = int(r.u32())
	c.InputSize = int(int32(r.u32()))
	c.StateSize = int(int32(r.u32()))
	c.LimitedSaving = r.boolean()
	c.DesyncDetection = r.boolean()
	b.checkDistance = int(r.u32())
}

func encodeReplay(b *replayBlob) []byte {
	// header, config and the length prefixes take well under 128 bytes.
	w := writer{buf: make([]byte, 0, 128+len(b.inputs)+len(b.initialState)+8*len(b.checksums)+len(b.userData))}
	w.u32(replayMagic)
	w.u32(replayVersion)
	w.boolean(b.compressed)
	writeConfig(&w, b)
	w.bytes(b.inputs)
	w.bytes(b.initialState)
	w.u32(uint32(b.checksumInterval))
	w.u32(uint32(len(b.checksums)))
	for _, c := range b.checksums {
		w.i32(int32(c.frame))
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
	readConfig(&r, b)
	b.inputs = r.bytes()
	b.initialState = r.bytes()
	if version == replayVersion {
		b.checksumInterval = int(int32(r.u32()))
		n := r.u32()
		if r.err == nil && uint64(n)*8 > uint64(len(r.buf)) {
			return nil, ErrInvalidReplay
		}
		b.checksums = make([]replayChecksum, 0, n)
		for range n {
			b.checksums = append(b.checksums, replayChecksum{frame: Frame(r.i32()), checksum: r.u32()})
		}
		b.userData = r.bytes()
	}
	if r.err != nil {
		return nil, ErrInvalidReplay
	}
	return b, nil
}
