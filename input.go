package gekkonet

import (
	"bytes"
	"slices"
)

const defaultInputBufferSize = 128

type gameInput struct {
	frame Frame
	input []byte
}

func (g *gameInput) set(frame Frame, input []byte) {
	g.frame = frame
	copy(g.input, input)
}

func (g *gameInput) setFrom(other *gameInput) {
	g.set(other.frame, other.input)
}

func (g *gameInput) equals(other []byte) bool {
	return len(g.input) != 0 && bytes.Equal(g.input, other[:len(g.input)])
}

// inputBuffer is a ring buffer holding the inputs of a single player,
// including predicted ones.
type inputBuffer struct {
	runningAhead     bool
	inputDelay       uint8
	predictionWindow uint8
	inputSize        int
	size             uint32

	emptyInput []byte

	lastReceived       Frame
	lastPredicted      Frame
	firstPredicted     Frame
	incorrectPredicted []Frame // sorted ascending

	inputs []gameInput
}

func (b *inputBuffer) init(delay, window uint8, inputSize int, size uint32) {
	b.inputDelay = delay
	b.inputSize = inputSize
	b.size = size
	b.predictionWindow = window
	b.runningAhead = false
	b.lastReceived = NullFrame
	b.lastPredicted = NullFrame
	b.firstPredicted = NullFrame
	b.incorrectPredicted = b.incorrectPredicted[:0]
	b.emptyInput = make([]byte, inputSize)
	b.inputs = make([]gameInput, size)
	backing := make([]byte, int(size)*inputSize)
	for i := range b.inputs {
		b.inputs[i] = gameInput{frame: NullFrame, input: backing[i*inputSize : (i+1)*inputSize : (i+1)*inputSize]}
	}
}

// at mirrors the C++ unsigned modulo indexing.
func (b *inputBuffer) at(frame Frame) *gameInput {
	return &b.inputs[uint32(frame)%b.size]
}

func (b *inputBuffer) addLocalInput(frame Frame, input []byte) {
	if b.at(frame).frame == NullFrame && b.inputDelay > 0 {
		for i := range Frame(b.inputDelay) {
			b.addInput(i, b.emptyInput)
		}
	}
	b.addInput(frame+Frame(b.inputDelay), input)
}

func (b *inputBuffer) addInput(frame Frame, input []byte) {
	// only allow sequential input insertion
	if frame != b.lastReceived+1 {
		return
	}
	slot := b.at(frame)
	if b.firstPredicted == frame {
		if !slot.equals(input) {
			// incorrect prediction
			b.incorrectPredicted = append(b.incorrectPredicted, b.firstPredicted)
			if b.firstPredicted == b.lastPredicted {
				slot.set(frame, input)
				b.resetPrediction()
			} else {
				// repeat the correct input instead of the wrong one.
				for f := b.firstPredicted; f <= b.lastPredicted; f++ {
					b.at(f).set(f, input)
				}
				b.firstPredicted++
			}
		} else if b.firstPredicted == b.lastPredicted {
			b.resetPrediction()
		} else {
			b.firstPredicted++
		}
	} else {
		slot.set(frame, input)
	}
	b.lastReceived++
}

func (b *inputBuffer) overwriteInput(frame Frame, input []byte) {
	if frame < 0 || frame > b.lastReceived {
		return
	}
	slot := b.at(frame)
	if slot.frame != frame || slot.equals(input) {
		return
	}
	slot.set(frame, input)
	// register the frame as a misprediction so the next rollback corrects it.
	idx, found := slices.BinarySearch(b.incorrectPredicted, frame)
	if !found {
		b.incorrectPredicted = slices.Insert(b.incorrectPredicted, idx, frame)
	}
}

func (b *inputBuffer) setDelay(delay uint8) {
	if b.lastReceived == NullFrame || b.inputDelay == delay {
		b.inputDelay = delay
		return
	}
	if b.inputDelay < delay {
		// expand the delay with the last input received
		b.inputDelay = delay
		last := b.lastReceived
		prev := slices.Clone(b.at(last).input)
		for i := Frame(1); i <= Frame(b.inputDelay); i++ {
			b.addInput(last+i, prev)
		}
		return
	}
	// shrinking the delay drops local inputs until the local machine catches up.
	b.inputDelay = delay
}

func (b *inputBuffer) incorrectPredictionFrame() Frame {
	if len(b.incorrectPredicted) == 0 {
		return NullFrame
	}
	return b.incorrectPredicted[0]
}

func (b *inputBuffer) resetPrediction() {
	b.firstPredicted = NullFrame
	b.lastPredicted = NullFrame
}

func (b *inputBuffer) setLastReceivedFrame(frame Frame) {
	b.lastReceived = frame
	b.resetPrediction()
	b.incorrectPredicted = b.incorrectPredicted[:0]
}

func (b *inputBuffer) clearIncorrectFrames(limit Frame) {
	n := 0
	for n < len(b.incorrectPredicted) && b.incorrectPredicted[n] <= limit {
		n++
	}
	b.incorrectPredicted = append(b.incorrectPredicted[:0], b.incorrectPredicted[n:]...)
}

func (b *inputBuffer) previousFrame(frame Frame) Frame {
	if frame-1 < 0 {
		return Frame(b.size) - frame - 1
	}
	return frame - 1
}

func (b *inputBuffer) handleInputPrediction(frame Frame) bool {
	prev := b.at(b.previousFrame(frame))
	slot := b.at(frame)
	if b.firstPredicted == NullFrame {
		if prev.frame == NullFrame {
			slot.set(frame, b.emptyInput)
		} else {
			slot.set(frame, prev.input)
		}
		b.firstPredicted = frame
		b.lastPredicted = frame
		return true
	}
	diff := b.lastPredicted - b.firstPredicted + 1
	if Frame(b.predictionWindow) > diff {
		slot.set(frame, prev.input)
		b.lastPredicted = frame
		return true
	}
	return false
}

func (b *inputBuffer) canPredict() bool {
	if b.firstPredicted == NullFrame {
		return b.predictionWindow > 0
	}
	return b.lastPredicted-b.firstPredicted+1 < Frame(b.predictionWindow)
}

// getInput copies the input of frame into dst and returns the frame it
// belongs to, or NullFrame when there is none.
func (b *inputBuffer) getInput(frame Frame, prediction bool, dst []byte) Frame {
	if b.lastReceived < frame {
		if !prediction {
			return NullFrame
		}
		switch {
		case b.lastPredicted != NullFrame && frame <= b.lastPredicted:
			// existing prediction
		case !b.runningAhead && b.canPredict() && b.handleInputPrediction(frame):
			// new prediction
		case b.runningAhead:
			// last known input without advancing the prediction state
			ref := b.lastPredicted
			if ref == NullFrame {
				ref = b.lastReceived
			}
			if ref == NullFrame {
				return NullFrame
			}
			copy(dst, b.at(ref).input)
			return b.at(ref).frame
		default:
			return NullFrame
		}
		slot := b.at(frame)
		copy(dst, slot.input)
		return slot.frame
	}
	slot := b.at(frame)
	if slot.frame != frame || slot.frame == NullFrame {
		return NullFrame
	}
	copy(dst, slot.input)
	return slot.frame
}
