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

func (g *gameInput) equals(other []byte) bool {
	return len(g.input) != 0 && bytes.Equal(g.input, other[:len(g.input)])
}

// inputBuffer is a ring buffer holding the inputs of a single player,
// including predicted ones.
type inputBuffer struct {
	runningAhead     bool
	inputDelay       int
	predictionWindow int
	inputSize        int

	emptyInput []byte

	lastReceived       Frame
	lastPredicted      Frame
	firstPredicted     Frame
	incorrectPredicted []Frame // sorted ascending

	inputs []gameInput
}

func newInputBuffer(inputSize, size int) inputBuffer {
	b := inputBuffer{
		inputSize:      inputSize,
		lastReceived:   nullFrame,
		lastPredicted:  nullFrame,
		firstPredicted: nullFrame,
		emptyInput:     make([]byte, inputSize),
		inputs:         make([]gameInput, size),
	}
	backing := make([]byte, size*inputSize)
	for i := range b.inputs {
		b.inputs[i] = gameInput{frame: nullFrame, input: backing[i*inputSize : (i+1)*inputSize : (i+1)*inputSize]}
	}
	return b
}

// mod is the euclidean modulo, so negative frames wrap to the end of a ring.
func mod(f Frame, n int) int {
	m := int(f) % n
	if m < 0 {
		m += n
	}
	return m
}

func (b *inputBuffer) at(frame Frame) *gameInput {
	return &b.inputs[mod(frame, len(b.inputs))]
}

func (b *inputBuffer) addLocalInput(frame Frame, input []byte) {
	if b.at(frame).frame == nullFrame && b.inputDelay > 0 {
		for i := range b.inputDelay {
			b.addInput(Frame(i), b.emptyInput)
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

func (b *inputBuffer) setDelay(delay int) {
	if b.lastReceived == nullFrame || b.inputDelay == delay {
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
		return nullFrame
	}
	return b.incorrectPredicted[0]
}

func (b *inputBuffer) resetPrediction() {
	b.firstPredicted = nullFrame
	b.lastPredicted = nullFrame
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

func (b *inputBuffer) handleInputPrediction(frame Frame) bool {
	prev := b.at(frame - 1)
	slot := b.at(frame)
	if b.firstPredicted == nullFrame {
		if prev.frame == nullFrame {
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
	if b.firstPredicted == nullFrame {
		return b.predictionWindow > 0
	}
	return b.lastPredicted-b.firstPredicted+1 < Frame(b.predictionWindow)
}

// getInput copies the input of frame into dst and returns the frame it
// belongs to, or nullFrame when there is none.
func (b *inputBuffer) getInput(frame Frame, prediction bool, dst []byte) Frame {
	if b.lastReceived < frame {
		if !prediction {
			return nullFrame
		}
		switch {
		case b.lastPredicted != nullFrame && frame <= b.lastPredicted:
			// existing prediction
		case !b.runningAhead && b.canPredict() && b.handleInputPrediction(frame):
			// new prediction
		case b.runningAhead:
			// last known input without advancing the prediction state
			ref := b.lastPredicted
			if ref == nullFrame {
				ref = b.lastReceived
			}
			if ref == nullFrame {
				return nullFrame
			}
			copy(dst, b.at(ref).input)
			return b.at(ref).frame
		default:
			return nullFrame
		}
		slot := b.at(frame)
		copy(dst, slot.input)
		return slot.frame
	}
	slot := b.at(frame)
	if slot.frame != frame || slot.frame == nullFrame {
		return nullFrame
	}
	copy(dst, slot.input)
	return slot.frame
}
