package gekkonet

// inputSync holds the input buffers of every player and the current frame.
type inputSync struct {
	numPlayers   int
	inputSize    int
	currentFrame Frame
	buffers      []inputBuffer
}

// newInputSync creates the input buffers of every player, each holding
// bufferSize frames, starting at frame 0.
func newInputSync(numPlayers, inputSize, bufferSize int) inputSync {
	s := inputSync{
		numPlayers: numPlayers,
		inputSize:  inputSize,
		buffers:    make([]inputBuffer, numPlayers),
	}
	for i := range s.buffers {
		s.buffers[i] = newInputBuffer(inputSize, bufferSize)
	}
	return s
}

func (s *inputSync) valid(player int) bool { return player >= 0 && player < s.numPlayers }

func (s *inputSync) addLocalInput(player int, input []byte) {
	if s.valid(player) {
		s.buffers[player].addLocalInput(s.currentFrame, input)
	}
}

func (s *inputSync) addRemoteInput(player int, input []byte, frame Frame) {
	if s.valid(player) {
		s.buffers[player].addInput(frame, input)
	}
}

func (s *inputSync) overwriteInput(player int, input []byte, frame Frame) {
	if s.valid(player) {
		s.buffers[player].overwriteInput(frame, input)
	}
}

func (s *inputSync) incrementFrame() { s.currentFrame++ }

// spectatorInputs writes the confirmed inputs of every player for frame
// into dst, which must hold numPlayers*inputSize bytes.
func (s *inputSync) spectatorInputs(dst []byte, frame Frame) bool {
	for i := range s.buffers {
		if s.buffers[i].getInput(frame, false, dst[i*s.inputSize:(i+1)*s.inputSize]) == nullFrame {
			return false
		}
	}
	return true
}

func (s *inputSync) setRunaheadMode(on bool) {
	for i := range s.buffers {
		s.buffers[i].runningAhead = on
	}
}

// currentInputs writes the (possibly predicted) inputs of the current frame
// into dst.
func (s *inputSync) currentInputs(dst []byte) (Frame, bool) {
	for i := range s.buffers {
		if s.buffers[i].getInput(s.currentFrame, true, dst[i*s.inputSize:(i+1)*s.inputSize]) == nullFrame {
			return nullFrame, false
		}
	}
	return s.currentFrame, true
}

func (s *inputSync) localInput(player int, dst []byte, frame Frame) bool {
	return s.buffers[player].getInput(frame, false, dst) != nullFrame
}

func (s *inputSync) setLocalDelay(player, delay int) { s.buffers[player].setDelay(delay) }
func (s *inputSync) localDelay(player int) int       { return s.buffers[player].inputDelay }

func (s *inputSync) setPredictionWindow(player, window int) {
	s.buffers[player].predictionWindow = window
}

func (s *inputSync) minIncorrectFrame() Frame {
	lowest := maxFrame
	for i := range s.buffers {
		if f := s.buffers[i].incorrectPredictionFrame(); f != nullFrame {
			lowest = min(lowest, f)
		}
	}
	if lowest == maxFrame {
		return nullFrame
	}
	return lowest
}

func (s *inputSync) minReceivedFrame() Frame {
	lowest := maxFrame
	for i := range s.buffers {
		lowest = min(lowest, s.buffers[i].lastReceived)
	}
	if lowest == maxFrame {
		return nullFrame
	}
	return lowest
}

func (s *inputSync) lastReceivedFrom(player int) Frame {
	if s.valid(player) {
		return s.buffers[player].lastReceived
	}
	return nullFrame
}

func (s *inputSync) setLastReceivedFrame(frame Frame) {
	for i := range s.buffers {
		s.buffers[i].setLastReceivedFrame(frame)
	}
}

func (s *inputSync) clearIncorrectFramesUpTo(limit Frame) {
	for i := range s.buffers {
		s.buffers[i].clearIncorrectFrames(limit)
	}
}
