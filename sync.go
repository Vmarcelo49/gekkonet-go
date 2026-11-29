package gekkonet

// syncSystem holds the input buffers of every player and the current frame.
type syncSystem struct {
	numPlayers   int
	inputSize    int
	currentFrame Frame
	buffers      []inputBuffer
	scratch      []byte
}

func (s *syncSystem) init(numPlayers uint8, inputSize uint32, bufferSize uint32) {
	s.inputSize = int(inputSize)
	s.numPlayers = int(numPlayers)
	s.currentFrame = NullFrame + 1
	s.buffers = make([]inputBuffer, numPlayers)
	s.scratch = make([]byte, s.inputSize)
	for i := range s.buffers {
		s.buffers[i].init(0, 0, s.inputSize, bufferSize)
	}
}

func (s *syncSystem) valid(player int) bool { return player >= 0 && player < s.numPlayers }

func (s *syncSystem) addLocalInput(player int, input []byte) {
	if s.valid(player) {
		s.buffers[player].addLocalInput(s.currentFrame, input)
	}
}

func (s *syncSystem) addRemoteInput(player int, input []byte, frame Frame) {
	if s.valid(player) {
		s.buffers[player].addInput(frame, input)
	}
}

func (s *syncSystem) overwriteInput(player int, input []byte, frame Frame) {
	if s.valid(player) {
		s.buffers[player].overwriteInput(frame, input)
	}
}

func (s *syncSystem) incrementFrame() { s.currentFrame++ }

// spectatorInputs writes the confirmed inputs of every player for frame
// into dst, which must hold numPlayers*inputSize bytes.
func (s *syncSystem) spectatorInputs(dst []byte, frame Frame) bool {
	for i := range s.buffers {
		if s.buffers[i].getInput(frame, false, dst[i*s.inputSize:(i+1)*s.inputSize]) == NullFrame {
			return false
		}
	}
	return true
}

func (s *syncSystem) setRunaheadMode(on bool) {
	for i := range s.buffers {
		s.buffers[i].runningAhead = on
	}
}

// currentInputs writes the (possibly predicted) inputs of the current frame
// into dst.
func (s *syncSystem) currentInputs(dst []byte) (Frame, bool) {
	for i := range s.buffers {
		if s.buffers[i].getInput(s.currentFrame, true, dst[i*s.inputSize:(i+1)*s.inputSize]) == NullFrame {
			return NullFrame, false
		}
	}
	return s.currentFrame, true
}

func (s *syncSystem) localInput(player int, dst []byte, frame Frame) bool {
	return s.buffers[player].getInput(frame, false, dst) != NullFrame
}

func (s *syncSystem) setLocalDelay(player int, delay uint8) { s.buffers[player].setDelay(delay) }
func (s *syncSystem) localDelay(player int) uint8           { return s.buffers[player].inputDelay }

func (s *syncSystem) setPredictionWindow(player int, window uint8) {
	s.buffers[player].predictionWindow = window
}

func (s *syncSystem) minIncorrectFrame() Frame {
	min := maxFrame
	for i := range s.buffers {
		f := s.buffers[i].incorrectPredictionFrame()
		if f != NullFrame && f < min {
			min = f
		}
	}
	if min == maxFrame {
		return NullFrame
	}
	return min
}

func (s *syncSystem) minReceivedFrame() Frame {
	min := maxFrame
	for i := range s.buffers {
		if f := s.buffers[i].lastReceived; f < min {
			min = f
		}
	}
	if min == maxFrame {
		return NullFrame
	}
	return min
}

func (s *syncSystem) lastReceivedFrom(player int) Frame {
	if s.valid(player) {
		return s.buffers[player].lastReceived
	}
	return NullFrame
}

func (s *syncSystem) setLastReceivedFrame(frame Frame) {
	for i := range s.buffers {
		s.buffers[i].setLastReceivedFrame(frame)
	}
}

func (s *syncSystem) clearIncorrectFramesUpTo(limit Frame) {
	for i := range s.buffers {
		s.buffers[i].clearIncorrectFrames(limit)
	}
}
