package gekkonet

// stateEntry is a saved game state the game fills through a save event.
type stateEntry struct {
	frame    Frame
	state    []byte
	checksum uint32
	// size is the StateSize of the session, the length of SaveBuffer.
	size uint32
}

func newStateEntry(size uint32) *stateEntry {
	return &stateEntry{frame: NullFrame, state: make([]byte, size), size: size}
}

// stateStorage is a ring of saved states used to roll back.
type stateStorage struct {
	states   []*stateEntry
	runahead *stateEntry
}

func (s *stateStorage) init(numStates, stateSize uint32, limited bool) {
	n := numStates + 2
	if limited {
		n = 2
	}
	s.states = make([]*stateEntry, n)
	for i := range s.states {
		s.states[i] = newStateEntry(stateSize)
	}
	s.runahead = newStateEntry(stateSize)
}

func (s *stateStorage) get(frame Frame) *stateEntry {
	n := uint32(len(s.states))
	if frame < 0 {
		frame += Frame(n)
	}
	return s.states[uint32(frame)%n]
}
