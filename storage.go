package gekkonet

// stateEntry is a saved game state the game fills through a save event.
type stateEntry struct {
	frame    Frame
	state    []byte
	checksum uint32
	// size is the StateSize of the session, the length of SaveBuffer.
	size int
}

func newStateEntry(size int) *stateEntry {
	return &stateEntry{frame: nullFrame, state: make([]byte, size), size: size}
}

// stateRing is a ring of saved states used to roll back.
type stateRing struct {
	states   []*stateEntry
	runahead *stateEntry
}

// newStateRing holds the states of the last window frames plus the
// confirmed one, or only the latest two with limited saving.
func newStateRing(window, stateSize int, limited bool) stateRing {
	n := window + 2
	if limited {
		n = 2
	}
	s := stateRing{states: make([]*stateEntry, n), runahead: newStateEntry(stateSize)}
	for i := range s.states {
		s.states[i] = newStateEntry(stateSize)
	}
	return s
}

func (s *stateRing) get(frame Frame) *stateEntry { return s.states[mod(frame, len(s.states))] }
