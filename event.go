package gekkonet

// GameEventType is the kind of a [GameEvent].
type GameEventType int

const (
	// AdvanceEvent asks the game to simulate a frame with the given inputs.
	AdvanceEvent GameEventType = iota
	// SaveEvent asks the game to save its state with [GameEvent.Save].
	SaveEvent
	// LoadEvent asks the game to load the state returned by [GameEvent.State].
	LoadEvent
)

func (t GameEventType) String() string {
	switch t {
	case AdvanceEvent:
		return "Advance"
	case SaveEvent:
		return "Save"
	case LoadEvent:
		return "Load"
	}
	return "Unknown"
}

// GameEvent is something the game has to do this update.
type GameEvent struct {
	Type GameEventType
	// Frame is the frame advanced to, saved or loaded.
	Frame Frame

	// Inputs holds the inputs of every player, NumPlayers*InputSize bytes,
	// ordered by player handle. Only set for advance events.
	Inputs []byte
	// RollingBack is set when an advance event resimulates a frame.
	RollingBack bool
	// RunningAhead is set for runahead frames which will be rewound.
	RunningAhead bool

	// Portable is set for save events whose state is sent to another
	// machine (a late joining spectator), so it must not hold pointers or
	// other machine specific data.
	Portable bool

	entry *stateEntry
}

// Save stores a copy of state and its checksum for a save event. The
// checksum is used for desync detection and replay verification.
func (e *GameEvent) Save(state []byte, checksum uint32) {
	if e.entry == nil {
		return
	}
	e.entry.state = append(e.entry.state[:0], state...)
	e.entry.checksum = checksum
}

// SaveBuffer returns a reusable buffer, StateSize bytes long, which a save
// event can serialize into without allocating. Commit it with Save; passing
// a sub slice of the buffer to Save is allowed.
func (e *GameEvent) SaveBuffer() []byte {
	if e.entry == nil {
		return nil
	}
	if n := int(e.entry.size); cap(e.entry.state) < n {
		// entries of untrusted replays are allocated on first use.
		e.entry.state = make([]byte, n)
	}
	return e.entry.state[:cap(e.entry.state)]
}

// State returns the state a load event asks the game to load. The game must
// not modify or retain it.
func (e *GameEvent) State() []byte {
	if e.entry == nil {
		return nil
	}
	return e.entry.state
}

// gameEventSystem builds the per update list of game events, reusing their
// memory between updates.
type gameEventSystem struct {
	inputLen int
	events   []*GameEvent
	pool     []*GameEvent
	used     int
	scratch  []byte
}

func (g *gameEventSystem) init(inputLen uint32) {
	g.inputLen = int(inputLen)
	g.events = g.events[:0]
	g.pool = nil
	g.used = 0
	g.scratch = make([]byte, inputLen)
}

func (g *gameEventSystem) next() *GameEvent {
	if g.used == len(g.pool) {
		g.pool = append(g.pool, &GameEvent{})
	}
	ev := g.pool[g.used]
	g.used++
	inputs := ev.Inputs
	*ev = GameEvent{Inputs: inputs[:0]}
	g.events = append(g.events, ev)
	return ev
}

func (g *gameEventSystem) addAdvance(s *syncSystem, rollingBack, runningAhead bool) bool {
	frame, ok := s.currentInputs(g.scratch)
	if !ok {
		return false
	}
	ev := g.next()
	ev.Type = AdvanceEvent
	ev.Frame = frame
	ev.RollingBack = rollingBack
	ev.RunningAhead = runningAhead
	ev.Inputs = append(ev.Inputs, g.scratch...)
	return true
}

func (g *gameEventSystem) addSave(s *syncSystem, st *stateStorage, lastSaved *Frame) {
	frame := s.currentFrame
	g.addStateSave(frame, st.get(frame), false)
	if lastSaved != nil {
		*lastSaved = frame
	}
}

func (g *gameEventSystem) addLoad(s *syncSystem, st *stateStorage) {
	frame := s.currentFrame
	g.addStateLoad(frame, st.get(frame))
}

func (g *gameEventSystem) addStateSave(frame Frame, entry *stateEntry, portable bool) {
	entry.frame = frame
	ev := g.next()
	ev.Type = SaveEvent
	ev.Frame = frame
	ev.Portable = portable
	ev.entry = entry
}

func (g *gameEventSystem) addStateLoad(frame Frame, entry *stateEntry) {
	ev := g.next()
	ev.Type = LoadEvent
	ev.Frame = frame
	ev.entry = entry
}

func (g *gameEventSystem) addRunaheadSave(s *syncSystem, st *stateStorage) {
	g.addStateSave(s.currentFrame, st.runahead, false)
}

func (g *gameEventSystem) addRunaheadLoad(st *stateStorage) {
	g.addStateLoad(st.runahead.frame, st.runahead)
}

// reset makes the pooled events available again.
func (g *gameEventSystem) reset() { g.used = 0 }

// clear drops the current event list.
func (g *gameEventSystem) clear() { g.events = g.events[:0] }

// SessionEventType is the kind of a [SessionEvent].
type SessionEventType int

const (
	// PlayerSyncing reports handshake progress with an actor.
	PlayerSyncing SessionEventType = iota
	// PlayerConnected reports an actor finished connecting.
	PlayerConnected
	// PlayerDisconnected reports an actor was dropped.
	PlayerDisconnected
	// SessionStarted reports every actor connected and the game started.
	SessionStarted
	// SpectatorPaused reports a spectator ran out of buffered frames.
	SpectatorPaused
	// SpectatorUnpaused reports a spectator buffered enough frames again.
	SpectatorUnpaused
	// DesyncDetected reports a checksum mismatch with a remote player.
	DesyncDetected
	// ReplayFinished reports a replay session played its last input.
	ReplayFinished
	// ReplayDesync reports a replay frame whose checksum differs from the
	// recorded one.
	ReplayDesync
)

func (t SessionEventType) String() string {
	names := [...]string{"PlayerSyncing", "PlayerConnected", "PlayerDisconnected",
		"SessionStarted", "SpectatorPaused", "SpectatorUnpaused", "DesyncDetected",
		"ReplayFinished", "ReplayDesync"}
	if t >= 0 && int(t) < len(names) {
		return names[t]
	}
	return "Unknown"
}

// SessionEvent is something that happened to the session. Which fields are
// set depends on Type.
type SessionEvent struct {
	Type SessionEventType

	// Handle is the actor for PlayerSyncing, PlayerConnected,
	// PlayerDisconnected and DesyncDetected (the remote player).
	Handle int
	// SyncCurrent and SyncMax describe PlayerSyncing progress.
	SyncCurrent, SyncMax uint8

	// Frame is the frame of DesyncDetected and ReplayDesync.
	Frame Frame
	// LocalChecksum and RemoteChecksum are set for DesyncDetected. For
	// ReplayDesync LocalChecksum is the checksum the game returned and
	// RemoteChecksum the recorded one.
	LocalChecksum, RemoteChecksum uint32
}

type sessionEventSystem struct {
	events []SessionEvent
}

func (s *sessionEventSystem) reset()                 { s.events = s.events[:0] }
func (s *sessionEventSystem) add(ev SessionEvent)    { s.events = append(s.events, ev) }
func (s *sessionEventSystem) recent() []SessionEvent { return s.events }

func (s *sessionEventSystem) playerSyncing(h int, cur, max uint8) {
	s.add(SessionEvent{Type: PlayerSyncing, Handle: h, SyncCurrent: cur, SyncMax: max})
}
func (s *sessionEventSystem) playerConnected(h int) {
	s.add(SessionEvent{Type: PlayerConnected, Handle: h})
}
func (s *sessionEventSystem) playerDisconnected(h int) {
	s.add(SessionEvent{Type: PlayerDisconnected, Handle: h})
}
func (s *sessionEventSystem) sessionStarted()    { s.add(SessionEvent{Type: SessionStarted}) }
func (s *sessionEventSystem) spectatorPaused()   { s.add(SessionEvent{Type: SpectatorPaused}) }
func (s *sessionEventSystem) spectatorUnpaused() { s.add(SessionEvent{Type: SpectatorUnpaused}) }
func (s *sessionEventSystem) replayFinished()    { s.add(SessionEvent{Type: ReplayFinished}) }
func (s *sessionEventSystem) desyncDetected(frame Frame, remote int, local, remoteSum uint32) {
	s.add(SessionEvent{Type: DesyncDetected, Frame: frame, Handle: remote, LocalChecksum: local, RemoteChecksum: remoteSum})
}
func (s *sessionEventSystem) replayDesync(frame Frame, sum, recorded uint32) {
	s.add(SessionEvent{Type: ReplayDesync, Frame: frame, LocalChecksum: sum, RemoteChecksum: recorded})
}
