package gekkonet

import "strconv"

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
		return "AdvanceEvent"
	case SaveEvent:
		return "SaveEvent"
	case LoadEvent:
		return "LoadEvent"
	}
	return "GameEventType(" + strconv.Itoa(int(t)) + ")"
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
// checksum is used for desync detection and replay verification. It panics
// when called on another event type.
func (e *GameEvent) Save(state []byte, checksum uint32) {
	if e.Type != SaveEvent || e.entry == nil {
		panic("gekkonet: Save called on a " + e.Type.String() + " event")
	}
	e.entry.state = append(e.entry.state[:0], state...)
	e.entry.checksum = checksum
}

// SaveBuffer returns a reusable buffer, StateSize bytes long, which a save
// event can serialize into without allocating. Commit it with Save; passing
// a sub slice of the buffer to Save is allowed.
func (e *GameEvent) SaveBuffer() []byte {
	if e.Type != SaveEvent || e.entry == nil {
		return nil
	}
	if n := e.entry.size; cap(e.entry.state) < n {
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

// eventQueue builds the per update list of game events, reusing their
// memory between updates.
type eventQueue struct {
	inputLen int
	events   []*GameEvent
	pool     []*GameEvent
	used     int
	scratch  []byte
}

func newEventQueue(inputLen int) eventQueue {
	return eventQueue{inputLen: inputLen, scratch: make([]byte, inputLen)}
}

func (g *eventQueue) next() *GameEvent {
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

func (g *eventQueue) addAdvance(s *inputSync, rollingBack, runningAhead bool) bool {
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

func (g *eventQueue) addSave(s *inputSync, st *stateRing, lastSaved *Frame) {
	frame := s.currentFrame
	g.addStateSave(frame, st.get(frame), false)
	if lastSaved != nil {
		*lastSaved = frame
	}
}

func (g *eventQueue) addLoad(s *inputSync, st *stateRing) {
	frame := s.currentFrame
	g.addStateLoad(frame, st.get(frame))
}

func (g *eventQueue) addStateSave(frame Frame, entry *stateEntry, portable bool) {
	entry.frame = frame
	ev := g.next()
	ev.Type = SaveEvent
	ev.Frame = frame
	ev.Portable = portable
	ev.entry = entry
}

func (g *eventQueue) addStateLoad(frame Frame, entry *stateEntry) {
	ev := g.next()
	ev.Type = LoadEvent
	ev.Frame = frame
	ev.entry = entry
}

func (g *eventQueue) addRunaheadSave(s *inputSync, st *stateRing) {
	g.addStateSave(s.currentFrame, st.runahead, false)
}

func (g *eventQueue) addRunaheadLoad(st *stateRing) {
	g.addStateLoad(st.runahead.frame, st.runahead)
}

// reset makes the pooled events available again.
func (g *eventQueue) reset() { g.used = 0 }

// clear drops the current event list.
func (g *eventQueue) clear() { g.events = g.events[:0] }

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
	return "SessionEventType(" + strconv.Itoa(int(t)) + ")"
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

type sessionEventLog struct {
	events []SessionEvent
}

func (s *sessionEventLog) reset()                 { s.events = s.events[:0] }
func (s *sessionEventLog) add(ev SessionEvent)    { s.events = append(s.events, ev) }
func (s *sessionEventLog) recent() []SessionEvent { return s.events }

func (s *sessionEventLog) playerSyncing(h int, cur, max uint8) {
	s.add(SessionEvent{Type: PlayerSyncing, Handle: h, SyncCurrent: cur, SyncMax: max})
}
func (s *sessionEventLog) playerConnected(h int) {
	s.add(SessionEvent{Type: PlayerConnected, Handle: h})
}
func (s *sessionEventLog) playerDisconnected(h int) {
	s.add(SessionEvent{Type: PlayerDisconnected, Handle: h})
}
func (s *sessionEventLog) sessionStarted()    { s.add(SessionEvent{Type: SessionStarted}) }
func (s *sessionEventLog) spectatorPaused()   { s.add(SessionEvent{Type: SpectatorPaused}) }
func (s *sessionEventLog) spectatorUnpaused() { s.add(SessionEvent{Type: SpectatorUnpaused}) }
func (s *sessionEventLog) replayFinished()    { s.add(SessionEvent{Type: ReplayFinished}) }
func (s *sessionEventLog) desyncDetected(frame Frame, remote int, local, remoteSum uint32) {
	s.add(SessionEvent{Type: DesyncDetected, Frame: frame, Handle: remote, LocalChecksum: local, RemoteChecksum: remoteSum})
}
func (s *sessionEventLog) replayDesync(frame Frame, sum, recorded uint32) {
	s.add(SessionEvent{Type: ReplayDesync, Frame: frame, LocalChecksum: sum, RemoteChecksum: recorded})
}
