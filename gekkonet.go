// Package gekkonet is a pure Go port of GekkoNet, a rollback netcode library
// for deterministic games (https://github.com/HeatXD/GekkoNet).
//
// A game drives a session once per frame:
//
//	sess.AddLocalInput(player, input)
//	for _, ev := range sess.Update() {
//		switch ev.Type {
//		case gekkonet.SaveEvent:
//			ev.Save(game.Serialize(), game.Checksum())
//		case gekkonet.LoadEvent:
//			game.Deserialize(ev.State())
//		case gekkonet.AdvanceEvent:
//			game.Step(ev.Inputs)
//		}
//	}
//	for _, ev := range sess.Events() { ... }
//
// The session types are:
//
//   - [GameSession]: a session for an active player, local or networked.
//   - [StressSession]: a local session which constantly rolls back to test
//     the simulation for nondeterminism.
//   - [SpectatorSession]: a session watching a host which is playing.
//   - [ReplaySession]: a session which plays back a recorded replay.
//
// Sessions are not safe for concurrent use. Events and slices returned by a
// session stay valid until the next call that updates it.
package gekkonet

import (
	"errors"
	"time"
)

// Frame is a simulation frame number. NullFrame marks "no frame".
type Frame = int32

// NullFrame is the frame number used for "no frame".
const NullFrame Frame = -1

const maxFrame Frame = 1<<31 - 1

// Address identifies a remote peer for a [NetAdapter]. It is opaque to the
// library and only compared for equality; the built in [UDPAdapter] uses
// "ip:port" strings.
type Address string

// MaxFrameInputSize is the largest InputSize*NumPlayers a session accepts,
// so the inputs of a frame fit a single packet.
const MaxFrameInputSize = maxInputPacketPayload

// Config configures a session. The field types mirror the replay file format.
type Config struct {
	// NumPlayers is the amount of players in the session (local and remote).
	NumPlayers uint8
	// MaxSpectators is the amount of spectators a game session accepts.
	MaxSpectators uint8
	// MaxInputPredictionWindow is how many frames a session may predict ahead
	// of its remote players. It also decides how many states are kept around
	// for rolling back. 0 runs the session in lockstep. Clamped to 64.
	MaxInputPredictionWindow uint8
	// SpectatorDelay is the amount of frames a spectator buffers before
	// playing.
	SpectatorDelay uint32
	// InputSize is the size in bytes of the input of a single player.
	// InputSize*NumPlayers may be at most MaxFrameInputSize.
	InputSize uint32
	// StateSize is the maximum size in bytes of a saved game state. It is
	// required for late joining spectators and initial replay states.
	StateSize uint32
	// LimitedSaving makes the session save only the confirmed frame instead
	// of every frame, trading more resimulation for fewer saves.
	LimitedSaving bool
	// DesyncDetection exchanges state checksums between peers.
	DesyncDetection bool
	// CheckDistance is how far a stress session rolls back every frame.
	CheckDistance uint32
}

func (c *Config) validate() error {
	if c.NumPlayers == 0 {
		return errors.New("gekkonet: config needs at least one player")
	}
	if c.InputSize == 0 {
		return errors.New("gekkonet: config input size must be nonzero")
	}
	if uint64(c.InputSize)*uint64(c.NumPlayers) > MaxFrameInputSize {
		return errors.New("gekkonet: config inputs of all players exceed MaxFrameInputSize")
	}
	return nil
}

// PlayerType is the kind of actor added to a session.
type PlayerType int

const (
	LocalPlayer PlayerType = iota
	RemotePlayer
	Spectator
)

// Errors returned when adding actors or recording.
var (
	ErrSessionFull      = errors.New("gekkonet: session has no room for this actor")
	ErrSessionStarted   = errors.New("gekkonet: players cannot be added after the session started")
	ErrAddressRequired  = errors.New("gekkonet: remote actors require an address")
	ErrStateSizeNeeded  = errors.New("gekkonet: late spectators require a nonzero state size")
	ErrHostAlreadySet   = errors.New("gekkonet: spectator session already has a host")
	ErrNotRecording     = errors.New("gekkonet: session is not recording")
	ErrRecordingInvalid = errors.New("gekkonet: cannot record a session without inputs")
	ErrInvalidReplay    = errors.New("gekkonet: invalid replay data")
)

// Packet is a datagram received from a peer.
type Packet struct {
	Addr Address
	Data []byte
}

// NetAdapter is the transport a networked session sends and receives
// datagrams with. Delivery may be unreliable and unordered.
type NetAdapter interface {
	// Send sends a datagram to addr. data is only valid during the call.
	Send(addr Address, data []byte)
	// Receive returns every datagram that arrived since the previous call.
	// It must not block. The session does not keep the returned slices, so
	// an adapter may reuse their memory once Receive is called again.
	Receive() []Packet
}

// NetworkStats describes the connection to a remote actor.
type NetworkStats struct {
	KBSent     float32
	KBReceived float32
	LastPing   uint16
	AvgPing    float32
	Jitter     float32
}

// RollbackStats describes the rollbacks a session performed.
type RollbackStats struct {
	// TotalCount is the amount of rollbacks so far.
	TotalCount uint32
	// LastFrames is the amount of frames resimulated by the last rollback.
	LastFrames uint32
	// AvgFrames is the average amount of frames resimulated per rollback.
	AvgFrames float32
	// MaxFrames is the most frames resimulated by a single rollback.
	MaxFrames uint32
	// TotalStalls is the amount of updates which could not advance because
	// inputs were missing.
	TotalStalls uint32
}

// Session is implemented by every session type.
type Session interface {
	// Update advances the session and returns the events the game has to
	// handle, in order. The events stay valid until the next Update.
	Update() []*GameEvent
	// Events returns the session events raised by the last Update.
	Events() []SessionEvent
}

// Recorder is implemented by sessions which can record replays.
type Recorder interface {
	// StartRecording starts recording the confirmed inputs of the session.
	// With saveInitialState the session stores the state the recording
	// starts at, issuing a save event when it does not hold one already.
	// Inputs are compressed unless disableCompression is set.
	StartRecording(saveInitialState, disableCompression bool) error
	// StopRecording stops the recording and returns the serialized replay.
	StopRecording() []byte
	// PeekRecording returns the replay recorded so far without stopping.
	PeekRecording() []byte
	// RecordChecksums stores the checksums of saved confirmed frames whose
	// number is divisible by interval (0 disables it).
	RecordChecksums(interval uint32) error
	// SetReplayUserData stores a copy of application data in the recording.
	SetReplayUserData(data []byte) error
}

// clock returns monotonic milliseconds.
type clock func() uint64

var processStart = time.Now()

// monotonicMillis starts well above zero since the session treats a zero
// timestamp as "never happened".
func monotonicMillis() uint64 {
	return uint64(time.Since(processStart).Milliseconds()) + 1_000_000
}
