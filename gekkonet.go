package gekkonet

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// Frame is a simulation frame number. Frames start at 0.
type Frame int32

// nullFrame marks "no frame".
const nullFrame Frame = -1

const maxFrame Frame = math.MaxInt32

// Address identifies a peer for a [NetAdapter]. It is opaque to the library
// and only compared for equality. The udp package uses "ip:port" strings.
type Address string

// Limits of a [Config].
const (
	// MaxFrameInputSize is the largest InputSize*NumPlayers, so the inputs
	// of a frame fit a single packet.
	MaxFrameInputSize = maxInputPacketPayload
	// MaxPredictionWindow is the largest Config.PredictionWindow.
	MaxPredictionWindow = defaultInputBufferSize / 2
	// MaxLocalDelay is the largest local input delay.
	MaxLocalDelay = defaultInputBufferSize / 2
	// MaxRunahead is the largest number of runahead frames.
	MaxRunahead = math.MaxUint8
)

// Config configures a session. The zero value is not valid: NumPlayers and
// InputSize are required.
type Config struct {
	// NumPlayers is the number of players, local and remote, at most 255.
	NumPlayers int
	// InputSize is the size in bytes of the input of one player.
	// InputSize*NumPlayers may be at most MaxFrameInputSize.
	InputSize int
	// StateSize is the maximum size in bytes of a saved game state. It is
	// required for late joining spectators and initial replay states.
	StateSize int
	// PredictionWindow is how many frames a session may predict ahead of its
	// remote players, at most MaxPredictionWindow. It also decides how many
	// states are kept for rolling back. 0 runs the session in lockstep.
	PredictionWindow int
	// MaxSpectators is the number of spectators a game session accepts, at
	// most 255.
	MaxSpectators int
	// LimitedSaving makes the session save only the confirmed frame instead
	// of every frame, trading more resimulation for fewer saves.
	LimitedSaving bool
	// DesyncDetection exchanges state checksums between peers and raises
	// DesyncDetected when they disagree.
	DesyncDetection bool
}

// Validate reports whether the config can be used, wrapping
// [ErrInvalidConfig] with the reason when it cannot.
func (c Config) Validate() error {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, args...)...)
	}
	switch {
	case c.NumPlayers < 1 || c.NumPlayers > math.MaxUint8:
		return invalid("NumPlayers %d is outside [1, 255]", c.NumPlayers)
	case c.InputSize < 1:
		return invalid("InputSize %d must be positive", c.InputSize)
	case c.InputSize > MaxFrameInputSize/c.NumPlayers: // NumPlayers >= 1 already guaranteed above
		return invalid("InputSize %d with NumPlayers %d exceeds MaxFrameInputSize %d", c.InputSize, c.NumPlayers, MaxFrameInputSize)
	case c.StateSize < 0 || int64(c.StateSize) > math.MaxUint32:
		return invalid("StateSize %d is out of range", c.StateSize)
	case c.PredictionWindow < 0 || c.PredictionWindow > MaxPredictionWindow:
		return invalid("PredictionWindow %d is outside [0, %d]", c.PredictionWindow, MaxPredictionWindow)
	case c.MaxSpectators < 0 || c.MaxSpectators > math.MaxUint8:
		return invalid("MaxSpectators %d is outside [0, 255]", c.MaxSpectators)
	}
	return nil
}

func (c Config) frameInputSize() int { return c.InputSize * c.NumPlayers }

// checkRange returns an error wrapping [ErrOutOfRange] unless lo <= v <= hi.
func checkRange(name string, v, lo, hi int) error {
	if v < lo || v > hi {
		return fmt.Errorf("%w: %s %d is outside [%d, %d]", ErrOutOfRange, name, v, lo, hi)
	}
	return nil
}

// Errors returned by sessions. Errors may wrap them with details, so compare
// with [errors.Is].
var (
	ErrInvalidConfig       = errors.New("gekkonet: invalid config")
	ErrInvalidReplay       = errors.New("gekkonet: invalid replay")
	ErrSessionFull         = errors.New("gekkonet: session has no room for this actor")
	ErrSessionStarted      = errors.New("gekkonet: players cannot be added after the session started")
	ErrAddressRequired     = errors.New("gekkonet: remote actors require an address")
	ErrStateSizeNeeded     = errors.New("gekkonet: late spectators require a nonzero state size")
	ErrHostAlreadySet      = errors.New("gekkonet: spectator session already has a host")
	ErrUnknownPlayer       = errors.New("gekkonet: unknown player handle")
	ErrNotLocalPlayer      = errors.New("gekkonet: player is not local")
	ErrInputSize           = errors.New("gekkonet: input does not match the configured input size")
	ErrAlreadyDisconnected = errors.New("gekkonet: actor is already disconnected")
	ErrLockstep            = errors.New("gekkonet: lockstep sessions do not predict")
	ErrNotRecording        = errors.New("gekkonet: session is not recording")
	ErrOutOfRange          = errors.New("gekkonet: argument out of range")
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
	// Failures are not reported: the protocol treats them as packet loss.
	Send(addr Address, data []byte)
	// Receive returns every datagram that arrived since the previous call.
	// It must not block. The session does not keep the returned slices, so
	// an adapter may reuse their memory once Receive is called again.
	Receive() []Packet
}

// NetworkStats describes the connection to a remote actor.
type NetworkStats struct {
	// LastPing and AvgPing are round trip times, Jitter the mean difference
	// between consecutive ones.
	LastPing, AvgPing, Jitter time.Duration
	// KBSentPerSec and KBReceivedPerSec are the bandwidth of the last second.
	KBSentPerSec, KBReceivedPerSec float64
}

// RollbackStats describes the rollbacks a session performed.
type RollbackStats struct {
	// Count is the number of rollbacks so far.
	Count int
	// LastFrames is the number of frames resimulated by the last rollback.
	LastFrames int
	// AvgFrames is the average number of frames resimulated per rollback.
	AvgFrames float64
	// MaxFrames is the most frames resimulated by a single rollback.
	MaxFrames int
	// Stalls is the number of updates which could not advance because
	// inputs were missing.
	Stalls int
}

// Session is implemented by every session type.
type Session interface {
	// Update advances the session and returns the events the game has to
	// handle, in order. The events stay valid until the next Update.
	Update() []*GameEvent
	// Events returns the session events raised by the last Update.
	Events() []SessionEvent
}

// RecordOptions configures a recording.
type RecordOptions struct {
	// InitialState stores the state the recording starts at, so playback
	// can start mid game. The session issues a save event when it does not
	// hold the state already.
	InitialState bool
	// NoCompression stores the inputs as they are instead of packing them.
	NoCompression bool
	// ChecksumInterval stores the checksums of confirmed frames divisible by
	// it, which a replay session verifies. 0 stores none.
	ChecksumInterval int
	// UserData is stored in the replay, like a build id or the local player.
	UserData []byte
}

// Recorder is implemented by sessions which can record replays.
type Recorder interface {
	// StartRecording starts recording the confirmed inputs of the session.
	StartRecording(opts RecordOptions) error
	// StopRecording stops the recording and returns the serialized replay,
	// or nil when the session is not recording.
	StopRecording() []byte
	// PeekRecording returns the replay recorded so far without stopping.
	PeekRecording() []byte
	// SetReplayUserData replaces the user data of the current recording.
	SetReplayUserData(data []byte) error
}

// clock returns the time elapsed since an epoch. Timestamps start at
// clockEpoch so a zero timestamp always reads as long ago.
type clock func() time.Duration

const clockEpoch = time.Hour

var processStart = time.Now()

func monotonicClock() time.Duration { return time.Since(processStart) + clockEpoch }
