// Command replay records a local GameSession for 200 frames, then plays the
// recording back with a ReplaySession and checks that the replayed final
// state matches the state the recording ended in.
//
// The recording stores the initial state, the confirmed inputs, a checksum
// every frame (ChecksumInterval 1) and application data ("demo").
//
// Usage:
//
//	go run ./examples/replay
package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"math/rand/v2"

	"github.com/Vmarcelo49/gekkonet-go"
)

const targetFrames = 200

// game is the deterministic simulation: two int32 positions (8 bytes).
type game struct {
	pos [2]int32
}

func (g *game) encode(buf []byte) {
	binary.LittleEndian.PutUint32(buf[0:], uint32(g.pos[0]))
	binary.LittleEndian.PutUint32(buf[4:], uint32(g.pos[1]))
}

func (g *game) decode(buf []byte) {
	g.pos[0] = int32(binary.LittleEndian.Uint32(buf[0:]))
	g.pos[1] = int32(binary.LittleEndian.Uint32(buf[4:]))
}

// step advances the game by one frame. inputs holds one byte per player.
func (g *game) step(inputs []byte) {
	for i := range g.pos {
		g.pos[i] += (int32(inputs[i]) - 1) * 2
	}
}

// handleEvents applies the game events returned by a session Update. It
// returns the number of advanced (non-rollback) frames. Replay sessions
// never need rollbacks, so the same handler works for both phases.
func handleEvents(g *game, events []*gekkonet.GameEvent) int {
	advanced := 0
	for _, ev := range events {
		switch ev.Type {
		case gekkonet.SaveEvent:
			buf := ev.SaveBuffer()[:8]
			g.encode(buf)
			ev.Save(buf, crc32.ChecksumIEEE(buf))
		case gekkonet.LoadEvent:
			g.decode(ev.State())
		case gekkonet.AdvanceEvent:
			g.step(ev.Inputs)
			if !ev.RollingBack {
				advanced++
			}
		}
	}
	return advanced
}

var cfg = gekkonet.Config{
	NumPlayers:       2,
	InputSize:        1,
	StateSize:        8,
	PredictionWindow: 8,
}

// record runs a local game session and returns the serialized replay and the
// final game state the recording ended in.
func record() ([]byte, [2]int32, error) {
	sess, err := gekkonet.NewGameSession(cfg)
	if err != nil {
		return nil, [2]int32{}, err
	}
	var handles [2]int
	for i := range handles {
		if handles[i], err = sess.AddLocalPlayer(); err != nil {
			return nil, [2]int32{}, err
		}
	}

	// Save the initial state, store a checksum for every frame, and attach
	// application data to the replay.
	err = sess.StartRecording(gekkonet.RecordOptions{
		InitialState:     true,
		ChecksumInterval: 1,
		UserData:         []byte("demo"),
	})
	if err != nil {
		return nil, [2]int32{}, err
	}

	rng := rand.New(rand.NewPCG(99, 5))
	var g game
	advanced := 0
	for advanced < targetFrames {
		for _, h := range handles {
			if err := sess.AddLocalInput(h, []byte{byte(rng.IntN(3))}); err != nil {
				return nil, [2]int32{}, err
			}
		}
		advanced += handleEvents(&g, sess.Update())
	}

	return sess.StopRecording(), g.pos, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	data, recorded, err := record()
	if err != nil {
		return err
	}
	fmt.Printf("recorded %d frames, %d bytes, final positions %v\n",
		targetFrames, len(data), recorded)

	replay, err := gekkonet.NewReplaySession(data)
	if err != nil {
		return err
	}

	// Play the replay until the session reports it is finished. Each frame
	// is simulated with the recorded inputs, so g should end in the same
	// state as the recording did.
	var g game
	frames := 0
	finished := false
	desyncs := 0
	for i := 0; i < 100000 && !finished; i++ {
		frames += handleEvents(&g, replay.Update())
		for _, se := range replay.Events() {
			switch se.Type {
			case gekkonet.ReplayFinished:
				finished = true
			case gekkonet.ReplayDesync:
				desyncs++
				fmt.Printf("ReplayDesync frame=%d got=%08x recorded=%08x\n",
					se.Frame, se.LocalChecksum, se.RemoteChecksum)
			}
		}
	}
	if !finished {
		return errors.New("replay never reported ReplayFinished")
	}

	match := g.pos == recorded
	fmt.Printf("replayed %d frames, finished=%v, desyncs=%d\n", frames, finished, desyncs)
	fmt.Printf("replayed positions %v, recorded positions %v, match=%v\n", g.pos, recorded, match)
	fmt.Printf("user data: %q\n", replay.UserData())
	if !match || desyncs > 0 {
		return errors.New("replay does not match the recording")
	}
	return nil
}
