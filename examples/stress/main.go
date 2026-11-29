// Command stress runs a StressSession, which rolls back a fixed number of frames
// on every update and compares the checksums of resimulated frames. Any
// mismatch means the simulation is nondeterministic and raises a
// DesyncDetected event.
//
// By default the simulation is deterministic and no desync is reported.
// With -break, the step function stores a value taken from Go's randomized
// map iteration order into the state. Resimulated frames then produce
// different checksums, and the stress session reports DesyncDetected events.
//
// Usage:
//
//	go run ./examples/stress           # deterministic, expect no desyncs
//	go run ./examples/stress -break    # nondeterministic, expect desyncs
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"hash/crc32"
	"log"
	"math/rand/v2"

	"github.com/Vmarcelo49/gekkonet-go"
)

const targetFrames = 300

// game is the simulation state: one position and a salt value. Both are
// int32, so the state serializes to 8 bytes (matching StateSize).
type game struct {
	pos  int32
	salt int32
	brk  bool // when true, step injects nondeterminism
}

func (g *game) encode(buf []byte) {
	binary.LittleEndian.PutUint32(buf[0:], uint32(g.pos))
	binary.LittleEndian.PutUint32(buf[4:], uint32(g.salt))
}

func (g *game) decode(buf []byte) {
	g.pos = int32(binary.LittleEndian.Uint32(buf[0:]))
	g.salt = int32(binary.LittleEndian.Uint32(buf[4:]))
}

// step advances the simulation by one frame using the single player's input.
func (g *game) step(inputs []byte) {
	g.pos += int32(inputs[0]) - 1

	if g.brk {
		// Go randomizes map iteration order, so the first key seen differs
		// between runs. Because the salt is part of the saved state, the
		// checksum of a resimulated frame can differ from the original one.
		m := map[int32]bool{1: true, 2: true, 3: true, 4: true, 5: true}
		for k := range m {
			g.salt = k
			break
		}
	}
}

func main() {
	breakDeterminism := flag.Bool("break", false, "inject map-iteration nondeterminism into the state")
	checkDistance := flag.Int("distance", 7, "frames rolled back every update")
	flag.Parse()
	if err := run(*breakDeterminism, *checkDistance); err != nil {
		log.Fatal(err)
	}
}

func run(breakDeterminism bool, checkDistance int) error {
	cfg := gekkonet.Config{
		NumPlayers: 1,
		InputSize:  1,
		StateSize:  8,
	}
	sess, err := gekkonet.NewStressSession(cfg, checkDistance)
	if err != nil {
		return err
	}
	handle, err := sess.AddLocalPlayer()
	if err != nil {
		return err
	}

	rng := rand.New(rand.NewPCG(1, 2))
	g := game{brk: breakDeterminism}
	advanced := 0
	desyncs := 0

	for advanced < targetFrames {
		if err := sess.AddLocalInput(handle, []byte{byte(rng.IntN(3))}); err != nil {
			return err
		}

		for _, ev := range sess.Update() {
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

		// A desync is reported by the session as a session event.
		for _, se := range sess.Events() {
			if se.Type == gekkonet.DesyncDetected {
				desyncs++
				fmt.Printf("DesyncDetected frame=%d local=%08x remote=%08x\n",
					se.Frame, se.LocalChecksum, se.RemoteChecksum)
			} else {
				fmt.Printf("event: %s handle=%d\n", se.Type, se.Handle)
			}
		}
	}

	fmt.Printf("frames simulated: %d (break=%v)\n", advanced, breakDeterminism)
	fmt.Printf("final position: %d\n", g.pos)
	fmt.Printf("desyncs detected: %d\n", desyncs)
	return nil
}
