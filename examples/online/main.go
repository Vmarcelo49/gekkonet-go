// Command online runs a two-player networked GameSession over UDP.
//
// Run one instance per terminal, each with its own local port and pointing
// at the other one. Player handles are assigned in the order players are
// added, so -player selects which handle this instance controls.
//
//	# terminal 1
//	go run ./examples/online -local-port 7001 -remote 127.0.0.1:7002 -player 0 -frames 300
//
//	# terminal 2
//	go run ./examples/online -local-port 7002 -remote 127.0.0.1:7001 -player 1 -frames 300
//
// Both instances step the same two-position game. Inputs are exchanged over
// the network and rollbacks correct mispredicted frames.
package main

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"log"
	"math/rand/v2"
	"time"

	"github.com/Vmarcelo49/gekkonet-go"
	"github.com/Vmarcelo49/gekkonet-go/udp"
)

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

// step advances the game by one frame. inputs holds one byte per player,
// ordered by handle: 0 = left, 1 = none, 2 = right.
func (g *game) step(inputs []byte) {
	for i := range g.pos {
		g.pos[i] += (int32(inputs[i]) - 1) * 2
	}
}

type options struct {
	localPort int
	remote    string
	player    int
	frames    int
}

func main() {
	var o options
	flag.IntVar(&o.localPort, "local-port", 7001, "UDP port this instance listens on")
	flag.StringVar(&o.remote, "remote", "127.0.0.1:7002", "address of the other instance")
	flag.IntVar(&o.player, "player", 0, "which player this instance controls: 0 or 1")
	flag.IntVar(&o.frames, "frames", 600, "frames to simulate before exiting")
	flag.Parse()
	if err := run(o); err != nil {
		log.Fatal(err)
	}
}

func run(o options) error {
	switch {
	case o.player != 0 && o.player != 1:
		return errors.New("-player must be 0 or 1")
	case o.localPort < 0 || o.localPort > 65535:
		return fmt.Errorf("-local-port %d is not a port", o.localPort)
	case o.frames < 1:
		return errors.New("-frames must be positive")
	}

	cfg := gekkonet.Config{
		NumPlayers:       2,
		InputSize:        1,
		StateSize:        8,
		PredictionWindow: 8,
		// peers exchange checksums of confirmed frames and raise
		// DesyncDetected when they disagree.
		DesyncDetection: true,
	}
	sess, err := gekkonet.NewGameSession(cfg)
	if err != nil {
		return err
	}

	adapter, err := udp.Listen(fmt.Sprintf(":%d", o.localPort))
	if err != nil {
		return err
	}
	defer adapter.Close()
	sess.SetNetAdapter(adapter)

	// Handles follow the order of AddLocalPlayer/AddRemotePlayer calls.
	var localHandle, remoteHandle int
	var lerr, rerr error
	if o.player == 0 {
		localHandle, lerr = sess.AddLocalPlayer()
		remoteHandle, rerr = sess.AddRemotePlayer(gekkonet.Address(o.remote))
	} else {
		remoteHandle, rerr = sess.AddRemotePlayer(gekkonet.Address(o.remote))
		localHandle, lerr = sess.AddLocalPlayer()
	}
	if err := errors.Join(lerr, rerr); err != nil {
		return err
	}
	// Delay local input by 2 frames to reduce mispredictions over the network.
	if err := sess.SetLocalDelay(localHandle, 2); err != nil {
		return err
	}

	fmt.Printf("player %d listening on %v, local handle=%d remote handle=%d\n",
		o.player, adapter.LocalAddr(), localHandle, remoteHandle)

	// Pace the loop at 60 Hz. The game only advances when the session has
	// something to simulate, so the ticker drives the input rate.
	ticker := time.NewTicker(time.Second / 60)
	defer ticker.Stop()

	// Each player uses its own seeded sequence of inputs.
	rng := rand.New(rand.NewPCG(uint64(o.player)+1, 1000))
	var g game
	advanced := 0
	var lastFrame gekkonet.Frame
	needInput := true // an input is consumed once its frame advances
	desyncs := 0

	for advanced < o.frames {
		<-ticker.C

		if needInput {
			if err := sess.AddLocalInput(localHandle, []byte{byte(rng.IntN(3))}); err != nil {
				return err
			}
			needInput = false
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
					lastFrame = ev.Frame
					needInput = true
				}
			}
		}

		for _, se := range sess.Events() {
			if se.Type == gekkonet.DesyncDetected {
				desyncs++
				fmt.Printf("event: %s frame=%d local=%08x remote=%08x\n", se.Type, se.Frame, se.LocalChecksum, se.RemoteChecksum)
				continue
			}
			fmt.Printf("event: %s handle=%d\n", se.Type, se.Handle)
		}

		// Simple time sync: if we are more than one frame ahead of the remote
		// player, sleep a little extra so the other side can catch up.
		if sess.FramesAhead() >= 1 {
			time.Sleep(2 * time.Millisecond)
		}

		if advanced > 0 && advanced%60 == 0 {
			stats, _ := sess.NetworkStats(remoteHandle)
			rb := sess.RollbackStats()
			fmt.Printf("frame=%d pos=%v avg_ping=%v rollbacks=%d last_rollback_frames=%d max_rollback_frames=%d\n",
				lastFrame, g.pos, stats.AvgPing, rb.Count, rb.LastFrames, rb.MaxFrames)
		}
	}

	// Keep answering packets for a moment so the peer receives our last
	// inputs and can finish its own frame count.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		<-ticker.C
		sess.NetworkPoll()
	}

	rb := sess.RollbackStats()
	// the last few frames may still be predicted when the loop ends, so
	// the final positions of both peers can differ slightly; the checksums
	// of confirmed frames are what must agree.
	fmt.Printf("done: frames=%d final pos=%v desyncs=%d\n", advanced, g.pos, desyncs)
	fmt.Printf("rollbacks=%d stalls=%d\n", rb.Count, rb.Stalls)
	if desyncs > 0 {
		return fmt.Errorf("%d desyncs detected", desyncs)
	}
	return nil
}
