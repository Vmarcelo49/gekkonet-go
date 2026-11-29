package gekkonet_test

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"log"

	"github.com/Vmarcelo49/gekkonet-go"
)

// counter is a deterministic game: it adds the inputs of every frame.
type counter struct{ total uint32 }

func (c *counter) handle(events []*gekkonet.GameEvent) {
	for _, ev := range events {
		switch ev.Type {
		case gekkonet.SaveEvent:
			state := binary.LittleEndian.AppendUint32(ev.SaveBuffer()[:0], c.total)
			ev.Save(state, crc32.ChecksumIEEE(state))
		case gekkonet.LoadEvent:
			c.total = binary.LittleEndian.Uint32(ev.State())
		case gekkonet.AdvanceEvent:
			for _, in := range ev.Inputs {
				c.total += uint32(in)
			}
		}
	}
}

func Example() {
	sess, err := gekkonet.NewGameSession(gekkonet.Config{
		NumPlayers:       2,
		InputSize:        1,
		StateSize:        4,
		PredictionWindow: 8,
	})
	if err != nil {
		log.Fatal(err)
	}
	p1, _ := sess.AddLocalPlayer()
	p2, _ := sess.AddLocalPlayer()

	var game counter
	for range 60 {
		if err := sess.AddLocalInput(p1, []byte{1}); err != nil {
			log.Fatal(err)
		}
		if err := sess.AddLocalInput(p2, []byte{2}); err != nil {
			log.Fatal(err)
		}
		game.handle(sess.Update())
	}
	fmt.Println(game.total)
	// Output: 180
}

func ExampleReplaySession() {
	sess, _ := gekkonet.NewGameSession(gekkonet.Config{NumPlayers: 1, InputSize: 1, StateSize: 4})
	p, _ := sess.AddLocalPlayer()
	if err := sess.StartRecording(gekkonet.RecordOptions{ChecksumInterval: 10}); err != nil {
		log.Fatal(err)
	}
	var game counter
	for f := range 30 {
		_ = sess.AddLocalInput(p, []byte{byte(f % 4)})
		game.handle(sess.Update())
	}
	replay := sess.StopRecording()

	rs, err := gekkonet.NewReplaySession(replay)
	if err != nil {
		log.Fatal(err)
	}
	var playback counter
	for !rs.Finished() {
		playback.handle(rs.Update())
		for _, ev := range rs.Events() {
			fmt.Println(ev.Type)
		}
	}
	fmt.Println(playback.total == game.total)
	// Output:
	// SessionStarted
	// ReplayFinished
	// true
}
