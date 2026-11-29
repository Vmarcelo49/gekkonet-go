// Command ebiten is a graphical "sliders" demo: two colored squares moved
// with the keyboard, simulated by a gekkonet.GameSession.
//
// Controls: player uses WASD or the arrow keys.
//
// Network mode (over UDP), one instance per window:
//
//	go run . -local-port 7001 -remote 127.0.0.1:7002 -player 0
//	go run . -local-port 7002 -remote 127.0.0.1:7001 -player 1
//
// Local mode (no network): two local players, WASD for player 0 and arrow
// keys for player 1:
//
//	go run . -local
//
// This module is separate from the library so that the root module never
// depends on Ebitengine.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"hash/crc32"
	"image/color"
	"log"

	"github.com/hajimehoshi/ebiten/v2"
	"github.com/hajimehoshi/ebiten/v2/ebitenutil"
	"github.com/hajimehoshi/ebiten/v2/vector"

	"github.com/Vmarcelo49/gekkonet-go"
)

const (
	screenW, screenH = 640, 480
	squareSize       = 40
	moveSpeed        = 3 // pixels per frame

	// Input bitmask bits, one byte per player.
	bitLeft  = 1 << 0
	bitRight = 1 << 1
	bitUp    = 1 << 2
	bitDown  = 1 << 3
)

// game is the deterministic simulation: integer x/y positions for two
// players, 16 bytes in total (matching StateSize). Floats are avoided so the
// result is identical on every machine.
type game struct {
	pos [2][2]int32 // [player][0=x, 1=y]
}

func (g *game) encode(buf []byte) {
	for p := range g.pos {
		for c := range g.pos[p] {
			binary.LittleEndian.PutUint32(buf[(p*2+c)*4:], uint32(g.pos[p][c]))
		}
	}
}

func (g *game) decode(buf []byte) {
	for p := range g.pos {
		for c := range g.pos[p] {
			g.pos[p][c] = int32(binary.LittleEndian.Uint32(buf[(p*2+c)*4:]))
		}
	}
}

// step advances the game by one frame. inputs holds one bitmask byte per
// player, ordered by handle.
func (g *game) step(inputs []byte) {
	for p := range g.pos {
		in := inputs[p]
		var dx, dy int32
		if in&bitLeft != 0 {
			dx--
		}
		if in&bitRight != 0 {
			dx++
		}
		if in&bitUp != 0 {
			dy--
		}
		if in&bitDown != 0 {
			dy++
		}
		g.pos[p][0] = clamp(g.pos[p][0]+dx*moveSpeed, 0, screenW-squareSize)
		g.pos[p][1] = clamp(g.pos[p][1]+dy*moveSpeed, 0, screenH-squareSize)
	}
}

func clamp(v, lo, hi int32) int32 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// readMask returns the input bitmask for the keys of one local player.
func readMask(wasd, arrows bool) byte {
	var m byte
	if wasd {
		if ebiten.IsKeyPressed(ebiten.KeyA) {
			m |= bitLeft
		}
		if ebiten.IsKeyPressed(ebiten.KeyD) {
			m |= bitRight
		}
		if ebiten.IsKeyPressed(ebiten.KeyW) {
			m |= bitUp
		}
		if ebiten.IsKeyPressed(ebiten.KeyS) {
			m |= bitDown
		}
	}
	if arrows {
		if ebiten.IsKeyPressed(ebiten.KeyArrowLeft) {
			m |= bitLeft
		}
		if ebiten.IsKeyPressed(ebiten.KeyArrowRight) {
			m |= bitRight
		}
		if ebiten.IsKeyPressed(ebiten.KeyArrowUp) {
			m |= bitUp
		}
		if ebiten.IsKeyPressed(ebiten.KeyArrowDown) {
			m |= bitDown
		}
	}
	return m
}

// app implements ebiten.Game.
type app struct {
	sess         *gekkonet.GameSession
	local        bool // true: two local players, no network
	handles      []int
	remoteHandle int // -1 when there is no remote player
	g            game
	frame        int32
	needInput    bool // an input is consumed once its frame advances
}

// Update runs once per tick (60 per second). It supplies inputs, then
// processes the game events returned by the session.
func (a *app) Update() error {
	if a.needInput {
		if a.local {
			a.sess.AddLocalInput(a.handles[0], []byte{readMask(true, false)})
			a.sess.AddLocalInput(a.handles[1], []byte{readMask(false, true)})
		} else {
			// The network player may use either key set.
			a.sess.AddLocalInput(a.handles[0], []byte{readMask(true, true)})
		}
		a.needInput = false
	}

	for _, ev := range a.sess.Update() {
		switch ev.Type {
		case gekkonet.SaveEvent:
			buf := ev.SaveBuffer()
			a.g.encode(buf)
			ev.Save(buf, crc32.ChecksumIEEE(buf))
		case gekkonet.LoadEvent:
			a.g.decode(ev.State())
		case gekkonet.AdvanceEvent:
			a.g.step(ev.Inputs)
			if !ev.RollingBack {
				a.frame = ev.Frame
				a.needInput = true
			}
		}
	}

	for _, se := range a.sess.Events() {
		log.Printf("event: %s handle=%d", se.Type, se.Handle)
	}
	return nil
}

// Draw paints the background, both squares and the debug text overlay.
func (a *app) Draw(screen *ebiten.Image) {
	screen.Fill(color.RGBA{24, 24, 32, 255})

	colors := [2]color.Color{
		color.RGBA{230, 70, 70, 255},  // player 0: red
		color.RGBA{70, 130, 230, 255}, // player 1: blue
	}
	for p := range a.g.pos {
		vector.DrawFilledRect(screen,
			float32(a.g.pos[p][0]), float32(a.g.pos[p][1]),
			squareSize, squareSize, colors[p], false)
	}

	ping := "n/a (local)"
	if a.remoteHandle >= 0 {
		ping = fmt.Sprintf("%.1f ms", a.sess.NetworkStats(a.remoteHandle).AvgPing)
	}
	rb := a.sess.RollbackStats()
	ebitenutil.DebugPrint(screen, fmt.Sprintf(
		"frame: %d\nping: %s\nrollbacks: %d (last %d, max %d frames)\nframes ahead: %.2f",
		a.frame, ping, rb.TotalCount, rb.LastFrames, rb.MaxFrames, a.sess.FramesAhead()))
}

// Layout fixes the logical screen size.
func (a *app) Layout(outsideWidth, outsideHeight int) (int, int) {
	return screenW, screenH
}

func main() {
	localPort := flag.Uint("local-port", 7001, "UDP port this instance listens on")
	remote := flag.String("remote", "127.0.0.1:7002", "address of the other instance")
	player := flag.Int("player", 0, "which player this instance controls: 0 or 1")
	local := flag.Bool("local", false, "two local players on this machine, no network")
	flag.Parse()

	if *player != 0 && *player != 1 {
		log.Fatal("-player must be 0 or 1")
	}

	cfg := gekkonet.Config{
		NumPlayers:               2,
		InputSize:                1,
		StateSize:                16,
		MaxInputPredictionWindow: 8,
	}
	sess, err := gekkonet.NewGameSession(cfg)
	if err != nil {
		log.Fatal(err)
	}

	a := &app{sess: sess, local: *local, remoteHandle: -1, needInput: true}

	if *local {
		for i := 0; i < 2; i++ {
			h, err := sess.AddLocalPlayer()
			if err != nil {
				log.Fatal(err)
			}
			a.handles = append(a.handles, h)
		}
		ebiten.SetWindowTitle("gekkonet sliders - local")
	} else {
		adapter, err := gekkonet.NewUDPAdapter(uint16(*localPort))
		if err != nil {
			log.Fatal(err)
		}
		defer adapter.Close()
		sess.SetNetAdapter(adapter)

		// Handles follow the order of the Add calls, as in the online example.
		var localHandle int
		if *player == 0 {
			localHandle, _ = sess.AddLocalPlayer()
			a.remoteHandle, err = sess.AddRemotePlayer(gekkonet.Address(*remote))
		} else {
			a.remoteHandle, err = sess.AddRemotePlayer(gekkonet.Address(*remote))
			localHandle, _ = sess.AddLocalPlayer()
		}
		if err != nil {
			log.Fatal(err)
		}
		sess.SetLocalDelay(localHandle, 2)
		a.handles = []int{localHandle}
		ebiten.SetWindowTitle(fmt.Sprintf("gekkonet sliders - player %d", *player))
	}

	ebiten.SetWindowSize(screenW, screenH)
	ebiten.SetTPS(60)
	if err := ebiten.RunGame(a); err != nil {
		log.Fatal(err)
	}
}
