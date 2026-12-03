package gekkonet

import (
	"bytes"
	"errors"
	"math"
	"testing"
	"time"
)

// reference simulates the game with the true inputs up to (excluding) frame n.
func reference(players, n int) *testGame {
	g := newTestGame(players)
	in := make([]byte, players)
	for f := range n {
		for p := range players {
			in[p] = inputFor(p, f)[0]
		}
		g.step(in)
	}
	return g
}

func TestLocalSession(t *testing.T) {
	sess, err := NewGameSession(testConfig(2))
	if err != nil {
		t.Fatal(err)
	}
	a, _ := sess.AddLocalPlayer()
	b, _ := sess.AddLocalPlayer()
	if _, err := sess.AddLocalPlayer(); !errors.Is(err, ErrSessionFull) {
		t.Fatalf("expected ErrSessionFull, got %v", err)
	}
	game := newTestGame(2)
	const frames = 300
	for game.frame < frames {
		f := int(sess.in.currentFrame)
		mustInput(t, sess, a, inputFor(a, f))
		mustInput(t, sess, b, inputFor(b, f))
		game.handle(t, sess.Update())
	}
	want := reference(2, frames)
	if game.checksum() != want.checksum() {
		t.Fatalf("local session state %v, want %v", game.pos, want.pos)
	}
}

func TestLocalSessionRunahead(t *testing.T) {
	sess, _ := NewGameSession(testConfig(1))
	p, _ := sess.AddLocalPlayer()
	if err := sess.SetRunahead(2); err != nil {
		t.Fatal(err)
	}
	game := newTestGame(1)
	const frames = 200
	for range frames {
		mustInput(t, sess, p, inputFor(p, int(sess.in.currentFrame)))
		game.handle(t, sess.Update())
	}
	// the runahead frames are rewound on the next update.
	game.handle(t, sess.Update())
	if game.frame < frames {
		t.Fatalf("game only reached frame %d", game.frame)
	}
	want := reference(1, int(sess.in.currentFrame))
	// rewind to the confirmed frame: the last event was a runahead pass.
	got := newTestGame(1)
	got.load(sess.states.runahead.state)
	if got.checksum() != want.checksum() {
		t.Fatalf("runahead base state %v, want %v", got.pos, want.pos)
	}
}

type peer struct {
	sess   *GameSession
	game   *testGame
	local  int
	clock  *fakeClock
	events []SessionEvent
}

// newPeers creates two networked peers; peer i controls player i.
func newPeers(t testing.TB, cfg Config, net *memNet, clk *fakeClock) [2]*peer {
	t.Helper()
	addrs := [2]Address{"peer0", "peer1"}
	var peers [2]*peer
	for i := range peers {
		s, err := newGameSession(cfg, clk.now)
		if err != nil {
			t.Fatal(err)
		}
		s.SetNetAdapter(net.adapter(addrs[i]))
		for h := range 2 {
			if h == i {
				if _, err := s.AddLocalPlayer(); err != nil {
					t.Fatal(err)
				}
			} else if _, err := s.AddRemotePlayer(addrs[h]); err != nil {
				t.Fatal(err)
			}
		}
		peers[i] = &peer{sess: s, game: newTestGame(2), local: i, clock: clk}
	}
	return peers
}

// runPeers ticks both peers until both simulated frames [0, frames) with the
// true inputs, or the tick budget runs out.
func runPeers(t *testing.T, peers [2]*peer, net *memNet, clk *fakeClock, frames int, ticks int) {
	t.Helper()
	for range ticks {
		for _, p := range peers {
			if f := int(p.sess.in.currentFrame); f < frames {
				mustInput(t, p.sess, p.local, inputFor(p.local, f))
			}
			p.game.handle(t, p.sess.Update())
			p.events = append(p.events, p.sess.Events()...)
		}
		net.advance()
		clk.advance(16 * time.Millisecond)
		done := true
		for _, p := range peers {
			// every simulated frame must use confirmed inputs.
			if int(p.sess.in.currentFrame) < frames || p.sess.in.minIncorrectFrame() != nullFrame ||
				p.sess.in.minReceivedFrame() < p.sess.in.currentFrame-1 {
				done = false
			}
		}
		if done {
			// one more update so pending corrections are applied.
			for _, p := range peers {
				p.game.handle(t, p.sess.Update())
				p.events = append(p.events, p.sess.Events()...)
			}
			return
		}
	}
	t.Fatalf("peers did not finish: frames %d/%d", peers[0].sess.in.currentFrame, peers[1].sess.in.currentFrame)
}

func countEvents(evs []SessionEvent, typ SessionEventType) int {
	n := 0
	for _, e := range evs {
		if e.Type == typ {
			n++
		}
	}
	return n
}

func TestNetworkedSessions(t *testing.T) {
	cases := []struct {
		name          string
		drop          float64
		delay, jitter int
		window        int
		limited       bool
	}{
		{name: "perfect", window: 8},
		{name: "latency", delay: 4, jitter: 2, window: 8},
		{name: "lossy", drop: 0.2, delay: 3, jitter: 4, window: 8},
		{name: "limited-saving", drop: 0.1, delay: 3, jitter: 2, window: 8, limited: true},
		{name: "lockstep", drop: 0.1, delay: 2, jitter: 2, window: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(2)
			cfg.PredictionWindow = tc.window
			cfg.LimitedSaving = tc.limited
			clk := newFakeClock()
			net := newMemNet(42, tc.drop, tc.delay, tc.jitter)
			peers := newPeers(t, cfg, net, clk)
			const frames = 400
			runPeers(t, peers, net, clk, frames, 20000)
			want := reference(2, frames)
			for i, p := range peers {
				if p.game.checksum() != want.checksum() {
					t.Errorf("peer %d state %v at frame %d, want %v", i, p.game.pos, p.game.frame, want.pos)
				}
				if n := countEvents(p.events, DesyncDetected); n > 0 {
					t.Errorf("peer %d raised %d desync events", i, n)
				}
				if countEvents(p.events, SessionStarted) != 1 {
					t.Errorf("peer %d did not start exactly once", i)
				}
			}
			if tc.window > 0 && (tc.delay > 0 || tc.drop > 0) {
				if peers[0].sess.RollbackStats().Count == 0 && peers[1].sess.RollbackStats().Count == 0 {
					t.Errorf("expected rollbacks over a laggy network")
				}
			}
		})
	}
}

func TestDesyncDetection(t *testing.T) {
	cfg := testConfig(2)
	clk := newFakeClock()
	net := newMemNet(7, 0, 1, 0)
	peers := newPeers(t, cfg, net, clk)
	for range 400 {
		for i, p := range peers {
			f := int(p.sess.in.currentFrame)
			mustInput(t, p.sess, p.local, inputFor(p.local, f))
			for _, ev := range p.sess.Update() {
				if ev.Type == SaveEvent && i == 1 {
					// peer 1 reports a corrupted checksum.
					ev.Save(p.game.serialize(), p.game.checksum()+1)
					continue
				}
				p.game.handle(t, []*GameEvent{ev})
			}
			p.events = append(p.events, p.sess.Events()...)
		}
		net.advance()
		clk.advance(16 * time.Millisecond)
	}
	if countEvents(peers[0].events, DesyncDetected) == 0 {
		t.Fatal("expected desync events")
	}
}

func TestDisconnect(t *testing.T) {
	cfg := testConfig(2)
	clk := newFakeClock()
	net := newMemNet(3, 0, 2, 0)
	peers := newPeers(t, cfg, net, clk)
	tick := func(active ...*peer) {
		for _, p := range active {
			mustInput(t, p.sess, p.local, inputFor(p.local, int(p.sess.in.currentFrame)))
			p.game.handle(t, p.sess.Update())
			p.events = append(p.events, p.sess.Events()...)
		}
		net.advance()
		clk.advance(16 * time.Millisecond)
	}
	for range 200 {
		tick(peers[0], peers[1])
	}
	if err := peers[1].sess.Disconnect(1); err != nil {
		t.Fatal("leaving the session failed:", err)
	}
	if err := peers[1].sess.Disconnect(1); !errors.Is(err, ErrAlreadyDisconnected) {
		t.Fatalf("second disconnect returned %v", err)
	}
	before := peers[0].game.frame
	for range 600 {
		tick(peers[0])
	}
	if countEvents(peers[0].events, PlayerDisconnected) != 1 {
		t.Fatalf("expected a disconnect event, got %v", peers[0].events)
	}
	if peers[0].game.frame < before+300 {
		t.Fatalf("session did not continue after the disconnect: frame %d -> %d", before, peers[0].game.frame)
	}
}

func TestDisconnectTimeout(t *testing.T) {
	cfg := testConfig(2)
	clk := newFakeClock()
	net := newMemNet(3, 0, 1, 0)
	peers := newPeers(t, cfg, net, clk)
	peers[0].sess.SetDisconnectTimeout(time.Second)
	for range 100 {
		for _, p := range peers {
			mustInput(t, p.sess, p.local, inputFor(p.local, int(p.sess.in.currentFrame)))
			p.game.handle(t, p.sess.Update())
		}
		net.advance()
		clk.advance(16 * time.Millisecond)
	}
	// peer 1 goes silent.
	for range 200 {
		mustInput(t, peers[0].sess, 0, inputFor(0, int(peers[0].sess.in.currentFrame)))
		peers[0].game.handle(t, peers[0].sess.Update())
		peers[0].events = append(peers[0].events, peers[0].sess.Events()...)
		net.advance()
		clk.advance(16 * time.Millisecond)
	}
	if countEvents(peers[0].events, PlayerDisconnected) != 1 {
		t.Fatalf("expected a timeout disconnect, got %v", peers[0].events)
	}
}

func TestStressSession(t *testing.T) {
	for _, broken := range []bool{false, true} {
		sess, err := NewStressSession(testConfig(1), 7)
		if err != nil {
			t.Fatal(err)
		}
		p, _ := sess.AddLocalPlayer()
		game := newTestGame(1)
		desyncs := 0
		for f := range 200 {
			mustInput(t, sess, p, inputFor(p, f))
			for _, ev := range sess.Update() {
				if broken && ev.Type == SaveEvent {
					// nondeterministic: the checksum depends on how often the frame ran.
					ev.Save(game.serialize(), game.checksum()+uint32(game.advanced))
					continue
				}
				game.handle(t, []*GameEvent{ev})
			}
			desyncs += countEvents(sess.Events(), DesyncDetected)
		}
		if broken != (desyncs > 0) {
			t.Fatalf("broken=%v: got %d desync events", broken, desyncs)
		}
		if !broken && game.checksum() != reference(1, 200).checksum() {
			t.Fatalf("stress session ended in the wrong state")
		}
	}
}

func recordLocal(t *testing.T, cfg Config, frames int) ([]byte, *testGame) {
	t.Helper()
	sess, _ := NewGameSession(cfg)
	var handles []int
	for range cfg.NumPlayers {
		h, _ := sess.AddLocalPlayer()
		handles = append(handles, h)
	}
	game := newTestGame(cfg.NumPlayers)
	// run a little before recording so the initial state matters.
	for range 10 {
		for _, h := range handles {
			mustInput(t, sess, h, inputFor(h, int(sess.in.currentFrame)))
		}
		game.handle(t, sess.Update())
	}
	opts := RecordOptions{InitialState: true, ChecksumInterval: 1, UserData: []byte("build-0")}
	if err := sess.StartRecording(opts); err != nil {
		t.Fatal(err)
	}
	if err := sess.SetReplayUserData([]byte("build-1")); err != nil {
		t.Fatal(err)
	}
	for range frames {
		for _, h := range handles {
			mustInput(t, sess, h, inputFor(h, int(sess.in.currentFrame)))
		}
		game.handle(t, sess.Update())
	}
	if len(sess.PeekRecording()) == 0 {
		t.Fatal("empty peek")
	}
	data := sess.StopRecording()
	if len(data) == 0 {
		t.Fatal("empty replay")
	}
	return data, game
}

func playReplay(t *testing.T, data []byte, corrupt bool) (*testGame, []SessionEvent) {
	t.Helper()
	rs, err := NewReplaySession(data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rs.UserData(), []byte("build-1")) {
		t.Fatalf("user data %q", rs.UserData())
	}
	game := newTestGame(rs.Config().NumPlayers)
	game.relativeFrames = true
	var evs []SessionEvent
	for i := 0; !rs.Finished() && i < 10000; i++ {
		for _, ev := range rs.Update() {
			if corrupt && ev.Type == SaveEvent && ev.Frame == 50 {
				ev.Save(game.serialize(), 0xdeadbeef)
				continue
			}
			game.handle(t, []*GameEvent{ev})
		}
		evs = append(evs, rs.Events()...)
	}
	return game, evs
}

func TestReplayRoundTrip(t *testing.T) {
	for _, limited := range []bool{false, true} {
		cfg := testConfig(2)
		cfg.LimitedSaving = limited
		data, recorded := recordLocal(t, cfg, 300)
		game, evs := playReplay(t, data, false)
		if game.checksum() != recorded.checksum() {
			t.Fatalf("limited=%v: replay state %v, recorded %v", limited, game.pos, recorded.pos)
		}
		if countEvents(evs, ReplayFinished) != 1 || countEvents(evs, ReplayDesync) != 0 {
			t.Fatalf("unexpected replay events %v", evs)
		}
		_, evs = playReplay(t, data, true)
		if countEvents(evs, ReplayDesync) != 1 {
			t.Fatalf("expected one replay desync, got %v", evs)
		}
	}
}

func TestReplayRejectsGarbage(t *testing.T) {
	data, _ := recordLocal(t, testConfig(1), 50)
	for _, bad := range [][]byte{nil, []byte("nope"), data[:len(data)/2]} {
		if _, err := NewReplaySession(bad); err == nil {
			t.Fatalf("accepted bad replay of %d bytes", len(bad))
		}
	}
}

// runSpectator runs a host session with one local and one remote player and
// a spectator session watching it, optionally joining late.
func runSpectator(t *testing.T, lateJoin bool) {
	const delay = 10
	cfg := testConfig(2)
	clk := newFakeClock()
	net := newMemNet(11, 0.05, 2, 2)
	peers := newPeers(t, cfg, net, clk)

	spec, err := newSpectatorSession(cfg, delay, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	spec.SetNetAdapter(net.adapter("spec"))
	if err := spec.SetHost("peer0"); err != nil {
		t.Fatal(err)
	}
	specGame := newTestGame(2)
	var specEvents []SessionEvent
	joined := !lateJoin
	if joined {
		if _, err := peers[0].sess.AddSpectator("spec"); err != nil {
			t.Fatal(err)
		}
	}
	const frames = 500
	for tick := 0; tick < 20000; tick++ {
		if !joined && tick == 200 {
			if _, err := peers[0].sess.AddSpectator("spec"); err != nil {
				t.Fatal(err)
			}
			joined = true
		}
		// the host plays past the checked frame so the delayed spectator
		// keeps a buffer.
		for _, p := range peers {
			if f := int(p.sess.in.currentFrame); f < frames+delay+5 {
				mustInput(t, p.sess, p.local, inputFor(p.local, f))
			}
			p.game.handle(t, p.sess.Update())
		}
		if joined {
			specGame.handle(t, spec.Update())
			specEvents = append(specEvents, spec.Events()...)
		}
		net.advance()
		clk.advance(16 * time.Millisecond)
		if specGame.frame >= frames {
			break
		}
		if lateJoin && tick == 199 && peers[0].sess.in.currentFrame < 100 {
			t.Fatal("host did not get far enough before the late join")
		}
	}
	if specGame.frame != frames {
		t.Fatalf("spectator reached frame %d of %d (events %v)", specGame.frame, frames, specEvents)
	}
	if specGame.checksum() != reference(2, frames).checksum() {
		t.Fatalf("spectator state %v, want %v", specGame.pos, reference(2, frames).pos)
	}
	if countEvents(specEvents, SessionStarted) != 1 {
		t.Fatalf("spectator did not start: %v", specEvents)
	}
}

func TestSpectator(t *testing.T)         { runSpectator(t, false) }
func TestLateSpectatorJoin(t *testing.T) { runSpectator(t, true) }

func TestNetworkedLocalDelay(t *testing.T) {
	const delay = 2
	cfg := testConfig(2)
	clk := newFakeClock()
	net := newMemNet(5, 0.1, 3, 3)
	peers := newPeers(t, cfg, net, clk)
	for _, p := range peers {
		if err := p.sess.SetLocalDelay(p.local, delay); err != nil {
			t.Fatal(err)
		}
	}
	const frames = 300
	runPeers(t, peers, net, clk, frames, 20000)
	// the input generated at frame f is used at frame f+delay.
	ref := newTestGame(2)
	in := make([]byte, 2)
	for f := range int(peers[0].game.frame) {
		for p := range 2 {
			in[p] = 1
			if f >= delay {
				in[p] = inputFor(p, f-delay)[0]
			}
			if f < delay {
				in[p] = 0
			}
		}
		ref.step(in)
	}
	for i, p := range peers {
		if p.game.frame != peers[0].game.frame || p.game.checksum() != ref.checksum() {
			t.Errorf("peer %d at frame %d state %v, want frame %d %v", i, p.game.frame, p.game.pos, peers[0].game.frame, ref.pos)
		}
	}
}

func TestAPIErrors(t *testing.T) {
	cfg := testConfig(2)
	cfg.PredictionWindow = 0
	s, err := NewGameSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	local, _ := s.AddLocalPlayer()
	remote, _ := s.AddRemotePlayer("peer")
	if _, err := s.AddRemotePlayer(""); !errors.Is(err, ErrAddressRequired) {
		t.Errorf("empty address: %v", err)
	}
	if err := s.AddLocalInput(remote, []byte{1}); !errors.Is(err, ErrNotLocalPlayer) {
		t.Errorf("input for a remote player: %v", err)
	}
	if err := s.AddLocalInput(7, []byte{1}); !errors.Is(err, ErrUnknownPlayer) {
		t.Errorf("input for an unknown player: %v", err)
	}
	if err := s.AddLocalInput(local, []byte{1, 2}); !errors.Is(err, ErrInputSize) {
		t.Errorf("oversized input: %v", err)
	}
	if err := s.SetLocalDelay(local, MaxLocalDelay+1); !errors.Is(err, ErrOutOfRange) {
		t.Errorf("huge delay: %v", err)
	}
	if err := s.SetInputPredictionWindow(1); !errors.Is(err, ErrLockstep) {
		t.Errorf("prediction window in lockstep: %v", err)
	}
	if _, ok := s.NetworkStats(local); ok {
		t.Errorf("network stats for a local player")
	}
	if _, ok := s.NetworkStats(remote); !ok {
		t.Errorf("no network stats for a remote player")
	}
	if err := s.Disconnect(9); !errors.Is(err, ErrUnknownPlayer) {
		t.Errorf("disconnect of an unknown actor: %v", err)
	}
	if err := s.SetReplayUserData(nil); !errors.Is(err, ErrNotRecording) {
		t.Errorf("user data without recording: %v", err)
	}
	for _, bad := range []Config{{}, {NumPlayers: 1}, {NumPlayers: 1, InputSize: 1, PredictionWindow: -1},
		{NumPlayers: 2, InputSize: MaxFrameInputSize}, {NumPlayers: 255, InputSize: 5},
		{NumPlayers: 2, InputSize: math.MaxInt}} {
		if _, err := NewGameSession(bad); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("config %+v: %v", bad, err)
		}
	}
	if _, err := NewStressSession(testConfig(1), -1); !errors.Is(err, ErrOutOfRange) {
		t.Errorf("negative check distance: %v", err)
	}
}

func TestValidateFrameInputBoundaries(t *testing.T) {
	overflow := Config{NumPlayers: 2, InputSize: math.MaxInt} // 2*MaxInt wraps negative on 64- and 32-bit
	for _, tc := range []struct {
		cfg     Config
		wantErr bool
	}{
		{Config{NumPlayers: 1, InputSize: MaxFrameInputSize}, false}, // product 1024
		{Config{NumPlayers: 255, InputSize: 4}, false},               // product 1020
		{Config{NumPlayers: 255, InputSize: 5}, true},                // product 1275
		{overflow, true},
	} {
		err := tc.cfg.Validate()
		if tc.wantErr {
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("Validate(%+v): %v, want ErrInvalidConfig", tc.cfg, err)
			}
		} else if err != nil {
			t.Errorf("Validate(%+v): %v, want nil", tc.cfg, err)
		}
	}
	// the constructors reject the overflowing config instead of panicking
	if _, err := NewSpectatorSession(overflow, 0); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("NewSpectatorSession: %v", err)
	}
	if _, err := NewStressSession(overflow, 0); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("NewStressSession: %v", err)
	}
}

func TestSaveOnAdvancePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Save on an advance event did not panic")
		}
	}()
	ev := &GameEvent{Type: AdvanceEvent}
	ev.Save(nil, 0)
}
