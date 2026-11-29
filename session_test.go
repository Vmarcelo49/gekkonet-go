package gekkonet

import (
	"bytes"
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
	if _, err := sess.AddLocalPlayer(); err != ErrSessionFull {
		t.Fatalf("expected ErrSessionFull, got %v", err)
	}
	game := newTestGame(2)
	const frames = 300
	for game.frame < frames {
		f := int(sess.sync.currentFrame)
		sess.AddLocalInput(a, inputFor(a, f))
		sess.AddLocalInput(b, inputFor(b, f))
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
	sess.SetRunahead(2)
	game := newTestGame(1)
	const frames = 200
	for range frames {
		sess.AddLocalInput(p, inputFor(p, int(sess.sync.currentFrame)))
		game.handle(t, sess.Update())
	}
	// the runahead frames are rewound on the next update.
	game.handle(t, sess.Update())
	if game.frame < frames {
		t.Fatalf("game only reached frame %d", game.frame)
	}
	want := reference(1, int(sess.sync.currentFrame))
	// rewind to the confirmed frame: the last event was a runahead pass.
	got := newTestGame(1)
	got.load(sess.storage.runahead.state)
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
			if f := int(p.sess.sync.currentFrame); f < frames {
				p.sess.AddLocalInput(p.local, inputFor(p.local, f))
			}
			p.game.handle(t, p.sess.Update())
			p.events = append(p.events, p.sess.Events()...)
		}
		net.advance()
		clk.ms += 16
		done := true
		for _, p := range peers {
			// every simulated frame must use confirmed inputs.
			if int(p.sess.sync.currentFrame) < frames || p.sess.sync.minIncorrectFrame() != NullFrame ||
				p.sess.sync.minReceivedFrame() < p.sess.sync.currentFrame-1 {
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
	t.Fatalf("peers did not finish: frames %d/%d", peers[0].sess.sync.currentFrame, peers[1].sess.sync.currentFrame)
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
		window        uint8
		limited       bool
		localDelay    uint8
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
			cfg.MaxInputPredictionWindow = tc.window
			cfg.LimitedSaving = tc.limited
			clk := &fakeClock{ms: 1_000_000}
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
				if peers[0].sess.RollbackStats().TotalCount == 0 && peers[1].sess.RollbackStats().TotalCount == 0 {
					t.Errorf("expected rollbacks over a laggy network")
				}
			}
		})
	}
}

func TestDesyncDetection(t *testing.T) {
	cfg := testConfig(2)
	clk := &fakeClock{ms: 1_000_000}
	net := newMemNet(7, 0, 1, 0)
	peers := newPeers(t, cfg, net, clk)
	for range 400 {
		for i, p := range peers {
			f := int(p.sess.sync.currentFrame)
			p.sess.AddLocalInput(p.local, inputFor(p.local, f))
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
		clk.ms += 16
	}
	if countEvents(peers[0].events, DesyncDetected) == 0 {
		t.Fatal("expected desync events")
	}
}

func TestDisconnect(t *testing.T) {
	cfg := testConfig(2)
	clk := &fakeClock{ms: 1_000_000}
	net := newMemNet(3, 0, 2, 0)
	peers := newPeers(t, cfg, net, clk)
	tick := func(active ...*peer) {
		for _, p := range active {
			p.sess.AddLocalInput(p.local, inputFor(p.local, int(p.sess.sync.currentFrame)))
			p.game.handle(t, p.sess.Update())
			p.events = append(p.events, p.sess.Events()...)
		}
		net.advance()
		clk.ms += 16
	}
	for range 200 {
		tick(peers[0], peers[1])
	}
	if !peers[1].sess.DisconnectActor(1) {
		t.Fatal("leaving the session failed")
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
	clk := &fakeClock{ms: 1_000_000}
	net := newMemNet(3, 0, 1, 0)
	peers := newPeers(t, cfg, net, clk)
	peers[0].sess.SetDisconnectTimeout(time.Second)
	for range 100 {
		for _, p := range peers {
			p.sess.AddLocalInput(p.local, inputFor(p.local, int(p.sess.sync.currentFrame)))
			p.game.handle(t, p.sess.Update())
		}
		net.advance()
		clk.ms += 16
	}
	// peer 1 goes silent.
	for range 200 {
		peers[0].sess.AddLocalInput(0, inputFor(0, int(peers[0].sess.sync.currentFrame)))
		peers[0].game.handle(t, peers[0].sess.Update())
		peers[0].events = append(peers[0].events, peers[0].sess.Events()...)
		net.advance()
		clk.ms += 16
	}
	if countEvents(peers[0].events, PlayerDisconnected) != 1 {
		t.Fatalf("expected a timeout disconnect, got %v", peers[0].events)
	}
}

func TestStressSession(t *testing.T) {
	for _, broken := range []bool{false, true} {
		cfg := testConfig(1)
		cfg.CheckDistance = 7
		sess, err := NewStressSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		p, _ := sess.AddLocalPlayer()
		game := newTestGame(1)
		desyncs := 0
		for f := range 200 {
			sess.AddLocalInput(p, inputFor(p, f))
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
	for range int(cfg.NumPlayers) {
		h, _ := sess.AddLocalPlayer()
		handles = append(handles, h)
	}
	game := newTestGame(int(cfg.NumPlayers))
	// run a little before recording so the initial state matters.
	for range 10 {
		for _, h := range handles {
			sess.AddLocalInput(h, inputFor(h, int(sess.sync.currentFrame)))
		}
		game.handle(t, sess.Update())
	}
	if err := sess.StartRecording(true, false); err != nil {
		t.Fatal(err)
	}
	if err := sess.RecordChecksums(1); err != nil {
		t.Fatal(err)
	}
	if err := sess.SetReplayUserData([]byte("build-1")); err != nil {
		t.Fatal(err)
	}
	for range frames {
		for _, h := range handles {
			sess.AddLocalInput(h, inputFor(h, int(sess.sync.currentFrame)))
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
	game := newTestGame(int(rs.Config().NumPlayers))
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
	cfg := testConfig(2)
	cfg.SpectatorDelay = 10
	clk := &fakeClock{ms: 1_000_000}
	net := newMemNet(11, 0.05, 2, 2)
	peers := newPeers(t, cfg, net, clk)

	spec, err := newSpectatorSession(cfg, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	spec.SetNetAdapter(net.adapter("spec"))
	if _, err := spec.SetHost("peer0"); err != nil {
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
			if f := int(p.sess.sync.currentFrame); f < frames+int(cfg.SpectatorDelay)+5 {
				p.sess.AddLocalInput(p.local, inputFor(p.local, f))
			}
			p.game.handle(t, p.sess.Update())
		}
		if joined {
			specGame.handle(t, spec.Update())
			specEvents = append(specEvents, spec.Events()...)
		}
		net.advance()
		clk.ms += 16
		if specGame.frame >= frames {
			break
		}
		if lateJoin && tick == 199 && peers[0].sess.sync.currentFrame < 100 {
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

func TestUDPAdapterLoopback(t *testing.T) {
	a, err := ListenUDP("127.0.0.1:0")
	if err != nil {
		t.Skip("udp unavailable:", err)
	}
	defer a.Close()
	b, err := ListenUDP("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	cfg := testConfig(2)
	addrA, addrB := Address(a.LocalAddr().String()), Address(b.LocalAddr().String())
	sa, _ := NewGameSession(cfg)
	sb, _ := NewGameSession(cfg)
	sa.SetNetAdapter(a)
	sb.SetNetAdapter(b)
	sa.AddLocalPlayer()
	sa.AddRemotePlayer(addrB)
	sb.AddRemotePlayer(addrA)
	sb.AddLocalPlayer()
	ga, gb := newTestGame(2), newTestGame(2)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && (ga.frame < 120 || gb.frame < 120) {
		sa.AddLocalInput(0, inputFor(0, int(sa.sync.currentFrame)))
		sb.AddLocalInput(1, inputFor(1, int(sb.sync.currentFrame)))
		ga.handle(t, sa.Update())
		gb.handle(t, sb.Update())
		time.Sleep(2 * time.Millisecond)
	}
	if ga.frame < 120 || gb.frame < 120 {
		t.Fatalf("udp sessions stuck at frames %d and %d", ga.frame, gb.frame)
	}
}

func TestNetworkedLocalDelay(t *testing.T) {
	const delay = 2
	cfg := testConfig(2)
	clk := &fakeClock{ms: 1_000_000}
	net := newMemNet(5, 0.1, 3, 3)
	peers := newPeers(t, cfg, net, clk)
	for _, p := range peers {
		p.sess.SetLocalDelay(p.local, delay)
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
