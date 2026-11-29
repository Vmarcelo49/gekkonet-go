# gekkonet-go

A pure Go port of [GekkoNet](https://github.com/HeatXD/GekkoNet), a rollback
netcode library for deterministic games. No cgo and no dependencies: the
library uses only the standard library.

Ported from upstream commit `2c7c5b4` (November 2026).

```bash
go get github.com/Vmarcelo49/gekkonet-go@v0.1.0
```

## Version

**v0.1.0** is the first public release. It requires Go 1.24 or newer.

- All four upstream session types, feature complete against `2c7c5b4`.
- Idiomatic Go API: validated `Config`, `error` results with sentinel
  errors, `time.Duration` stats, `RecordOptions`, a `udp` package over any
  `net.PacketConn`.
- No allocations in the steady state of local or networked sessions.
- Tested with a deterministic in-memory network (latency, jitter, loss),
  the race detector, fuzzing of packets and replays, and real UDP peers.

The API may still change before v1.0.0. Wire and replay compatibility with
the C++ library is intended but not tested yet.

## Features

All four upstream session types are ported:

- **GameSession**: local or networked play with rollback. A prediction
  window of 0 gives lockstep. It also supports local input delay, runahead,
  limited saving, desync detection via exchanged checksums, disconnect
  handling (including the claim exchange that agrees on a disconnected
  player's last frame) and frame advantage reporting for time sync.
- **SpectatorSession**: watch a host with a configurable buffer delay.
  Spectators can join late; they receive a chunked state snapshot first.
- **StressSession**: rolls back every frame locally to find nondeterminism.
- **ReplaySession**: plays back replays recorded by any other session, with
  optional per-frame checksum verification and user data.

The `udp` package replaces upstream's asio default adapter, and any transport
can be plugged in by implementing `NetAdapter`.

## Usage

```go
sess, err := gekkonet.NewGameSession(gekkonet.Config{
	NumPlayers:       2,
	InputSize:        1,
	StateSize:        8,
	PredictionWindow: 8,
	DesyncDetection:  true,
})
if err != nil {
	return err
}
adapter, err := udp.Listen(":7000")
if err != nil {
	return err
}
defer adapter.Close()
sess.SetNetAdapter(adapter)
me, _ := sess.AddLocalPlayer()
if _, err := sess.AddRemotePlayer("192.168.1.20:7000"); err != nil {
	return err
}
if err := sess.SetLocalDelay(me, 2); err != nil {
	return err
}

// every frame:
if err := sess.AddLocalInput(me, []byte{readInput()}); err != nil {
	return err
}
for _, ev := range sess.Update() {
	switch ev.Type {
	case gekkonet.SaveEvent:
		state := game.Serialize()
		ev.Save(state, crc32.ChecksumIEEE(state))
	case gekkonet.LoadEvent:
		game.Deserialize(ev.State())
	case gekkonet.AdvanceEvent:
		game.Step(ev.Inputs) // NumPlayers*InputSize bytes, by handle
	}
}
for _, ev := range sess.Events() {
	log.Println(ev.Type, ev.Handle)
}
if sess.FramesAhead() >= 1 {
	// slow down slightly so the other peer catches up
}
```

The events, and the slices they hold, are reused: they stay valid only until
the next `Update`. Sessions are not safe for concurrent use. The runnable
examples in [example_test.go](example_test.go) show a full loop.

## Differences from the C API

Go idioms were preferred over a 1:1 mapping:

| C API | Go |
| --- | --- |
| `gekko_create` + `gekko_start` | `NewGameSession(cfg)`, `NewSpectatorSession(cfg, delay)`, `NewStressSession(cfg, checkDistance)`, `NewReplaySession(data)` |
| `GekkoConfig` with `uint8`/`uint32` fields, shared by every session | `Config` with `int` fields and `Validate()`; the spectator delay and stress check distance are constructor arguments |
| `gekko_add_actor(type, addr)` returning `-1` | `AddLocalPlayer()`, `AddRemotePlayer(addr)`, `AddSpectator(addr)` returning `(int, error)`; `SpectatorSession.SetHost(addr) error` |
| `gekko_add_local_input`, `gekko_set_local_delay`, ... silently ignoring bad arguments | methods returning `error` (`ErrUnknownPlayer`, `ErrInputSize`, `ErrOutOfRange`, ...) |
| `gekko_network_stats` filling a struct | `NetworkStats(handle) (NetworkStats, bool)` with `time.Duration` pings |
| `gekko_start_recording(save_state, no_compress)` + `gekko_record_checksums` | `StartRecording(RecordOptions{...})` |
| `GekkoNetAdapter` (C function pointers plus `free_data`) | `NetAdapter` interface: `Send(addr, data)` and `Receive() []Packet` |
| `GekkoNetAddress` (bytes) | `Address` (string, compared for equality) |
| Save event `state`/`state_len`/`checksum` pointers | `ev.Save(state, checksum)`, or `ev.SaveBuffer()` for zero-allocation saves |
| `gekko_set_disconnect_timeout(ms)` | `SetDisconnectTimeout(time.Duration)` |
| `gekko_default_adapter(port)` (a global socket) | `udp.Listen(addr)` or `udp.New(conn)` over any `net.PacketConn`, one value per socket, `Close()` |
| `gekko_stop_recording` returning session-owned memory | `StopRecording() []byte`, a fresh slice the caller owns |
| `bool` results | `error` results with sentinel errors (`ErrSessionFull`, `ErrNotRecording`, ...) |

Other changes:

- `Config` is validated. `InputSize*NumPlayers` may be at most 1024 bytes
  (`MaxFrameInputSize`), because the inputs of one frame must fit in a
  packet; upstream would divide by zero there.
- Replay loading treats the replay as untrusted input. It does not allocate
  buffers sized from unchecked header fields (found by fuzzing).
- Desync events are raised in frame order.
- `GameEvent.Save` panics when called on a non-save event.

[PORTING.md](PORTING.md) maps the Go files to the C++ sources they came from.

### Wire and replay formats

Packets and replays are encoded the way GekkoNet's zpp_bits serialization
lays them out: little-endian fixed-size integers, one-byte bools, `uint32`
length prefixes and a one-byte variant index. Replays store the config in the
C++ `GekkoConfig` layout, including the spectator delay and check distance.
`testdata/golden.replay` pins the replay encoding. The goal is interoperability
with C++ peers and replay files. That interoperability has **not been tested
against the C++ build yet**.

## Examples

Terminal examples, standard library only:

```bash
go run ./examples/local
```

```bash
go run ./examples/stress -break
```

```bash
go run ./examples/replay
```

Online, in two terminals:

```bash
go run ./examples/online -local-port 7001 -remote 127.0.0.1:7002 -player 0
```

```bash
go run ./examples/online -local-port 7002 -remote 127.0.0.1:7001 -player 1
```

There is also a graphical two-player "sliders" demo built with
[Ebitengine](https://ebitengine.org). It is a separate module, so the
library never depends on Ebitengine:

```bash
cd examples/ebiten && go run . -local
```

## Testing

```bash
go test ./...
```

The tests run two peers over an in-memory network with configurable latency,
jitter and packet loss on a fake clock. Every simulated frame must end in the
exact state a reference simulation produces. Covered: rollback, lockstep,
limited saving, local delay, runahead, desync detection, disconnects and
timeouts, spectators (including late join), stress sessions, replay
round-trips and corruption detection, API errors, and a real UDP loopback (in
the `udp` package). Fuzz targets exist for packet decoding and replay loading.

## License

BSD 2-Clause, the same as upstream GekkoNet. See [LICENSE](LICENSE).
