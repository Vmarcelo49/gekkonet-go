# Porting notes

gekkonet-go started as a port of GekkoNet at upstream commit `2c7c5b4`. The
Go code is organized by concern rather than mirroring the C++ classes; this
table says where each upstream piece ended up, for anyone tracking upstream
changes.

| Upstream component | Go |
| --- | --- |
| C API (`gekkonet.h`) | `gekkonet.go` (Config, errors, interfaces), session constructors |
| game session | `game_session.go` |
| spectator session | `spectator_session.go` |
| stress session | `stress_session.go` |
| replay session and recording | `replay_session.go`, `replay.go` (`recorder`) |
| input buffer | `input.go` (`inputBuffer`) |
| sync system | `sync.go` (`inputSync`) |
| state storage | `storage.go` (`stateRing`) |
| game and session event systems | `event.go` (`eventQueue`, `sessionEventLog`) |
| message system | `messages.go` (`protocol`) |
| players, net stats, frame advantage | `player.go` |
| network messages, zpp_bits serialization | `wire.go` (`message` interface, `writer`, `reader`) |
| input compression | `compression.go` |
| asio default adapter | `udp/` |

Deliberate behavior differences:

- Configs and arguments are validated and rejected with errors instead of
  being clamped or ignored.
- Time is `time.Duration` everywhere inside the library; only the network
  health message keeps milliseconds on the wire.
- Untrusted input (packets, replays) never sizes an allocation before it is
  checked; the fuzz targets in `wire_test.go` guard this.
- The steady state of a session does not allocate: messages, events and
  packet bodies are pooled.
