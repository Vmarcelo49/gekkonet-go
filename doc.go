// Package gekkonet is a rollback netcode library for deterministic games, a
// pure Go port of GekkoNet (https://github.com/HeatXD/GekkoNet).
//
// The game drives a session once per frame: it hands over the local inputs,
// then handles the events [GameSession.Update] returns, in order.
//
//	if err := sess.AddLocalInput(me, input); err != nil {
//		return err
//	}
//	for _, ev := range sess.Update() {
//		switch ev.Type {
//		case gekkonet.SaveEvent:
//			state := game.Marshal()
//			ev.Save(state, crc32.ChecksumIEEE(state))
//		case gekkonet.LoadEvent:
//			game.Unmarshal(ev.State())
//		case gekkonet.AdvanceEvent:
//			game.Step(ev.Inputs)
//		}
//	}
//	for _, ev := range sess.Events() {
//		log.Println(ev.Type, ev.Handle)
//	}
//
// The session types are:
//
//   - [GameSession] plays locally or with remote players over a [NetAdapter].
//   - [SpectatorSession] watches a game session that hosts it.
//   - [StressSession] rolls back constantly to find nondeterminism.
//   - [ReplaySession] plays back a replay recorded by the other sessions.
//
// The package udp provides a [NetAdapter] over UDP.
//
// Sessions are not safe for concurrent use. Events, and the slices they hold,
// are reused: they stay valid until the next call that updates the session.
package gekkonet
