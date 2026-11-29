package gekkonet

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"testing"
)

var update = flag.Bool("update", false, "rewrite the golden files in testdata")

// TestReplayGolden pins the replay format: a change to it must be deliberate
// and bump replayVersion. Run with -update to regenerate the file.
func TestReplayGolden(t *testing.T) {
	data, _ := recordLocal(t, testConfig(2), 40)
	path := filepath.Join("testdata", "golden.replay")
	if *update {
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, want) {
		t.Fatalf("replay encoding changed: %d bytes, golden has %d", len(data), len(want))
	}
	if _, err := NewReplaySession(want); err != nil {
		t.Fatalf("golden replay does not load: %v", err)
	}
}
