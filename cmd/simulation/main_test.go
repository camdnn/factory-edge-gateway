package main

import (
	"context"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/mtconnect"
)

// The simulator as go run starts it serves documents the edge's parser reads.
func TestServesWhatTheParserReads(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = serve(ln, 1) }() // runs until the test ends
	c := &mtconnect.Client{BaseURL: "http://" + ln.Addr().String(), HTTP: &http.Client{Timeout: 5 * time.Second}, Count: 1000}

	cur, obs, _, err := c.Next(context.Background(), mtconnect.Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, o := range obs {
		got = append(got, o.Device+" "+o.Type+" "+o.Value)
	}
	slices.Sort(got)
	want := []string{"SIM-MILL Execution ACTIVE", "SIM-MILL PartCount 0", "SIM-MILL Program BRACKET",
		"SIM-MILL RotaryVelocity 8000", "SIM-MILL SYSTEM Normal"}
	if !slices.Equal(got, want) {
		t.Fatalf("/current = %q, want %q", got, want)
	}

	// reading on from the snapshot: nothing new yet, and no Gap
	if _, obs, gap, err := c.Next(context.Background(), cur); err != nil || gap != nil || len(obs) != 0 {
		t.Fatalf("/sample = %d observations, gap %+v, err %v", len(obs), gap, err)
	}
}
