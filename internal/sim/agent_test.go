package sim

import (
	"cmp"
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/mtconnect"
)

var start = time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)

// serve runs a's handler under httptest and returns a real MTConnect client reading it.
func serve(t *testing.T, a http.Handler, count int) *mtconnect.Client {
	t.Helper()
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	return &mtconnect.Client{BaseURL: srv.URL, HTTP: srv.Client(), Count: count}
}

// next is one Client.Next call that must succeed.
func next(t *testing.T, c *mtconnect.Client, cur mtconnect.Cursor) (mtconnect.Cursor, []mtconnect.Observation, *mtconnect.Gap) {
	t.Helper()
	cur, obs, gap, err := c.Next(context.Background(), cur)
	if err != nil {
		t.Fatal(err)
	}
	return cur, obs, gap
}

func TestSampleSequencesContiguous(t *testing.T) {
	a := NewAgent(start, 1)
	c := serve(t, a, 7)
	cur, _, _ := next(t, c, mtconnect.Cursor{})
	want := cur.Next
	for range 20 {
		a.Step(10 * time.Minute)
		for {
			var obs []mtconnect.Observation
			var gap *mtconnect.Gap
			cur, obs, gap = next(t, c, cur)
			if gap != nil {
				t.Fatalf("gap %+v", gap)
			}
			if len(obs) == 0 {
				break
			}
			// a document groups observations by component, as a real agent's does, so sort them
			slices.SortFunc(obs, func(x, y mtconnect.Observation) int { return cmp.Compare(x.Sequence, y.Sequence) })
			for _, o := range obs {
				if o.Sequence != want {
					t.Fatalf("sequence %d, want %d", o.Sequence, want)
				}
				want++
			}
		}
	}
	if want < 300 { // 200 minutes is about 370 parts
		t.Fatalf("read only up to sequence %d in 200 minutes", want)
	}
}

func TestFellBehindTheBuffer(t *testing.T) {
	a := NewAgent(start, 1)
	c := serve(t, a, 1000)
	cur, _, _ := next(t, c, mtconnect.Cursor{})
	a.Step(100 * time.Hour) // far more than BufferSize observations
	_, _, gap := next(t, c, cur)
	if gap == nil || gap.Reason != mtconnect.GapFellBehind || gap.From != cur.Next || gap.Missed == 0 {
		t.Fatalf("gap = %+v, want one from %d for falling behind", gap, cur.Next)
	}
}

func TestRestartIsANewInstance(t *testing.T) {
	a := NewAgent(start, 1)
	var h http.Handler = a
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { h.ServeHTTP(w, r) }), 1000)
	cur, _, _ := next(t, c, mtconnect.Cursor{})
	if cur.InstanceID != 1796720400000 {
		t.Fatalf("instance %d, want 1796720400000 (the start time in milliseconds)", cur.InstanceID)
	}
	a.Step(time.Hour)
	cur, _, _ = next(t, c, cur)

	h = NewAgent(start.Add(time.Hour+time.Minute), 1) // restarted a minute later
	_, _, gap := next(t, c, cur)
	if gap == nil || gap.Reason != mtconnect.GapAgentRestarted || gap.InstanceID != 1796720400000 {
		t.Fatalf("gap = %+v, want the agent restarted", gap)
	}
}

// produce runs a for d, reading everything it publishes through the client, in sequence order.
func produce(t *testing.T, a *Agent, d time.Duration) []mtconnect.Observation {
	t.Helper()
	c := serve(t, a, 1000)
	cur, all, _ := next(t, c, mtconnect.Cursor{})
	for range int(d / (10 * time.Minute)) {
		a.Step(10 * time.Minute)
		for {
			var obs []mtconnect.Observation
			cur, obs, _ = next(t, c, cur)
			if len(obs) == 0 {
				break
			}
			all = append(all, obs...)
		}
	}
	slices.SortFunc(all, func(x, y mtconnect.Observation) int { return cmp.Compare(x.Sequence, y.Sequence) })
	return all
}

func TestBatchesOfTenAlternatePrograms(t *testing.T) {
	var got []string // one per batch: its Program and part counts
	for _, o := range produce(t, NewAgent(start, 1), 30*time.Minute) {
		switch o.Type {
		case "Program":
			got = append(got, o.Value+":")
		case "PartCount":
			got[len(got)-1] += " " + o.Value
		}
	}
	want := []string{
		"BRACKET: 0 1 2 3 4 5 6 7 8 9 10",
		"HOUSING: 0 1 2 3 4 5 6 7 8 9 10",
		"BRACKET: 0 1 2 3 4 5 6 7 8 9 10",
		"HOUSING: 0 1 2 3 4 5 6 7 8 9 10",
		"BRACKET: 0 1 2 3 4 5 6 7 8 9 10",
		"HOUSING: 0 1 2 3 4 5 6", // 2 × (200 s + 450 s) + 200 s leaves 300 s: 6 parts of about 45 s
	}
	if !slices.Equal(got, want) {
		t.Fatalf("batches:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestNormalProductionSteady(t *testing.T) {
	normal := map[string]time.Duration{"BRACKET": 20 * time.Second, "HOUSING": 45 * time.Second}
	var program string
	var last time.Time // the previous part count increase in this batch; zero at a batch start
	parts := 0
	for _, o := range produce(t, NewAgent(start, 7), 8*time.Hour) {
		switch {
		case o.Type == "Program":
			program = o.Value
		case o.Type == "PartCount" && o.Value == "0":
			last = o.Timestamp
		case o.Type == "PartCount":
			took, n := o.Timestamp.Sub(last), normal[program]
			if took < n*97/100 || took > n*103/100 {
				t.Fatalf("a part of %s took %v at %v, want within 3%% of %v", program, took, o.Timestamp, n)
			}
			last = o.Timestamp
			parts++
		case o.Type == "Execution" && o.Value != "ACTIVE", o.Category == "Condition" && o.Value != "Normal":
			t.Fatalf("%s %s at %v in Normal production", o.Type, o.Value, o.Timestamp)
		}
	}
	if parts < 800 { // 8 hours of 650 s per 20 parts is about 886
		t.Fatalf("only %d parts in 8 hours", parts)
	}
}

// scenario sends one request to a's /scenario and returns the status and body.
func scenario(t *testing.T, a http.Handler, method, query, origin string) (int, string) {
	t.Helper()
	r := httptest.NewRequest(method, "/scenario"+query, nil)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, r)
	return w.Code, w.Body.String()
}

func TestScenarioEndpoint(t *testing.T) {
	a := NewAgent(start, 1)
	if code, body := scenario(t, a, "GET", "", ""); code != 200 || body != "normal\n" {
		t.Fatalf("GET = %d %q, want 200 normal", code, body)
	}
	if code, body := scenario(t, a, "POST", "?name=tool-wear", ""); code != 200 || body != "tool-wear\n" {
		t.Fatalf("POST tool-wear = %d %q, want 200 tool-wear", code, body)
	}
	if code, body := scenario(t, a, "GET", "", ""); code != 200 || body != "tool-wear\n" {
		t.Fatalf("GET after switching = %d %q, want 200 tool-wear", code, body)
	}
	if code, body := scenario(t, a, "POST", "?name=meltdown", ""); code != 400 ||
		body != "unknown Scenario \"meltdown\": want one of normal, tool-wear, feed-interruption, alarm\n" {
		t.Fatalf("POST meltdown = %d %q, want 400 naming the Scenarios", code, body)
	}
	// a browser sends Origin with every POST, so no web page open on the laptop can command the machine
	if code, _ := scenario(t, a, "POST", "?name=alarm", "http://evil.example"); code != 403 {
		t.Fatalf("POST from a web page = %d, want 403", code)
	}
	if code, _ := scenario(t, a, "DELETE", "", ""); code != 405 {
		t.Fatalf("DELETE = %d, want 405", code)
	}
	if s := a.Scenario(); s != ToolWear {
		t.Fatalf("Scenario %q after refused requests, want still tool-wear", s)
	}
}
