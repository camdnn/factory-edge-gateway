package main

import (
	"cmp"
	"context"
	"maps"
	"math"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/mtconnect"
	"github.com/camdnn/factory-edge-gateway/internal/sim"
)

// SIM-MILL's normal Cycle times, as internal/sim runs its Programs.
var simNormal = map[string]time.Duration{"BRACKET": 20 * time.Second, "HOUSING": 45 * time.Second}

// line carries SIM-MILL's observations from the simulator under httptest through
// the real MTConnect client into Cycle finding: the pipeline without Kafka.
type line struct {
	t      *testing.T
	agent  *sim.Agent
	client *mtconnect.Client
	cur    mtconnect.Cursor
	p      CycleProgress
	latest map[string]mtconnect.Observation // the newest of each data item, for Machine status
	now    time.Time
	alarm  time.Duration // how long SIM-MILL's Machine status has been Alarm
	reason string        // the reason the board gave for the Alarm
	cycles []Cycle
}

// warmLine is a line that has run SIM-MILL in Normal until both Programs have a
// Baseline, and stopped just as a BRACKET batch starts.
func warmLine(t *testing.T) *line {
	start := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	a := sim.NewAgent(start, 1)
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	l := &line{t: t, agent: a, client: &mtconnect.Client{BaseURL: srv.URL, HTTP: srv.Client(), Count: 1000},
		latest: map[string]mtconnect.Observation{}, now: start}
	l.read()
	l.run(25 * time.Minute) // two batches of each Program: 18 Cycles each
	for program := range simNormal {
		if l.p.Learning.baseline(program) == nil {
			t.Fatalf("%s has no Baseline after warming up", program)
		}
	}
	l.until(func(o mtconnect.Observation) bool { return o.Type == "Program" && o.Value == "BRACKET" })
	return l
}

// until steps until the simulator publishes an observation that matches.
func (l *line) until(match func(mtconnect.Observation) bool) {
	for !slices.ContainsFunc(l.step(), match) {
	}
}

// read reads everything the agent has published and finds its Cycles, as the consumer would.
func (l *line) read() []mtconnect.Observation {
	l.t.Helper()
	var all []mtconnect.Observation
	for {
		cur, obs, gap, err := l.client.Next(context.Background(), l.cur)
		if err != nil || gap != nil {
			l.t.Fatalf("read SIM-MILL: gap %+v, err %v", gap, err)
		}
		l.cur = cur
		if len(obs) == 0 {
			break
		}
		all = append(all, obs...)
	}
	// a document groups observations by component, so put them back in the agent's order
	slices.SortFunc(all, func(x, y mtconnect.Observation) int { return cmp.Compare(x.Sequence, y.Sequence) })
	var cycles []Cycle
	cycles, l.p = findCycles(all, nil, l.p, false)
	l.cycles = append(l.cycles, cycles...)
	for _, o := range all {
		l.latest[o.DataItemID] = o
	}
	return all
}

// step advances the simulator a second and reads what it published.
func (l *line) step() []mtconnect.Observation {
	l.agent.Step(time.Second)
	l.now = l.now.Add(time.Second)
	obs := l.read()
	if m := l.machine(); m.Status == StatusAlarm {
		l.alarm, l.reason = l.alarm+time.Second, m.Reason
	}
	return obs
}

// run steps for d and returns the Cycles found meanwhile.
func (l *line) run(d time.Duration) []Cycle {
	from := len(l.cycles)
	for range int(d / time.Second) {
		l.step()
	}
	return l.cycles[from:]
}

// machine is SIM-MILL's row on the board now.
func (l *line) machine() Machine {
	return machineStatuses(slices.Collect(maps.Values(l.latest)), nil, nil, l.now)[0]
}

// health is c's Cycle health against its Program's Baseline.
func (l *line) health(c Cycle) CycleHealth { return cycleHealth(c, l.p.Learning.baseline(c.Program)) }

// driftingAt reports whether c's Program was Drifting once c was found.
func (l *line) driftingAt(c Cycle) bool {
	b := l.p.Learning.baseline(c.Program)
	var times []time.Duration
	for _, s := range l.cycles {
		if s.Program == c.Program && !s.Interrupted && s.End.After(b.LearnedAt) && !s.End.After(c.End) {
			times = append(times, s.End.Sub(s.Start))
		}
	}
	return drifting(times, b.Time)
}

// ratio is how long c took against its Program's normal time.
func ratio(c Cycle) float64 { return float64(c.End.Sub(c.Start)) / float64(simNormal[c.Program]) }

// near reports whether c took want times its Program's normal time, give or take the simulator's 3% jitter.
func near(c Cycle, want float64) bool { return math.Abs(ratio(c)/want-1) <= 0.03 }

func ofProgram(cycles []Cycle, program string) []Cycle {
	return slices.DeleteFunc(slices.Clone(cycles), func(c Cycle) bool { return c.Program != program })
}

func TestScenarioToolWear(t *testing.T) {
	l := warmLine(t)
	l.agent.SetScenario(sim.ToolWear)
	worn := l.run(30 * time.Minute)

	// the part being cut when wear starts is the batch's first, which has no Cycle,
	// so BRACKET's 9 Cycles in this batch are the wear's Cycles 1 to 9
	bracket := ofProgram(worn, "BRACKET")
	firstSlow, firstDrifting := 0, 0
	for i, want := range []float64{1.04, 1.08, 1.12, 1.16, 1.20, 1.24, 1.28, 1.32, 1.36} {
		c, n := bracket[i], i+1
		if !near(c, want) {
			t.Errorf("worn Cycle %d took %.3f × normal, want %.2f", n, ratio(c), want)
		}
		if firstSlow == 0 && l.health(c) == HealthSlow {
			firstSlow = n
		}
		if firstDrifting == 0 && l.driftingAt(c) {
			firstDrifting = n
		}
	}
	if firstSlow < 3 || firstSlow > 5 {
		t.Errorf("first Slow at worn Cycle %d, want about the 4th (+16%%)", firstSlow)
	}
	if firstDrifting < 5 || firstDrifting > 7 {
		t.Errorf("Drifting from worn Cycle %d, want about the 6th", firstDrifting)
	}
	// then it holds at +40% on both Programs, BRACKET staying Drifting
	held := append(bracket[9:], ofProgram(worn, "HOUSING")...)
	if len(held) < 15 {
		t.Fatalf("only %d Cycles after the wear's 10th", len(held))
	}
	for _, c := range held {
		if !near(c, 1.40) || l.health(c) != HealthSlow {
			t.Errorf("%s Cycle at %v took %.3f × normal (%s), want 1.40 and Slow", c.Program, c.End, ratio(c), l.health(c))
		}
	}
	if !l.driftingAt(bracket[len(bracket)-1]) {
		t.Errorf("BRACKET stopped Drifting while held at +40%%")
	}

	// Normal stands for a tool change: the part being cut finishes worn, every one after it is normal
	baseline := *l.p.Learning.baseline("BRACKET")
	l.agent.SetScenario(sim.Normal)
	after := l.run(15 * time.Minute)
	if b := *l.p.Learning.baseline("BRACKET"); b != baseline {
		t.Errorf("BRACKET's Baseline %+v after a tool change, want it kept: %+v", b, baseline)
	}
	for _, c := range after[1:] {
		if !near(c, 1) {
			t.Errorf("%s Cycle at %v took %.3f × normal after a tool change, want 1", c.Program, c.End, ratio(c))
		}
	}
}

func TestScenarioToolWearAcrossBatches(t *testing.T) {
	l := warmLine(t)
	l.until(func(o mtconnect.Observation) bool { return o.Type == "PartCount" && o.Value == "7" })
	l.agent.SetScenario(sim.ToolWear)
	worn := l.run(12 * time.Minute)[1:]

	// part 8 was being cut, so it finishes at its normal time and BRACKET's parts 9 and 10 are the wear's Cycles 1 and 2. HOUSING's
	// first part has no Cycle and adds no wear, so its first Cycle is the wear's 3rd: 4 points on, not 8
	for i, want := range []float64{1.04, 1.08, 1.12, 1.16, 1.20, 1.24, 1.28, 1.32, 1.36, 1.40, 1.40} {
		program := map[bool]string{true: "BRACKET", false: "HOUSING"}[i < 2]
		if c := worn[i]; c.Program != program || !near(c, want) {
			t.Errorf("worn Cycle %d: %s took %.3f × normal, want %s at %.2f", i+1, c.Program, ratio(c), program, want)
		}
	}
}

func TestScenarioFeedInterruption(t *testing.T) {
	l := warmLine(t)
	l.agent.SetScenario(sim.FeedInterruption)
	cycles := l.run(15 * time.Minute)

	// the batch's first part has no Cycle, so the trouble waits for the next part: BRACKET's first Cycle
	if len(cycles) < 20 {
		t.Fatalf("only %d Cycles in 15 minutes", len(cycles))
	}
	if c := cycles[0]; c.Program != "BRACKET" || !near(c, 2) || l.health(c) != HealthSlow {
		t.Errorf("first Cycle: %s took %.3f × normal (%s), want BRACKET at 2 and Slow", c.Program, ratio(c), l.health(c))
	}
	for _, c := range cycles[1:] {
		if !near(c, 1) || l.health(c) != HealthNormal {
			t.Errorf("%s Cycle at %v took %.3f × normal (%s), want 1 and Normal", c.Program, c.End, ratio(c), l.health(c))
		}
	}
	for _, c := range cycles {
		if l.driftingAt(c) {
			t.Errorf("%s Drifting at %v after one slow Cycle", c.Program, c.End)
		}
	}
	if s := l.agent.Scenario(); s != sim.Normal {
		t.Errorf("Scenario %q once the slow part is done, want back to %q by itself", s, sim.Normal)
	}
}

func TestScenarioAlarm(t *testing.T) {
	l := warmLine(t)
	l.agent.SetScenario(sim.Alarm)
	cycles := l.run(15 * time.Minute)

	// BRACKET's first Cycle is the part the Alarm stopped for 30 s: 20 s of cutting and the stop
	if len(cycles) < 20 {
		t.Fatalf("only %d Cycles in 15 minutes", len(cycles))
	}
	if c := cycles[0]; c.Program != "BRACKET" || l.health(c) != HealthInterrupted || !near(c, 2.5) {
		t.Errorf("first Cycle: %s took %.3f × normal (%s), want BRACKET at 2.5 and Interrupted", c.Program, ratio(c), l.health(c))
	}
	for _, c := range cycles[1:] {
		if c.Interrupted || !near(c, 1) {
			t.Errorf("%s Cycle at %v took %.3f × normal (interrupted %v), want 1 and not Interrupted", c.Program, c.End, ratio(c), c.Interrupted)
		}
	}
	if l.alarm != 30*time.Second || l.reason != "Spindle overload" {
		t.Errorf("Machine status Alarm for %v because %q, want 30s because Spindle overload", l.alarm, l.reason)
	}
	if s := l.machine().Status; s != StatusOK {
		t.Errorf("Machine status %s after the Alarm, want OK", s)
	}
	if s := l.agent.Scenario(); s != sim.Normal {
		t.Errorf("Scenario %q once the stopped part is done, want back to %q by itself", s, sim.Normal)
	}
}
