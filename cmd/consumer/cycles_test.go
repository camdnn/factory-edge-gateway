package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/mtconnect"
)

var t0 = time.Date(2026, 11, 10, 4, 0, 0, 0, time.UTC)

// at is an observation of the Okuma made at t0 plus offset.
func at(offset time.Duration, category, typ, value string) mtconnect.Observation {
	return mtconnect.Observation{Device: "OKUMA", DeviceUUID: "OKUMA", DataItemID: typ,
		Category: category, Type: typ, Value: value, Timestamp: t0.Add(offset)}
}

func parts(offset time.Duration, n string) mtconnect.Observation {
	return at(offset, "Event", "PartCount", n)
}
func program(offset time.Duration, p string) mtconnect.Observation {
	return at(offset, "Event", "Program", p)
}
func run(offset time.Duration, state string) mtconnect.Observation {
	return at(offset, "Event", "Execution", state)
}

// show writes Cycles as "program duration" with "!" for Interrupted, so a test reads like its worked example.
func show(cycles []Cycle) string {
	var s []string
	for _, c := range cycles {
		mark := ""
		if c.Interrupted {
			mark = "!"
		}
		s = append(s, fmt.Sprintf("%s %s%s", c.Program, c.End.Sub(c.Start), mark))
	}
	return fmt.Sprint(s)
}

// The demo Okuma's loop, as stored on 2026-11-10: each Program makes one part, the
// counter ticks again about 2 s after the 1E part as 4B starts, and resets at the other changes.
var okumaLoop = []mtconnect.Observation{
	program(0, "HOB"),
	parts(0, "0"),
	run(0, "ACTIVE"),
	run(3*time.Minute+19*time.Second, "PROGRAM_COMPLETED"),
	run(3*time.Minute+20*time.Second, "READY"),
	parts(3*time.Minute+20*time.Second, "1"), // HOB part
	program(3*time.Minute+21*time.Second, "1E"),
	parts(3*time.Minute+21*time.Second, "0"),
	run(3*time.Minute+23*time.Second, "ACTIVE"),
	run(14*time.Minute+15*time.Second, "PROGRAM_COMPLETED"),
	parts(14*time.Minute+16*time.Second, "1"), // 1E part
	run(14*time.Minute+16*time.Second, "READY"),
	program(14*time.Minute+18*time.Second, "4B"),
	parts(14*time.Minute+18*time.Second, "2"), // the fake tick
	run(14*time.Minute+18*time.Second, "ACTIVE"),
	run(24*time.Minute+5*time.Second, "PROGRAM_COMPLETED"),
	parts(24*time.Minute+5*time.Second, "3"), // 4B part
	run(24*time.Minute+5*time.Second, "READY"),
	program(24*time.Minute+5*time.Second, "TRAN"),
	parts(24*time.Minute+5*time.Second, "0"),
	run(24*time.Minute+7*time.Second, "ACTIVE"),
	run(24*time.Minute+23*time.Second, "PROGRAM_COMPLETED"),
	parts(24*time.Minute+24*time.Second, "1"), // TRAN part
	run(24*time.Minute+24*time.Second, "READY"),
}

func TestCyclesOkumaWithContinuousTiming(t *testing.T) {
	got, _ := findCycles(okumaLoop, nil, CycleProgress{}, true)
	want := "[1E 10m56s 4B 9m49s TRAN 19s]" // HOB's part is the first seen, so nothing times it
	if show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

func TestCyclesOkumaWithoutContinuousTiming(t *testing.T) {
	got, _ := findCycles(okumaLoop, nil, CycleProgress{}, false)
	want := "[4B 9m49s]" // every other part is the first of a batch
	if show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

func TestCyclesResetStartsANewBatch(t *testing.T) {
	got, _ := findCycles([]mtconnect.Observation{
		parts(0, "8"),
		parts(20*time.Second, "9"), // the first increase seen starts timing
		parts(40*time.Second, "10"),
		parts(45*time.Second, "0"), // new batch
		parts(70*time.Second, "1"), // its first part: no Cycle, but timing starts
		parts(90*time.Second, "2"),
		parts(100*time.Second, "0"),
		parts(110*time.Second, "0"), // a repeated value is not a part
		parts(130*time.Second, "1"),
		parts(150*time.Second, "2"),
	}, nil, CycleProgress{}, false)
	want := "[ 20s  20s  20s]"
	if show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

func TestCyclesIgnoreAnIncreaseUnderFiveSeconds(t *testing.T) {
	got, _ := findCycles([]mtconnect.Observation{
		parts(0, "1"),
		parts(10*time.Second, "2"),
		parts(14900*time.Millisecond, "3"), // 4.9 s after the previous genuine increase
		parts(15*time.Second, "4"),         // 5 s after it: a Cycle, timed from that increase
		parts(40*time.Second, "5"),
	}, nil, CycleProgress{}, false)
	want := "[ 5s  25s]"
	if show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

func cond(offset time.Duration, id, value string) mtconnect.Observation {
	o := at(offset, "Condition", "SYSTEM", value)
	o.DataItemID = id
	return o
}

// stopsAndFaults is a run of 20 s Cycles, each with something different happening during it.
var stopsAndFaults = []mtconnect.Observation{
	parts(-20*time.Second, "0"),
	run(0, "ACTIVE"),
	parts(0, "1"),
	run(20*time.Second, "STOPPED"),
	run(30*time.Second, "ACTIVE"),
	parts(60*time.Second, "2"), // stopped for 10 s: Interrupted
	run(80*time.Second, "PROGRAM_COMPLETED"),
	parts(80*time.Second, "3"), // PROGRAM_COMPLETED and READY between parts are changeover
	run(81*time.Second, "READY"),
	run(83*time.Second, "ACTIVE"),
	parts(100*time.Second, "4"),
	cond(110*time.Second, "hydraulic", "Fault: Low pressure"),
	cond(115*time.Second, "hydraulic", "Normal"),
	parts(120*time.Second, "5"), // a Fault came and went: Interrupted
	cond(125*time.Second, "coolant", "Fault: Coolant low"),
	parts(140*time.Second, "6"), // still faulted at the start of the next Cycle
	parts(160*time.Second, "7"), // so this one is Interrupted too
	cond(161*time.Second, "coolant", "Normal"),
	run(165*time.Second, "FEED_HOLD"),
	run(170*time.Second, "ACTIVE"),
	parts(180*time.Second, "8"),
	at(190*time.Second, "Event", "EmergencyStop", "TRIGGERED"),
	at(191*time.Second, "Event", "EmergencyStop", "ARMED"),
	parts(200*time.Second, "9"),
	parts(220*time.Second, "10"),
}

func TestCyclesInterruptedByAStopOrFault(t *testing.T) {
	got, _ := findCycles(stopsAndFaults, nil, CycleProgress{}, false)
	want := "[ 1m0s!  20s  20s  20s!  20s!  20s!  20s!  20s!  20s]"
	if show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

func TestCyclesNoneWithoutIncreases(t *testing.T) {
	mazak := func(o mtconnect.Observation) mtconnect.Observation {
		o.Device, o.DeviceUUID = "Mazak", "Mazak"
		return o
	}
	got, _ := findCycles([]mtconnect.Observation{
		mazak(parts(0, "0")),
		mazak(program(0, "4000-OP10")),
		mazak(run(0, "ACTIVE")),
		mazak(run(10*time.Minute, "READY")),
		mazak(parts(10*time.Minute, "0")),
		mazak(program(11*time.Minute, "4000-OP20")),
		mazak(run(11*time.Minute, "ACTIVE")),
	}, nil, CycleProgress{}, false)
	if len(got) != 0 {
		t.Errorf("cycles = %s, want none", show(got))
	}
}

// numbered gives o its place in an agent's numbering.
func numbered(instance, seq uint64, o mtconnect.Observation) mtconnect.Observation {
	o.InstanceID, o.Sequence = instance, seq
	return o
}

// The 1E Cycle from 2026-11-10: the edge fell behind the agent's buffer, and the
// parts made meanwhile were never seen, so the first part after the Gap starts a new batch.
var behind = []mtconnect.Gap{{InstanceID: 7, From: 102, ResumedAt: 900, Missed: 798, Reason: mtconnect.GapFellBehind}}
var acrossGap = []mtconnect.Observation{
	numbered(7, 99, parts(-10*time.Minute, "0")),
	numbered(7, 100, parts(0, "1")), // the first increase seen starts timing
	numbered(7, 101, parts(10*time.Minute+56*time.Second, "2")),
	// the Gap: sequences 102 to 899 never collected
	numbered(7, 850, parts(7*time.Hour+56*time.Minute, "45")), // from the snapshot after the Gap: no Cycle
	numbered(7, 901, parts(8*time.Hour+6*time.Minute+56*time.Second, "46")),
}

func TestCyclesGapStartsANewBatch(t *testing.T) {
	for _, continuous := range []bool{true, false} { // unlike a reset, a Gap breaks continuous timing too
		got, _ := findCycles(acrossGap, behind, CycleProgress{}, continuous)
		if want := "[ 10m56s  10m56s]"; show(got) != want {
			t.Errorf("continuous %v: cycles = %s, want %s", continuous, show(got), want)
		}
	}
}

// An agent that numbers sequences again without a new instance: the edge moves to a
// new epoch (ADR 0005), so the Gap starts a new batch at once, not when the new
// numbering climbs past where the old one stopped.
var backwards = []mtconnect.Gap{{InstanceID: 7, From: 102, ResumedAt: 5, ResumedEpoch: 1, Reason: mtconnect.GapSequencesBackwards}}
var acrossBackwards = []mtconnect.Observation{
	numbered(7, 99, parts(-10*time.Minute, "0")),
	numbered(7, 100, parts(0, "1")),
	numbered(7, 101, parts(10*time.Minute+56*time.Second, "2")),
	// the Gap: numbering starts again in epoch 1
	epoch(1, numbered(7, 4, parts(time.Hour, "3"))), // from the snapshot after the Gap: no Cycle
	epoch(1, numbered(7, 50, parts(time.Hour+10*time.Minute+56*time.Second, "4"))),
	epoch(1, numbered(7, 102, parts(time.Hour+21*time.Minute+52*time.Second, "5"))), // past the Gap's From: still the same batch
	epoch(1, numbered(7, 150, parts(time.Hour+32*time.Minute+48*time.Second, "6"))),
}

func TestCyclesBackwardsStartsANewBatch(t *testing.T) {
	got, _ := findCycles(acrossBackwards, backwards, CycleProgress{}, false)
	if want := "[ 10m56s  10m56s  10m56s  10m56s]"; show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

// epoch places o in an epoch of its agent instance.
func epoch(e uint64, o mtconnect.Observation) mtconnect.Observation {
	o.Epoch = e
	return o
}

// An agent restart caught at once misses no observations the edge can count, but parts may still go unseen.
func TestCyclesAgentRestartStartsANewBatch(t *testing.T) {
	gaps := []mtconnect.Gap{
		{InstanceID: 3, From: 40, ResumedAt: 60, Missed: 20, Reason: mtconnect.GapFellBehind}, // another agent's
		{InstanceID: 7, From: 102, ResumedAt: 5, Missed: 0, Reason: mtconnect.GapAgentRestarted},
	}
	got, _ := findCycles([]mtconnect.Observation{
		numbered(7, 99, parts(-20*time.Second, "0")),
		numbered(7, 100, parts(0, "1")),
		numbered(7, 101, parts(20*time.Second, "2")),
		numbered(8, 3, parts(40*time.Second, "3")), // the restarted agent: no Cycle
		numbered(8, 6, parts(60*time.Second, "4")),
	}, gaps, CycleProgress{}, false)
	if want := "[ 20s  20s]"; show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

// Housekeeping finds Cycles a few observations at a time, so a split anywhere must not change them.
func TestCyclesSameWhenFoundInTwoCalls(t *testing.T) {
	cases := []struct {
		obs  []mtconnect.Observation
		gaps []mtconnect.Gap
	}{{okumaLoop, nil}, {stopsAndFaults, nil}, {acrossGap, behind}}
	for _, continuous := range []bool{true, false} {
		for _, c := range cases {
			whole, _ := findCycles(c.obs, c.gaps, CycleProgress{}, continuous)
			for split := range c.obs {
				first, p := findCycles(c.obs[:split], c.gaps, CycleProgress{}, continuous)
				second, _ := findCycles(c.obs[split:], c.gaps, p, continuous)
				if got := show(append(first, second...)); got != show(whole) {
					t.Errorf("continuous %v, split at %d: cycles = %s, want %s", continuous, split, got, show(whole))
				}
			}
		}
	}
}

// A machine reporting both its main and active Program, like the Mazak, makes parts for the active one.
func TestCyclesBelongToTheActiveProgram(t *testing.T) {
	sub := func(o mtconnect.Observation, subType string) mtconnect.Observation {
		o.SubType, o.DataItemID = subType, "Program"+subType
		return o
	}
	got, _ := findCycles([]mtconnect.Observation{
		parts(0, "0"),
		parts(time.Minute, "1"),
		sub(program(time.Minute, "O1000"), "MAIN"),
		sub(program(time.Minute, "O2000"), "ACTIVE"),
		parts(2*time.Minute, "2"),
		sub(program(2*time.Minute, "O1001"), "MAIN"),
		parts(3*time.Minute, "3"),
	}, nil, CycleProgress{}, false)
	want := "[O2000 1m0s O2000 1m0s]"
	if show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

func TestCycleRowsOnePerMachineAndProgram(t *testing.T) {
	cycle := func(machine, program string, end, seconds int, interrupted bool) Cycle {
		e := t0.Add(time.Duration(end) * time.Minute)
		return Cycle{Machine: machine, Program: program, Start: e.Add(-time.Duration(seconds) * time.Second), End: e, Interrupted: interrupted}
	}
	got := cycleRows([]Cycle{ // newest first, as the store gives them
		cycle("OKUMA", "TRAN", 50, 19, false),
		cycle("SIM-MILL", "P1", 40, 20, true),
		cycle("OKUMA", "1E", 35, 612, false),
		cycle("OKUMA", "1E", 30, 690, false),
		cycle("OKUMA", "1E", 20, 656, false), // the last it was learned from
		cycle("OKUMA", "TRAN", 25, 18, true),
	}, map[ProgramKey]int{{Machine: "OKUMA", Program: "TRAN"}: 1, {Machine: "OKUMA", Program: "1E"}: 14},
		map[string]Learning{"OKUMA": {Baselines: map[string]Baseline{"1E": {Machine: "OKUMA", Program: "1E", Time: 588 * time.Second,
			LearnedAt: time.Date(2026, 11, 10, 4, 20, 0, 0, time.UTC), LearnedFrom: 10}}}},
		// the median of the last 5 is 660 s, over 10% above 588 s, and each is longer than the one before
		map[ProgramKey][]time.Duration{{Machine: "OKUMA", Program: "1E"}: {600 * time.Second, 620 * time.Second, 640 * time.Second,
			660 * time.Second, 680 * time.Second, 700 * time.Second}})

	want := []CycleRow{
		{Machine: "OKUMA", Program: "1E", Learning: 10, LearnFrom: 10, Baseline: 588, Drifting: true, Recent: []RecentCycle{
			{End: time.Date(2026, 11, 10, 4, 35, 0, 0, time.UTC), Seconds: 612, Health: HealthNormal},
			{End: time.Date(2026, 11, 10, 4, 30, 0, 0, time.UTC), Seconds: 690, Health: HealthSlow},
			{End: time.Date(2026, 11, 10, 4, 20, 0, 0, time.UTC), Seconds: 656, Health: HealthLearning}}},
		{Machine: "OKUMA", Program: "TRAN", Learning: 1, LearnFrom: 10, Recent: []RecentCycle{
			{End: time.Date(2026, 11, 10, 4, 50, 0, 0, time.UTC), Seconds: 19, Health: HealthLearning},
			{End: time.Date(2026, 11, 10, 4, 25, 0, 0, time.UTC), Seconds: 18, Health: HealthInterrupted}}},
		{Machine: "SIM-MILL", Program: "P1", Learning: 0, LearnFrom: 10, Recent: []RecentCycle{
			{End: time.Date(2026, 11, 10, 4, 40, 0, 0, time.UTC), Seconds: 20, Health: HealthInterrupted}}},
	}
	if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) {
		t.Errorf("rows = %+v\nwant %+v", got, want)
	}
}

// Progress stored before Position was a type loads unchanged, and is written back with the same keys.
func TestCycleProgressJSON(t *testing.T) {
	stored := `{"count":1,"counted":true,"instance":7,"epoch":2,"sequence":50}`
	var p CycleProgress
	if err := json.Unmarshal([]byte(stored), &p); err != nil {
		t.Fatal(err)
	}
	if want := (mtconnect.Position{Instance: 7, Epoch: 2, Sequence: 50}); p.Position != want {
		t.Errorf("Position = %+v, want %+v", p.Position, want)
	}
	written, err := json.Marshal(p)
	if err != nil || string(written) != stored {
		t.Errorf("Marshal = %s, %v; want %s", written, err, stored)
	}
}

// A 10m00s Baseline: ±15% is 8m30s to 11m30s.
func TestCycleHealthEdges(t *testing.T) {
	b := Baseline{Time: 10 * time.Minute, LearnedAt: t0}
	cases := []struct {
		took        time.Duration
		interrupted bool
		want        CycleHealth
	}{
		{10 * time.Minute, false, HealthNormal},
		{11*time.Minute + 30*time.Second, false, HealthNormal},
		{11*time.Minute + 30*time.Second + time.Millisecond, false, HealthSlow},
		{8*time.Minute + 30*time.Second, false, HealthNormal},
		{8*time.Minute + 30*time.Second - time.Millisecond, false, HealthFast},
		{10 * time.Minute, true, HealthInterrupted},
	}
	for _, c := range cases {
		end := t0.Add(time.Hour)
		got := cycleHealth(Cycle{Start: end.Add(-c.took), End: end, Interrupted: c.interrupted}, &b)
		if got != c.want {
			t.Errorf("%s (interrupted %v): health = %s, want %s", c.took, c.interrupted, got, c.want)
		}
	}
}

func TestCycleHealthLearning(t *testing.T) {
	b := Baseline{Time: 10 * time.Minute, LearnedAt: t0}
	learnt := Cycle{Start: t0.Add(-20 * time.Minute), End: t0} // the last Cycle it was learned from
	if got := cycleHealth(learnt, &b); got != HealthLearning {
		t.Errorf("health of a Cycle learned from = %s, want Learning", got)
	}
	if got := cycleHealth(Cycle{Start: t0, End: t0.Add(20 * time.Minute)}, nil); got != HealthLearning {
		t.Errorf("health with no Baseline = %s, want Learning", got)
	}
	if got := cycleHealth(Cycle{Start: t0, End: t0.Add(time.Minute), Interrupted: true}, nil); got != HealthInterrupted {
		t.Errorf("health of an Interrupted Cycle while Learning = %s, want Interrupted", got)
	}
}

// timed is a run of P1 Cycles taking secs each, back to back from t0; a negative
// number is a Cycle of that many seconds with a stop during it, so Interrupted.
func timed(secs ...int) []mtconnect.Observation {
	obs := []mtconnect.Observation{program(0, "P1"), parts(0, "0"), run(0, "ACTIVE"), parts(0, "1")}
	var end time.Duration
	for i, s := range secs {
		start := end
		end += time.Duration(abs(s)) * time.Second
		if s < 0 {
			obs = append(obs, run(start+time.Second, "STOPPED"), run(start+2*time.Second, "ACTIVE"))
		}
		obs = append(obs, parts(end, strconv.Itoa(i+2)))
	}
	return obs
}

func abs(n int) int { return max(n, -n) }

// healths writes each Cycle's health against the Baselines learned for its Program.
func healths(cycles []Cycle, l Learning) string {
	var s []string
	for _, c := range cycles {
		s = append(s, string(cycleHealth(c, l.baseline(c.Program))))
	}
	return fmt.Sprint(s)
}

func TestBaselineMedian(t *testing.T) {
	obs := timed(600, 590, 610, -60, 620, 580, 605, 595, 900, 300, 615, // the 10th uninterrupted ends at 6075 s
		700, 800, 800, 800, 800, 800) // a run of slow Cycles
	cycles, p := findCycles(obs, nil, CycleProgress{}, false)

	// sorted, the 10 are 300 580 590 595 600 605 610 615 620 900: the median is (600+605)/2
	want := Baseline{Machine: "OKUMA", Program: "P1", Time: 10*time.Minute + 2500*time.Millisecond,
		LearnedAt: time.Date(2026, 11, 10, 5, 41, 15, 0, time.UTC), LearnedFrom: 10}
	if got := p.Learning.Baselines["P1"]; got != want {
		t.Errorf("Baseline = %+v, want %+v", got, want)
	}
	wantHealth := "[Learning Learning Learning Interrupted Learning Learning Learning Learning Learning Learning Learning" +
		" Slow Slow Slow Slow Slow Slow]"
	if got := healths(cycles, p.Learning); got != wantHealth {
		t.Errorf("health = %s, want %s", got, wantHealth)
	}
}

// learnt is progress for a machine whose Program P1 has Baseline b.
func learnt(b time.Duration) CycleProgress {
	return CycleProgress{Program: "P1", Learning: Learning{Baselines: map[string]Baseline{"P1": {Program: "P1", Time: b}}}}
}

func TestCyclesFloorQuarter(t *testing.T) {
	got, _ := findCycles([]mtconnect.Observation{
		parts(-time.Minute, "0"),
		parts(0, "1"),
		parts(10*time.Minute, "2"),
		parts(12*time.Minute+29*time.Second, "3"), // 2m29s after: under 25% of 10m
		parts(12*time.Minute+30*time.Second, "4"), // 2m30s after: a Cycle
	}, nil, learnt(10*time.Minute), false)
	if want := "[P1 10m0s P1 2m30s]"; show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

func TestCyclesFloorMin(t *testing.T) {
	got, _ := findCycles([]mtconnect.Observation{
		parts(-time.Minute, "0"),
		parts(0, "1"),
		parts(16*time.Second, "2"),
		parts(20500*time.Millisecond, "3"), // 4.5 s after: over 25% of 16 s, but under 5 s
		parts(21*time.Second, "4"),
	}, nil, learnt(16*time.Second), false)
	if want := "[P1 16s P1 5s]"; show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

// A rebuild finds Cycles again with the Baseline already learned: those before it keep the 5 s floor they were found with.
func TestCyclesFloorOnceLearned(t *testing.T) {
	p := learnt(10 * time.Minute)
	b := p.Learning.Baselines["P1"]
	b.LearnedAt = t0.Add(time.Hour)
	p.Learning.Baselines["P1"] = b
	got, _ := findCycles([]mtconnect.Observation{
		parts(-time.Minute, "0"),
		parts(0, "1"),
		parts(time.Minute, "2"), // under 25% of the Baseline, but before it was learned
	}, nil, p, false)
	if want := "[P1 1m0s]"; show(got) != want {
		t.Errorf("cycles = %s, want %s", show(got), want)
	}
}

// drifts writes whether a Program with a 100 s Baseline is Drifting after each of
// its Cycles since the Baseline, taking secs each: "D" for Drifting, "." for not.
func drifts(secs ...int) string {
	var times []time.Duration
	s := ""
	for _, n := range secs {
		times = append(times, time.Duration(n)*time.Second)
		if drifting(times, 100*time.Second) {
			s += "D"
		} else {
			s += "."
		}
	}
	return s
}

// the median of the last 5 passes 110 s at the 6th Cycle (104..120), with every one longer than the one before
func TestDriftingStaircase(t *testing.T) {
	if got, want := drifts(100, 104, 108, 112, 116, 120, 124), ".....DD"; got != want {
		t.Errorf("drifting = %s, want %s", got, want)
	}
}

// a worn tool that has stopped getting worse stays flagged at +40%, with no Cycle longer than the one before
func TestDriftingHoldsAtAPlateau(t *testing.T) {
	if got, want := drifts(100, 104, 108, 112, 116, 120, 124, 128, 132, 136, 140, 140, 140, 140, 140, 140), ".....DDDDDDDDDDD"; got != want {
		t.Errorf("drifting = %s, want %s", got, want)
	}
}

// one step down among the last 5 leaves the median high, so it stays
func TestDriftingSurvivesAJitteryStep(t *testing.T) {
	if got, want := drifts(100, 104, 108, 112, 116, 120, 124, 128, 121, 132, 136), ".....DDDDDD"; got != want {
		t.Errorf("drifting = %s, want %s", got, want)
	}
}

// the median of 136 140 110 110 110 is 110, exactly 10% above, so it clears and stays clear near the Baseline
func TestDriftingClearsNearTheBaseline(t *testing.T) {
	if got, want := drifts(100, 104, 108, 112, 116, 120, 124, 128, 132, 136, 140, 110, 110, 110, 100, 102, 98), ".....DDDDDDDD...."; got != want {
		t.Errorf("drifting = %s, want %s", got, want)
	}
}

// 5 long, ever longer Cycles are not enough: it needs a 6th
func TestDriftingNeedsSixCycles(t *testing.T) {
	if got, want := drifts(120, 130, 140, 150, 160, 170), ".....D"; got != want {
		t.Errorf("drifting = %s, want %s", got, want)
	}
}

func TestDriftingNotFromOneLongCycle(t *testing.T) {
	if got, want := drifts(100, 100, 100, 100, 100, 100, 300, 100, 100), "........."; got != want {
		t.Errorf("drifting = %s, want %s", got, want)
	}
}

// Cycles long from the start but not getting longer never start it
func TestDriftingNeedsCyclesGettingLonger(t *testing.T) {
	if got, want := drifts(140, 140, 140, 140, 140, 140, 140, 140), "........"; got != want {
		t.Errorf("drifting = %s, want %s", got, want)
	}
}
