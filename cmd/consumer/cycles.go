package main

import (
	"cmp"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/mtconnect"
)

// minCycle is the shortest a Cycle can ever be: a part count increase sooner
// than this after the previous genuine one is a counter glitch, not a part.
const minCycle = 5 * time.Second

// floor is the shortest a Cycle of program ending at end can be: minCycle, or a
// quarter of its Baseline once learned. Cycles found again by a rebuild from
// before it was learned keep minCycle, so a rebuild finds the same Cycles.
func (l Learning) floor(program string, end time.Time) time.Duration {
	b, ok := l.Baselines[program]
	if !ok || !end.After(b.LearnedAt) {
		return minCycle
	}
	return max(minCycle, b.Time/4)
}

// cyclesToLearn is how many non-Interrupted Cycles a Program's Baseline is learned from.
const cyclesToLearn = 10

// Cycle is the making of one part (see GLOSSARY.md), timed by the agent's clock.
type Cycle struct {
	Machine     string
	Program     string
	Start, End  time.Time
	Interrupted bool
}

// CycleProgress is what finding Cycles carries from one call to the next for one machine.
type CycleProgress struct {
	After   int64     `json:"-"`                 // the arrival order (rowid) of the last observation worked through
	Count   int64     `json:"count"`             // the last part count seen
	Counted bool      `json:"counted,omitempty"` // whether any part count has been seen
	Last    time.Time `json:"last,omitzero"`     // the previous genuine increase; zero at the start of a batch
	Program string    `json:"program,omitempty"` // the Program in effect

	// the Position of the last observation worked through, to tell whether a Gap came after it
	mtconnect.Position
	GapsSeen int64 `json:"gaps_seen,omitempty"` // the newest Gap (by GapArrival.Row) already checked for being late

	Interrupted bool            `json:"interrupted,omitempty"` // the Cycle in progress has seen a stop or Fault
	Stopped     bool            `json:"stopped,omitempty"`     // Run state is a stop now
	Faults      map[string]bool `json:"faults,omitempty"`      // Condition data items at Fault now
	EStop       bool            `json:"estop,omitempty"`       // emergency stop triggered now

	Learning Learning `json:"-"` // read from the store's Cycles and Baselines, not saved with the progress
}

// halted reports whether the machine is stopped or faulted right now.
func (p CycleProgress) halted() bool { return p.Stopped || len(p.Faults) > 0 || p.EStop }

// Learning is what one machine's Baselines are learned from.
type Learning struct {
	Baselines map[string]Baseline // by Program
	Cycles    map[string][]Cycle  // by Program without a Baseline: the non-Interrupted Cycles to learn it from so far, oldest first
}

// clone copies l, so the caller's stays as it was.
func (l Learning) clone() Learning {
	cycles := map[string][]Cycle{}
	for program, cs := range l.Cycles {
		cycles[program] = slices.Clone(cs)
	}
	return Learning{Baselines: maps.Clone(l.Baselines), Cycles: cycles}
}

// add counts c towards its Program's Baseline, if it is one to learn from, and
// learns the Baseline once there are enough.
func (l *Learning) add(c Cycle) {
	if c.Interrupted {
		return
	}
	if _, ok := l.Baselines[c.Program]; ok {
		return
	}
	cycles := l.Cycles[c.Program]
	if slices.ContainsFunc(cycles, func(s Cycle) bool { return s.End.Equal(c.End) }) {
		return // found again, after its progress was cleared
	}
	if l.Cycles == nil {
		l.Cycles = map[string][]Cycle{}
	}
	l.Cycles[c.Program] = append(cycles, c)
	l.learn(c.Program)
}

// learnAll learns every Program that has enough Cycles to learn from.
func (l *Learning) learnAll() {
	for program := range l.Cycles {
		l.learn(program)
	}
}

// learn learns program's Baseline if it has enough Cycles to learn from: the median of the first cyclesToLearn.
func (l *Learning) learn(program string) {
	cycles := l.Cycles[program]
	if len(cycles) < cyclesToLearn {
		return
	}
	cycles = cycles[:cyclesToLearn]
	times := make([]time.Duration, len(cycles))
	for i, c := range cycles {
		times[i] = c.End.Sub(c.Start)
	}
	slices.Sort(times)
	last := cycles[len(cycles)-1]
	b := Baseline{Machine: last.Machine, Program: program, Time: (times[cyclesToLearn/2-1] + times[cyclesToLearn/2]) / 2,
		LearnedAt: last.End, LearnedFrom: cyclesToLearn}
	if l.Baselines == nil {
		l.Baselines = map[string]Baseline{}
	}
	l.Baselines[program] = b
	delete(l.Cycles, program)
}

// forget drops the Cycle spanning a late Gap, as SaveCycles deletes it: it ends
// at one of parts, the part count increases past the Gap, and starts before them.
func (l *Learning) forget(parts []time.Time) {
	for program, cycles := range l.Cycles {
		l.Cycles[program] = slices.DeleteFunc(cycles, func(c Cycle) bool {
			return slices.ContainsFunc(parts, c.End.Equal) && !slices.ContainsFunc(parts, c.Start.Equal)
		})
	}
}

// newSince is the Baselines learned since old.
func (l Learning) newSince(old Learning) []Baseline {
	var out []Baseline
	for program, b := range l.Baselines {
		if _, ok := old.Baselines[program]; !ok {
			out = append(out, b)
		}
	}
	return out
}

// baseline is program's Baseline, or nil while it is Learning.
func (l Learning) baseline(program string) *Baseline {
	if b, ok := l.Baselines[program]; ok {
		return &b
	}
	return nil
}

// findCycles finds the Cycles in one machine's observations, in arrival order,
// continuing from p. With continuous timing a part count reset doesn't start a
// new batch, so the first part after it still has a Cycle. A Gap always starts a
// new batch: parts made during it were never seen.
func findCycles(obs []mtconnect.Observation, gaps []mtconnect.Gap, p CycleProgress, continuous bool) ([]Cycle, CycleProgress) {
	var cycles []Cycle
	p.Faults = maps.Clone(p.Faults) // the caller's progress stays as it was
	p.Learning = p.Learning.clone()
	for _, o := range obs {
		if slices.ContainsFunc(gaps, func(g mtconnect.Gap) bool { return between(g, p, o) }) {
			p.Last = time.Time{}
		}
		p.Position = o.Position()
		switch {
		case o.Category == "Condition":
			if level(o.Value) == "Fault" {
				if p.Faults == nil {
					p.Faults = map[string]bool{}
				}
				p.Faults[o.DataItemID] = true
			} else {
				delete(p.Faults, o.DataItemID)
			}
		case o.Type == "Execution":
			// READY and PROGRAM_COMPLETED between parts are changeover, not a stop
			p.Stopped = o.Value == "STOPPED" || o.Value == "INTERRUPTED" || o.Value == "FEED_HOLD"
		case o.Type == "EmergencyStop":
			p.EStop = o.Value == "TRIGGERED"
		case o.Type == "Program" && (o.SubType == "" || o.SubType == "ACTIVE"):
			// the active Program is what runs now; MAIN is only the one that called it
			p.Program = o.Value
		case o.Type == "PartCount":
			n, err := strconv.ParseInt(o.Value, 10, 64)
			if err != nil {
				continue // UNAVAILABLE says nothing about parts made
			}
			prev, counted := p.Count, p.Counted
			p.Count, p.Counted = n, true
			if counted && n < prev && !continuous {
				p.Last = time.Time{}
			}
			if !counted || n <= prev {
				continue
			}
			if !p.Last.IsZero() && o.Timestamp.Sub(p.Last) < p.Learning.floor(p.Program, o.Timestamp) {
				continue
			}
			if !p.Last.IsZero() {
				c := Cycle{Machine: o.Device, Program: p.Program, Start: p.Last, End: o.Timestamp, Interrupted: p.Interrupted}
				cycles = append(cycles, c)
				p.Learning.add(c)
			}
			p.Last = o.Timestamp
			p.Interrupted = p.halted() // a stop or Fault still on carries into the next Cycle
		}
		if p.halted() {
			p.Interrupted = true
		}
	}
	return cycles, p
}

// between reports whether Gap g fell between the last observation worked
// through and o. A Gap is placed by the agent's numbering, not by arrival,
// because it reaches the consumer on its own Kafka topic.
func between(g mtconnect.Gap, p CycleProgress, o mtconnect.Observation) bool {
	// o is past the Gap after a restart (another instance), going backwards (a later epoch, ADR 0005) or falling behind
	return p.Before(g.Start()) && !o.Position().Before(g.Start())
}

// Baseline is a Program's normal Cycle time (see GLOSSARY.md). Once learned it is fixed.
type Baseline struct {
	Machine     string
	Program     string
	Time        time.Duration
	LearnedAt   time.Time // the end of the last Cycle it was learned from, by the agent's clock
	LearnedFrom int       // how many Cycles it was learned from
}

// CycleHealth is how well one Cycle went (see GLOSSARY.md).
type CycleHealth string

const (
	HealthLearning    CycleHealth = "Learning"
	HealthNormal      CycleHealth = "Normal"
	HealthSlow        CycleHealth = "Slow"
	HealthFast        CycleHealth = "Fast"
	HealthInterrupted CycleHealth = "Interrupted"
)

// tolerance is how far, in percent, a Cycle may be from its Baseline and still be Normal.
const tolerance = 15

// cycleHealth judges c against its Program's Baseline b, nil while the Program is Learning.
// The Cycles b was learned from are Learning too.
func cycleHealth(c Cycle, b *Baseline) CycleHealth {
	took := c.End.Sub(c.Start)
	switch {
	case c.Interrupted:
		return HealthInterrupted
	case b == nil || !c.End.After(b.LearnedAt):
		return HealthLearning
	case took*100 > b.Time*(100+tolerance):
		return HealthSlow
	case took*100 < b.Time*(100-tolerance):
		return HealthFast
	}
	return HealthNormal
}

// CycleRow is one machine and Program in the board's Cycle list.
type CycleRow struct {
	Machine   string        `json:"machine"`
	Program   string        `json:"program"`
	Learning  int           `json:"learning"`           // non-Interrupted Cycles so far, up to learn_from
	LearnFrom int           `json:"learn_from"`         // how many the Baseline will be learned from
	Baseline  float64       `json:"baseline,omitempty"` // seconds; absent while Learning
	Drifting  bool          `json:"drifting,omitempty"` // see GLOSSARY.md
	Recent    []RecentCycle `json:"recent"`             // newest first
}

// RecentCycle is one Cycle as the board shows it.
type RecentCycle struct {
	End     time.Time   `json:"end"`
	Seconds float64     `json:"seconds"`
	Health  CycleHealth `json:"health"`
}

// cycleRows groups recent Cycles (newest first) into one row per machine and
// Program, sorted by name, each judged against its Program's Baseline in learning.
// uninterrupted is each one's count of non-Interrupted Cycles, and since the times of
// those since its Baseline, oldest first, which decide whether it is Drifting.
func cycleRows(recent []Cycle, uninterrupted map[ProgramKey]int, learning map[string]Learning, since map[ProgramKey][]time.Duration) []CycleRow {
	byProgram := map[ProgramKey]*CycleRow{}
	for _, c := range recent {
		k := ProgramKey{Machine: c.Machine, Program: c.Program}
		b := learning[c.Machine].baseline(c.Program)
		r := byProgram[k]
		if r == nil {
			r = &CycleRow{Machine: c.Machine, Program: c.Program, Learning: min(uninterrupted[k], cyclesToLearn), LearnFrom: cyclesToLearn}
			if b != nil {
				r.Learning, r.Baseline, r.Drifting = b.LearnedFrom, b.Time.Seconds(), drifting(since[k], b.Time)
			}
			byProgram[k] = r
		}
		r.Recent = append(r.Recent, RecentCycle{End: c.End, Seconds: c.End.Sub(c.Start).Seconds(), Health: cycleHealth(c, b)})
	}
	rows := make([]CycleRow, 0, len(byProgram))
	for _, r := range byProgram {
		rows = append(rows, *r)
	}
	slices.SortFunc(rows, func(a, b CycleRow) int {
		return cmp.Or(cmp.Compare(a.Machine, b.Machine), cmp.Compare(a.Program, b.Program))
	})
	return rows
}

const (
	driftWindow = 5  // how many recent Cycles Drifting judges; odd, so their median is the middle one
	driftAbove  = 10 // how far, in percent, their median must be above the Baseline
	driftLonger = 4  // how many of them must be longer than the Cycle before to start Drifting
)

// drifting reports whether a Program is Drifting (see GLOSSARY.md), given the times of its
// non-Interrupted Cycles since its Baseline b was learned, oldest first.
func drifting(times []time.Duration, b time.Duration) bool {
	on := false
	// the first window needs a Cycle before it, to tell whether its first Cycle was longer
	for end := driftWindow + 1; end <= len(times); end++ {
		window := slices.Clone(times[end-driftWindow : end])
		longer := 0
		for i := end - driftWindow; i < end; i++ {
			if times[i] > times[i-1] {
				longer++
			}
		}
		slices.Sort(window)
		// once started it stays while the median alone is high: a worn tool that stopped getting worse is still worn
		on = window[driftWindow/2]*100 > b*(100+driftAbove) && (on || longer >= driftLonger)
	}
	return on
}
