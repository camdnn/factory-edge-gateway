package sim

import (
	"math/rand/v2"
	"strconv"
	"time"
)

// program is one Program SIM-MILL runs, with its normal Cycle time.
type program struct {
	name    string
	normal  time.Duration
	spindle int // RPM while it cuts
}

var programs = []program{
	{name: "BRACKET", normal: 20 * time.Second, spindle: 8000},
	{name: "HOUSING", normal: 45 * time.Second, spindle: 6000},
}

const (
	batchSize = 10   // parts per batch; the part count resets at each batch start
	jitter    = 0.03 // how far, as a fraction, a part's time strays from its Program's normal time
	wearStep  = 0.04 // how much longer, as a fraction of normal, each worn part takes than the one before
	wearMost  = 10   // worn parts after which the wear holds (+40%)
	alarmStop = 30 * time.Second
)

// Scenario is a kind of trouble SIM-MILL acts out on purpose (see GLOSSARY.md).
// A switch takes effect from the next part: the part being cut finishes as it began.
type Scenario string

const (
	Normal           Scenario = "normal"            // healthy production; stands for a tool change, so it ends any wear
	ToolWear         Scenario = "tool-wear"         // each part takes 4% of normal longer than the one before, up to +40%, until Normal
	FeedInterruption Scenario = "feed-interruption" // one part takes twice as long, then back to Normal by itself
	Alarm            Scenario = "alarm"             // a Fault stops one part for 30 s, then back to Normal by itself
)

// Scenarios is every Scenario, in the order to offer them.
var Scenarios = []Scenario{Normal, ToolWear, FeedInterruption, Alarm}

// mill is SIM-MILL's production: the Programs in turn, a batch of each, acting out its Scenario.
type mill struct {
	rng     *rand.Rand
	publish func(item int, value string, at time.Time)
	program int       // index into programs
	parts   int       // parts made in this batch
	done    time.Time // when the part being made finishes

	scenario Scenario
	worn     int       // Cycles cut with the worn tool so far, up to wearMost
	acting   Scenario  // the one-part Scenario the part being cut acts out, if any
	stop     time.Time // when the Alarm stops the part being cut; zero if it doesn't
	resume   time.Time // when the part being cut starts again after the Alarm; zero if it doesn't
}

func newMill(seed uint64, publish func(int, string, time.Time)) mill {
	return mill{rng: rand.New(rand.NewPCG(seed, seed)), publish: publish, scenario: Normal}
}

// switchTo makes s the Scenario from the next part on. Any Scenario but Tool wear ends the wear.
func (m *mill) switchTo(s Scenario) {
	if s != ToolWear {
		m.worn = 0
	}
	m.scenario = s
}

// begin starts the machine at t, cutting the first part of its first batch.
func (m *mill) begin(t time.Time) {
	m.publish(itemExecution, "ACTIVE", t)
	m.publish(itemCondition, "Normal", t)
	m.startBatch(t)
}

// startBatch starts a batch of the current Program at t.
func (m *mill) startBatch(t time.Time) {
	p := programs[m.program]
	m.parts = 0
	m.publish(itemProgram, p.name, t)
	m.publish(itemPartCount, "0", t)
	m.publish(itemSpindle, strconv.Itoa(p.spindle), t)
	m.startPart(t)
}

// startPart starts cutting a part at t, taking its Program's normal time give or take
// the jitter, or longer as the Scenario says.
func (m *mill) startPart(t time.Time) {
	normal := programs[m.program].normal
	factor, stopped := 1.0, time.Duration(0)
	switch {
	case m.scenario == ToolWear:
		if m.parts > 0 { // a batch's first part has no Cycle, so it cuts at the wear so far: each Cycle 4 points on
			m.worn = min(m.worn+1, wearMost)
		}
		factor += wearStep * float64(m.worn)
	case m.parts == 0:
		// a batch's first part has no Cycle (see GLOSSARY.md), so one-part trouble waits for the next
	case m.scenario == FeedInterruption:
		m.acting = m.scenario
		factor = 2
	case m.scenario == Alarm:
		m.acting = m.scenario
		m.stop = t.Add(normal / 4)
		m.resume = m.stop.Add(alarmStop)
		stopped = alarmStop
	}
	took := time.Duration(float64(normal) * factor * (1 + jitter*(2*m.rng.Float64()-1)))
	m.done = t.Add(took.Round(time.Millisecond) + stopped)
}

// runUntil publishes everything that happens up to and including now.
func (m *mill) runUntil(now time.Time) {
	for {
		// within a part, the stop comes before the resume, and both before the part is done
		switch {
		case !m.stop.IsZero() && !m.stop.After(now):
			t := m.stop
			m.stop = time.Time{}
			m.publish(itemCondition, "Fault: Spindle overload", t)
			m.publish(itemExecution, "STOPPED", t)
			m.publish(itemSpindle, "0", t)
			continue
		case !m.resume.IsZero() && !m.resume.After(now):
			t := m.resume
			m.resume = time.Time{}
			m.publish(itemCondition, "Normal", t)
			m.publish(itemExecution, "ACTIVE", t)
			m.publish(itemSpindle, strconv.Itoa(programs[m.program].spindle), t)
			continue
		case m.done.After(now):
			return
		}
		t := m.done
		m.parts++
		m.publish(itemPartCount, strconv.Itoa(m.parts), t)
		if m.acting != "" && m.scenario == m.acting {
			m.scenario = Normal // its one part is done, unless another Scenario was picked meanwhile
		}
		m.acting = ""
		if m.parts < batchSize {
			m.startPart(t)
			continue
		}
		m.program = (m.program + 1) % len(programs)
		m.startBatch(t)
	}
}
