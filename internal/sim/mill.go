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
)

// mill is SIM-MILL's Normal production: the Programs in turn, a batch of each.
type mill struct {
	rng     *rand.Rand
	publish func(item int, value string, at time.Time)
	program int       // index into programs
	parts   int       // parts made in this batch
	done    time.Time // when the part being made finishes
}

func newMill(seed uint64, publish func(int, string, time.Time)) mill {
	return mill{rng: rand.New(rand.NewPCG(seed, seed)), publish: publish}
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

// startPart starts cutting a part at t, taking its Program's normal time give or take the jitter.
func (m *mill) startPart(t time.Time) {
	normal := programs[m.program].normal
	took := time.Duration(float64(normal) * (1 + jitter*(2*m.rng.Float64()-1)))
	m.done = t.Add(took.Round(time.Millisecond))
}

// runUntil publishes everything that happens up to and including now.
func (m *mill) runUntil(now time.Time) {
	for !m.done.After(now) {
		t := m.done
		m.parts++
		m.publish(itemPartCount, strconv.Itoa(m.parts), t)
		if m.parts < batchSize {
			m.startPart(t)
			continue
		}
		m.program = (m.program + 1) % len(programs)
		m.startBatch(t)
	}
}
