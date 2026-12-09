// Package sim is an MTConnect agent for one simulated machine, SIM-MILL, so its
// data takes the same path as a real machine's (ADR 0003).
package sim

import (
	"encoding/xml"
	"fmt"
	"log"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	Machine    = "SIM-MILL"
	BufferSize = 10000 // observations the agent keeps, as a real agent's ring buffer does
	countLimit = 1000  // most observations one /sample answers with
)

// dataItem is one thing SIM-MILL reports.
type dataItem struct {
	id        string
	component string // the ComponentStream it belongs to
	category  string // Samples, Events or Condition
	element   string // e.g. Execution; for a Condition, its type
	subType   string
}

const (
	itemExecution = iota
	itemProgram
	itemPartCount
	itemSpindle
	itemCondition
)

var dataItems = []dataItem{
	itemExecution: {id: "exec", component: "path", category: "Events", element: "Execution"},
	itemProgram:   {id: "program", component: "path", category: "Events", element: "Program"},
	itemPartCount: {id: "partcount", component: "path", category: "Events", element: "PartCount"},
	itemSpindle:   {id: "spindle", component: "spindle", category: "Samples", element: "RotaryVelocity", subType: "ACTUAL"},
	itemCondition: {id: "system", component: "controller", category: "Condition", element: "SYSTEM"},
}

// record is one observation in the agent's buffer. A Condition's value is its level
// and any message, as an Observation's is, e.g. "Fault: Spindle overload".
type record struct {
	seq   uint64
	item  int
	value string
	at    time.Time
}

// Agent serves SIM-MILL's observations over MTConnect's /current and /sample.
// It runs on simulated time: nothing happens until Step, and observations are
// stamped with the simulated clock, so tests can run hours of production instantly.
type Agent struct {
	mu       sync.Mutex
	instance uint64
	buf      []record // oldest first, at most BufferSize
	next     uint64   // the sequence the next observation gets
	latest   []record // the newest record of each data item, for /current
	now      time.Time
	mill     mill
}

// NewAgent starts an agent whose clock reads start. Its instance ID comes from
// start, so an agent started later is a new instance, as after a restart.
func NewAgent(start time.Time, seed uint64) *Agent {
	a := &Agent{instance: uint64(start.UnixMilli()), next: 1, latest: make([]record, len(dataItems)), now: start}
	a.mill = newMill(seed, a.publish)
	a.mill.begin(start)
	return a
}

// Step advances simulated time by dt, publishing everything that happens in it.
func (a *Agent) Step(dt time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.now = a.now.Add(dt)
	a.mill.runUntil(a.now)
}

// SetScenario switches SIM-MILL to s from its next part on.
func (a *Agent) SetScenario(s Scenario) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mill.switchTo(s)
}

// Scenario is the Scenario SIM-MILL is acting out.
func (a *Agent) Scenario() Scenario {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mill.scenario
}

// publish adds an observation to the buffer, unless the data item already has that value.
func (a *Agent) publish(item int, value string, at time.Time) {
	if l := a.latest[item]; l.seq != 0 && l.value == value {
		return
	}
	r := record{seq: a.next, item: item, value: value, at: at}
	a.next++
	a.latest[item] = r
	a.buf = append(a.buf, r)
	if len(a.buf) > BufferSize {
		a.buf = a.buf[1:]
	}
}

func (a *Agent) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/scenario" {
		a.serveScenario(w, r)
		return
	}
	status, doc := a.answer(r)
	if doc == nil {
		http.NotFound(w, r)
		return
	}
	// written without the lock, so a slow client can't stall the clock or other clients
	writeXML(w, status, doc)
}

// scenarioNames lists every Scenario for an error message: "normal, tool-wear, ...".
var scenarioNames = strings.Trim(strings.ReplaceAll(fmt.Sprint(Scenarios), " ", ", "), "[]")

// serveScenario reads the Scenario (GET) or switches it (POST ?name=), on the
// simulator itself and never from the board (ADR 0003).
func (a *Agent) serveScenario(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet:
	case r.Method != http.MethodPost:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "GET reads the Scenario, POST ?name= switches it", http.StatusMethodNotAllowed)
		return
	case r.Header.Get("Origin") != "":
		// a browser sends Origin with every POST, so no web page open on the laptop can command the machine
		http.Error(w, "Scenarios are switched with scripts/scenario, not from a web page", http.StatusForbidden)
		return
	default:
		s := Scenario(r.URL.Query().Get("name"))
		if !slices.Contains(Scenarios, s) {
			http.Error(w, fmt.Sprintf("unknown Scenario %q: want one of %s", s, scenarioNames), http.StatusBadRequest)
			return
		}
		a.SetScenario(s)
		log.Printf("simulator: Scenario %s from the next part", s)
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintln(w, a.Scenario())
}

// answer is the HTTP status and MTConnect document for r, or nil for a path an agent doesn't serve.
func (a *Agent) answer(r *http.Request) (int, any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	first := a.buf[0].seq
	switch r.URL.Path {
	case "/current":
		return http.StatusOK, a.document(a.latest, first, a.next)
	case "/sample":
		from, err := first, error(nil) // no from: the oldest observation still in the buffer
		if f := r.URL.Query().Get("from"); f != "" {
			from, err = strconv.ParseUint(f, 10, 64)
		}
		if err != nil || from < first || from > a.next {
			return outOfRange(fmt.Sprintf("'from' must be between %d and %d", first, a.next))
		}
		count := countLimit
		if c := r.URL.Query().Get("count"); c != "" {
			if count, err = strconv.Atoi(c); err != nil || count < 1 || count > countLimit {
				return outOfRange(fmt.Sprintf("'count' must be between 1 and %d", countLimit))
			}
		}
		i := int(from - first)
		recs := a.buf[i:min(i+count, len(a.buf))]
		next := from // nothing new yet: from is the agent's next sequence
		if len(recs) > 0 {
			next = recs[len(recs)-1].seq + 1
		}
		return http.StatusOK, a.document(recs, first, next)
	}
	return 0, nil
}

// document is an MTConnectStreams document holding recs, telling the client to
// read on from next. It copies what it needs, so it can be written after the lock is released.
func (a *Agent) document(recs []record, first, next uint64) streams {
	doc := streams{
		Header: header{CreationTime: a.now.UTC().Format(time.RFC3339), Sender: "sim", InstanceID: a.instance,
			BufferSize: BufferSize, FirstSequence: first, LastSequence: a.next - 1, NextSequence: next},
		Device: device{Name: Machine, UUID: "sim-mill"},
	}
	components := map[string]int{} // index into doc.Device.Components
	for _, r := range recs {
		d := dataItems[r.item]
		i, ok := components[d.component]
		if !ok {
			i = len(doc.Device.Components)
			doc.Device.Components = append(doc.Device.Components, component{Name: d.component})
			components[d.component] = i
		}
		c := &doc.Device.Components[i]
		e := element{XMLName: xml.Name{Local: d.element}, DataItemID: d.id, Sequence: r.seq,
			Timestamp: r.at.UTC().Format(time.RFC3339Nano), SubType: d.subType, Value: r.value}
		var list **elements
		switch d.category {
		case "Samples":
			list = &c.Samples
		case "Events":
			list = &c.Events
		case "Condition":
			list = &c.Condition
			level, msg, _ := strings.Cut(r.value, ": ")
			e.XMLName.Local, e.Type, e.Value = level, d.element, msg // a Condition is named by its level, its message is its text
		}
		if *list == nil {
			*list = &elements{}
		}
		(*list).Items = append((*list).Items, e)
	}
	return doc
}

func outOfRange(text string) (int, any) {
	return http.StatusBadRequest, errorDoc{Error: agentError{Code: "OUT_OF_RANGE", Text: text}}
}

func writeXML(w http.ResponseWriter, status int, v any) {
	body, err := xml.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(status)
	if _, err := w.Write(append([]byte(xml.Header), body...)); err != nil {
		log.Printf("write mtconnect: %v", err)
	}
}

type streams struct {
	XMLName xml.Name `xml:"MTConnectStreams"`
	Header  header   `xml:"Header"`
	Device  device   `xml:"Streams>DeviceStream"`
}

type header struct {
	CreationTime  string `xml:"creationTime,attr"`
	Sender        string `xml:"sender,attr"`
	InstanceID    uint64 `xml:"instanceId,attr"`
	BufferSize    int    `xml:"bufferSize,attr"`
	FirstSequence uint64 `xml:"firstSequence,attr"`
	LastSequence  uint64 `xml:"lastSequence,attr"`
	NextSequence  uint64 `xml:"nextSequence,attr"`
}

// device is the XML DeviceStream holding the Machine's observations.
type device struct {
	Name       string      `xml:"name,attr"`
	UUID       string      `xml:"uuid,attr"`
	Components []component `xml:"ComponentStream"`
}

type component struct {
	Name      string    `xml:"name,attr"`
	Samples   *elements `xml:"Samples"`
	Events    *elements `xml:"Events"`
	Condition *elements `xml:"Condition"`
}

type elements struct {
	Items []element // each named by its XMLName
}

// element is one observation; its XML name is the data item's type, or a Condition's level.
type element struct {
	XMLName    xml.Name
	DataItemID string `xml:"dataItemId,attr"`
	Sequence   uint64 `xml:"sequence,attr"`
	Timestamp  string `xml:"timestamp,attr"`
	SubType    string `xml:"subType,attr,omitempty"`
	Type       string `xml:"type,attr,omitempty"`
	Value      string `xml:",chardata"`
}

type errorDoc struct {
	XMLName xml.Name   `xml:"MTConnectError"`
	Error   agentError `xml:"Errors>Error"`
}

type agentError struct {
	Code string `xml:"errorCode,attr"`
	Text string `xml:",chardata"`
}
