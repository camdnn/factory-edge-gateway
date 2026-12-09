// Command simulation is an MTConnect agent for one simulated machine, SIM-MILL
// (ADR 0003). Read it as any agent: /current and /sample?from=&count=.
package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/sim"
)

// tick is how often the simulated clock catches up with the real one.
const tick = 100 * time.Millisecond

func main() {
	addr := flag.String("addr", ":8080", "address to serve MTConnect on")
	seed := flag.Uint64("seed", uint64(time.Now().UnixNano()), "seed for the jitter in part times")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("simulator: MTConnect agent for %s on http://%s/current (seed %d)", sim.Machine, ln.Addr(), *seed)
	log.Fatal(serve(ln, *seed))
}

// serve runs a new agent on ln, its simulated clock following the real one.
func serve(ln net.Listener, seed uint64) error {
	last := time.Now()
	a := sim.NewAgent(last, seed)
	go func() {
		for now := range time.Tick(tick) {
			a.Step(now.Sub(last))
			last = now
		}
	}()
	srv := &http.Server{Handler: a, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
	return srv.Serve(ln)
}
