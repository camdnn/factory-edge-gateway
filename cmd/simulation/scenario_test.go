package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/sim"
)

// A board whose SIM-MILL BRACKET is still Learning and HOUSING has its Baseline.
const learningBoard = `{"cycles":[
	{"machine":"OKUMA","program":"TRAN","learning":3,"learn_from":10,"recent":[]},
	{"machine":"SIM-MILL","program":"BRACKET","learning":4,"learn_from":10,"recent":[]},
	{"machine":"SIM-MILL","program":"HOUSING","learning":10,"learn_from":10,"baseline":45.1,"recent":[]}]}`

// script is one run of scripts/scenario against a.
type script struct {
	agent   *sim.Agent
	board   string // the board API's address; "" for no consumer answering
	running string // the services docker compose reports running, one per line
}

// run runs scripts/scenario with args, a fake docker on PATH, and returns its
// exit code, its output and the docker commands it ran.
func (s script) run(t *testing.T, args ...string) (int, string, []string) {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "docker.log")
	fake := "#!/bin/sh\necho \"$*\" >> \"$DOCKER_LOG\"\ncase \"$*\" in *' ps '*) printf '%s' \"$RUNNING\" ;; esac\n"
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	simAddr := closedAddr(t)
	if s.agent != nil {
		srv := httptest.NewServer(s.agent)
		t.Cleanup(srv.Close)
		simAddr = srv.Listener.Addr().String()
	}
	board := s.board
	if board == "" {
		board = closedAddr(t)
	}

	cmd := exec.Command("../../scripts/scenario", args...)
	cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "DOCKER_LOG="+log, "RUNNING="+s.running,
		"SIM="+simAddr, "BOARD="+board, "SIM_WAIT=1")
	out, err := cmd.CombinedOutput()
	code := 0
	if e, ok := err.(*exec.ExitError); ok {
		code = e.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	ran, _ := os.ReadFile(log)
	return code, string(out), strings.Fields(strings.ReplaceAll(string(ran), " ", "_"))
}

// closedAddr is an address nothing answers on.
func closedAddr(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func serveBoard(t *testing.T, body string) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/board" {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

var simStart = time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)

func TestScriptReportsOnly(t *testing.T) {
	a := sim.NewAgent(simStart, 1)
	a.SetScenario(sim.ToolWear)
	code, out, ran := script{agent: a}.run(t)
	if code != 0 || out != "SIM-MILL: tool-wear\n" || len(ran) != 0 {
		t.Fatalf("exit %d, output %q, docker %q; want 0, the Scenario and no docker", code, out, ran)
	}

	// no simulator: it says so and still starts nothing
	code, out, ran = script{}.run(t)
	if code != 1 || !strings.Contains(out, "no simulator answering") || len(ran) != 0 {
		t.Fatalf("exit %d, output %q, docker %q; want 1, no simulator and no docker", code, out, ran)
	}
}

func TestScriptSwitchesAndWarnsWhileLearning(t *testing.T) {
	a := sim.NewAgent(simStart, 1)
	code, out, ran := script{agent: a, board: serveBoard(t, learningBoard), running: "kafka\nedge\nsim\nsim-edge\n"}.run(t, "alarm")
	if code != 0 || a.Scenario() != sim.Alarm {
		t.Fatalf("exit %d, Scenario %q, output %q; want 0 and alarm", code, a.Scenario(), out)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "SIM-MILL: alarm.") ||
		lines[1] != "warning: SIM-MILL is still Learning BRACKET (4/10): its Cycles read Learning, not Slow or Normal, until it has a Baseline" {
		t.Fatalf("output:\n%s\nwant the Scenario line and a warning naming BRACKET only", out)
	}
	for _, c := range ran {
		if strings.Contains(c, "_up_") {
			t.Fatalf("docker %q with the sim profile already running", ran)
		}
	}

	// a Program with no Cycles yet has no row on the board, and is Learning all the same
	_, out, _ = script{agent: a, board: serveBoard(t, `{"cycles":[{"machine":"SIM-MILL","program":"BRACKET","learning":10,"learn_from":10,"baseline":20.1,"recent":[]}]}`),
		running: "sim\nsim-edge\n"}.run(t, "feed-interruption")
	if !strings.Contains(out, "warning: SIM-MILL is still Learning HOUSING (no Cycles yet):") {
		t.Fatalf("output %q, want a warning naming HOUSING", out)
	}

	// Normal is no trouble, so Learning is nothing to warn about
	code, out, _ = script{agent: a, board: serveBoard(t, learningBoard), running: "sim\nsim-edge\n"}.run(t, "normal")
	if code != 0 || strings.Contains(out, "warning") || a.Scenario() != sim.Normal {
		t.Fatalf("exit %d, Scenario %q, output %q; want 0, normal and no warning", code, a.Scenario(), out)
	}
}

func TestScriptStartsTheSimProfile(t *testing.T) {
	a := sim.NewAgent(simStart, 1)
	code, out, ran := script{agent: a, running: "kafka\nedge\n"}.run(t, "tool-wear")
	if code != 0 || a.Scenario() != sim.ToolWear {
		t.Fatalf("exit %d, Scenario %q, output %q; want 0 and tool-wear", code, a.Scenario(), out)
	}
	if len(ran) != 2 || !strings.HasSuffix(ran[1], "--profile_sim_up_-d_--build") {
		t.Fatalf("docker %q, want ps then up with the sim profile", ran)
	}
	if !strings.Contains(out, "couldn't check whether SIM-MILL is still Learning: no consumer answering at") {
		t.Fatalf("output %q, want it to say it couldn't check Learning", out)
	}
}

func TestScriptUsage(t *testing.T) {
	code, out, ran := script{agent: sim.NewAgent(simStart, 1)}.run(t, "meltdown")
	if code != 2 || !strings.HasPrefix(out, "usage: scripts/scenario") || len(ran) != 0 {
		t.Fatalf("exit %d, output %q, docker %q; want 2, usage and no docker", code, out, ran)
	}
}
