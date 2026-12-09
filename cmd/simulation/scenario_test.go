package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
	agent    *sim.Agent
	board    string // the board API's address; "" for no consumer answering
	running  string // the services docker compose reports running, one per line
	pi       string // the stack's ssh host, as PI; "" for the stack on this machine
	noTunnel bool   // the tunnel can't open
}

// run runs scripts/scenario with args, a fake docker and a fake ssh on PATH, and
// returns its exit code, its output and the docker and ssh commands it ran, in order.
// The fake ssh opens no tunnel: SIM points at the fake simulator itself.
func (s script) run(t *testing.T, args ...string) (int, string, []string) {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "commands.log")
	fakes := map[string]string{
		"docker": "#!/bin/sh\necho \"docker host=$DOCKER_HOST $*\" >> \"$CMD_LOG\"\ncase \"$*\" in *' ps '*) printf '%s' \"$RUNNING\" ;; esac\n",
		"ssh":    "#!/bin/sh\necho \"ssh $*\" >> \"$CMD_LOG\"\ncase \"$*\" in *' -L '*) exit \"$SSH_EXIT\" ;; esac\n",
	}
	for name, fake := range fakes {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(fake), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	sshExit := "0"
	if s.noTunnel {
		sshExit = "255"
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
	cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "CMD_LOG="+log, "RUNNING="+s.running,
		"SIM="+simAddr, "BOARD="+board, "SIM_WAIT=1", "PI="+s.pi, "SSH_EXIT="+sshExit)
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
	if !strings.Contains(out, "starting the sim profile on this machine (PI isn't set)...") {
		t.Fatalf("output %q, want it to say it starts the sim profile on this machine", out)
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

// tunnel matches an ssh command forwarding a laptop address to the simulator's port on the Pi's 127.0.0.1.
var forward = regexp.MustCompile(`_-L_127\.0\.0\.1:\d+:127\.0\.0\.1:8080_`)

func TestScriptSwitchesOnThePi(t *testing.T) {
	a := sim.NewAgent(simStart, 1)
	code, out, ran := script{agent: a, board: serveBoard(t, learningBoard), running: "kafka\nedge\n", pi: "me@pi"}.run(t, "tool-wear")
	if code != 0 || a.Scenario() != sim.ToolWear || !strings.Contains(out, "warning: SIM-MILL is still Learning BRACKET (4/10)") {
		t.Fatalf("exit %d, Scenario %q, output %q; want 0, tool-wear and a Learning warning", code, a.Scenario(), out)
	}
	if !strings.Contains(out, "starting sim and sim-edge on me@pi...") {
		t.Fatalf("output %q, want it to say it starts sim and sim-edge on the Pi", out)
	}
	if len(ran) != 4 ||
		!strings.HasPrefix(ran[0], "docker_host=ssh://me@pi_compose_") || !strings.HasSuffix(ran[0], "_ps_--status_running_--services") ||
		!strings.HasPrefix(ran[1], "docker_host=ssh://me@pi_compose_") || !strings.HasSuffix(ran[1], "_up_-d_--build_--no-deps_sim_sim-edge") ||
		!strings.HasPrefix(ran[2], "ssh_-fN_") || !forward.MatchString(ran[2]) || !strings.HasSuffix(ran[2], "_me@pi") ||
		!strings.Contains(ran[3], "_-O_exit_") || !strings.HasSuffix(ran[3], "_me@pi") {
		t.Fatalf("commands %q; want ps and up of sim and sim-edge only on the Pi's Docker, then the tunnel opened and closed", ran)
	}
}

func TestScriptNeedsKafkaOnThePi(t *testing.T) {
	a := sim.NewAgent(simStart, 1)
	code, out, ran := script{agent: a, running: "sim\nsim-edge\n", pi: "pi"}.run(t, "alarm")
	if code != 1 || a.Scenario() != sim.Normal || !strings.Contains(out, "Kafka isn't running on pi") {
		t.Fatalf("exit %d, Scenario %q, output %q; want 1, still normal and Kafka not running", code, a.Scenario(), out)
	}
	if len(ran) != 1 || !strings.HasSuffix(ran[0], "_ps_--status_running_--services") {
		t.Fatalf("commands %q, want ps only", ran)
	}
}

func TestScriptReportsFromThePi(t *testing.T) {
	a := sim.NewAgent(simStart, 1)
	a.SetScenario(sim.Alarm)
	code, out, ran := script{agent: a, pi: "pi"}.run(t)
	if code != 0 || out != "SIM-MILL: alarm\n" {
		t.Fatalf("exit %d, output %q; want 0 and the Scenario", code, out)
	}
	if len(ran) != 2 || !forward.MatchString(ran[0]) || !strings.Contains(ran[1], "_-O_exit_") {
		t.Fatalf("commands %q, want the tunnel opened and closed and no docker", ran)
	}

	// no simulator answering through the tunnel: it fails, and still closes the tunnel
	code, _, ran = script{pi: "pi"}.run(t)
	if code != 1 || len(ran) != 2 || !strings.Contains(ran[1], "_-O_exit_") {
		t.Fatalf("exit %d, commands %q; want 1 and the tunnel opened and closed", code, ran)
	}
}

func TestScriptTunnelFails(t *testing.T) {
	a := sim.NewAgent(simStart, 1)
	code, out, ran := script{agent: a, running: "kafka\nedge\nsim\nsim-edge\n", pi: "pi", noTunnel: true}.run(t, "alarm")
	if code != 1 || a.Scenario() != sim.Normal || !strings.Contains(out, "try SIM=127.0.0.1:18080") {
		t.Fatalf("exit %d, Scenario %q, output %q; want 1, still normal and another SIM suggested", code, a.Scenario(), out)
	}
	for _, c := range ran {
		if strings.Contains(c, "_up_") || strings.Contains(c, "_-O_exit_") {
			t.Fatalf("commands %q, want nothing started and no tunnel to close", ran)
		}
	}
}
