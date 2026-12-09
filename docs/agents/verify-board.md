# Verifying the pipeline end to end

Unit tests cover the pure parts (machine status, Pipeline verdict, cursor choice, gap rules). The wiring (Kafka reads, HTTP, Docker volumes) is verified against the local stack with the steps below.

## Start the local stack

```sh
docker compose -f deploy/pi/docker-compose.yml up -d --build   # Kafka + edge, reading demo.mtconnect.org
```

`--build` rebuilds the edge from the working tree, so restart it this way after changing `cmd/edge`. The compose project is `pi`, which names the containers `pi-kafka-1` and `pi-edge-1` and the edge's volume `pi_edge-state`.

## Consumer and status board changes

Run `scripts/board-diff.sh [base-ref]`. Its header says what it compares and what its exit codes mean.

- **Refactor**: expect `boards match`.
- **Intended board change**: expect a diff that shows exactly that change and nothing else. For example, adding a field to machine rows adds `machines.[].<field>` to `shape` and nothing else.

## Edge cursor recovery

> **Unverified:** these cases follow the spec and `cmd/edge`, but nobody has run them from this doc yet. Fix this doc if a case behaves differently.

The edge logs how it started on its `edge: ... resuming at` line: `from cursor file ...`, `(recovered from Kafka: no cursor file)` or `(first run: no cursor file and <topic> is empty)`. A Gap logs a `GAP: <reason>; ...` line.

A restarted container keeps its old logs, so read only the newest start:

```sh
docker logs --since "$started" pi-edge-1 2>&1 | grep -E "edge:|GAP"   # started=$(date -u +%Y-%m-%dT%H:%M:%SZ) just before starting the edge
```

The cursor lives in `pi_edge-state` at `/var/lib/edge/cursor.json` as `{"instance_id":…,"next":…}`. The edge image is distroless, so read and write it through a throwaway container: `docker run --rm -v pi_edge-state:/s alpine cat /s/cursor.json`.

| Case | Setup, with the stack running | Expect |
| --- | --- | --- |
| Lost cursor | `docker compose -f deploy/pi/docker-compose.yml rm -sf edge`, then `docker volume rm pi_edge-state`, then `up -d edge` | `recovered from Kafka`, no `GAP` |
| Cursor past the agent's buffer | Read `firstSequence` from the agent's `/current` header. Stop the edge, rewrite `cursor.json` with the same `instance_id` and `next` below `firstSequence` (`docker run --rm -v pi_edge-state:/s alpine sh -c 'echo "{\"instance_id\":<id>,\"next\":<n>}" > /s/cursor.json'`), then start the edge | `GAP: fell behind the agent's buffer`, or `GAP: agent restarted` if the agent restarted meanwhile |
| First run | Remove the edge and its volume as in the first case, delete the topic (`docker exec pi-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic mtconnect.observations`), then start the edge | `first run`, no `GAP` |

The last two cases change local data: a Gap event lands on `pipeline.gaps`, and the first-run case erases the topic.

## Simulator

The `sim` profile adds two services to the stack: `sim`, the simulator serving `SIM-MILL` (ADR 0003) on `127.0.0.1:8080` only, and `sim-edge`, a second edge reading it. `sim-edge` keeps its cursor in its own volume `pi_sim-edge-state` and writes to its own topic `sim.observations`, so neither edge can recover the other's cursor from Kafka. Both edges write Gaps to `pipeline.gaps`. The consumer reads `mtconnect.observations` and `sim.observations` by default (`-topic` takes a comma-separated list).

```sh
docker compose -f deploy/pi/docker-compose.yml --profile sim up -d --build   # adds pi-sim-1 and pi-sim-edge-1
```

Every `docker compose` command that touches `sim` or `sim-edge` needs `--profile sim`. Read the newest start of `sim-edge` as in "Edge cursor recovery" above, with `pi-sim-edge-1` in place of `pi-edge-1`.

| Case | Setup | Expect |
| --- | --- | --- |
| Opt-in | `docker compose -f deploy/pi/docker-compose.yml config --services`, then the same with `--profile sim` | `kafka` and `edge` only; with the profile also `sim` and `sim-edge` |
| Localhost only | `docker ps --format '{{.Names}} {{.Ports}}'` | `pi-sim-1 127.0.0.1:8080->8080/tcp`; `curl -s localhost:8080/current` answers on the laptop |
| Through the pipeline | Run the consumer as the README does and open the board | A `SIM-MILL` machine row with its Machine status. After a few 20 s parts, a `SIM-MILL` row in the Cycle monitor reading Learning (n/10) |
| Lost cursor | `docker compose -f deploy/pi/docker-compose.yml --profile sim rm -sf sim-edge`, then `docker volume rm pi_sim-edge-state`, then `up -d sim-edge` with the profile | `recovered from Kafka`, with the `instanceId` from `curl -s localhost:8080/current`, never the demo agent's; no `GAP` |
| Simulator restart | `docker compose -f deploy/pi/docker-compose.yml --profile sim restart sim` | A `read agent: ... connection refused` line or two, then `GAP: agent restarted`. The board shows the Gap and the Pipeline verdict is Degraded for a while |

Checked on 2026-12-08 against a fresh consumer database: every case above. `SIM-MILL` showed OK beside `OKUMA` and `Mazak`, and its first two BRACKET Cycles took 19 to 20 s.

### Scenarios

`scripts/scenario <normal|tool-wear|feed-interruption|alarm>` switches `SIM-MILL`'s Scenario through the simulator's `/scenario` endpoint (`curl -s localhost:8080/scenario` reads it), starting the `sim` profile first if `sim` or `sim-edge` isn't running, and prints what to watch for. A switch takes effect from the next part, and Feed interruption and Alarm skip a batch's first part, which has no Cycle. With no argument it only reports the current Scenario. `cmd/consumer/scenario_test.go` runs each Scenario through the real MTConnect client and Cycle finding; these steps check the board.

Run the consumer as the README does and start with the warm-up:

1. `scripts/scenario normal`, then wait about 15 minutes, until both `SIM-MILL` rows in the Cycle monitor have a Baseline (BRACKET about 20 s, HOUSING about 45 s). Picking a fault Scenario sooner prints `warning: SIM-MILL is still Learning ...`, and the board shows the trouble as Learning Cycles instead of Slow ones.
2. `scripts/scenario feed-interruption`: one BRACKET or HOUSING Cycle at about twice its Baseline, Slow (yellow), then Normal again. No Drifting badge. `scripts/scenario` reports `normal` again once that part is done.
3. `scripts/scenario alarm`: within a part, `SIM-MILL`'s machine row turns Alarm (Spindle overload) for 30 s with Run state STOPPED and spindle 0, then OK; that Cycle reads Interrupted (red), at about its Baseline plus 30 s. Then `normal` again.
4. `scripts/scenario tool-wear`: each Cycle about 4% longer than the one before, Slow from about the 4th, the Program Drifting from about the 6th, then every Cycle of both Programs holding at about +40%, Slow.
5. `scripts/scenario normal` (a tool change): Cycles back to Normal from the next part, the Baselines unchanged. Drifting clears once the median of the last 5 Cycles is back within 10%.

Checked on 2026-12-08 with the stack down: `scripts/scenario` with no argument said no simulator was answering and started nothing; `scripts/scenario alarm` started the `sim` profile and switched. Step 3 on the board: Alarm (Spindle overload) for about 30 s, a 49 s Interrupted BRACKET Cycle among 20 s Normal ones, then `normal` again. Steps 2, 4 and 5 were checked later the same day through `/api/board`, with Baselines BRACKET 20.0 s and HOUSING 44.5 s. Step 2: one 40 s BRACKET Cycle read Slow, then Normal again, and Drifting never came on. Step 4: BRACKET's Cycles ran 20.2, 21.0, 21.8, 21.8, 22.6 and 23 s, and the 5th was the first Slow one (jitter can push the first Slow Cycle a part later). The batch then moved to HOUSING, which was Drifting by its 5th worn Cycle (55 to 62 s) and stayed Drifting at about +40% (62 to 64 s). BRACKET was Drifting at its first Cycle of the next batch (27 s). Step 5: BRACKET's Drifting cleared after 3 Normal Cycles and HOUSING's after 3 of its next batch, and the Baselines did not change.

### Scenarios with the stack on the Pi

With `PI=<host>` (any `ssh` destination), `scripts/scenario` runs on the laptop: compose runs there with `DOCKER_HOST=ssh://$PI`, so it asks and builds on the Pi's Docker (the build context is the laptop's working tree), and the simulator is reached through an `ssh` tunnel from `$SIM` (default `127.0.0.1:8080`) to the Pi's `127.0.0.1:8080`, closed on exit. It only ever starts `sim` and `sim-edge` (`up -d --build --no-deps sim sim-edge`): compose fills in `PI_TAILSCALE_IP` and `PI_TAILNET_NAME` on the laptop, so recreating `kafka` from there would bind it to the Pi's 127.0.0.1 and cut the consumer off. The Learning check still reads the laptop's consumer at `$BOARD`.

Start the stack on the Pi. The Pi needs no checkout: from the laptop, with the Pi's Tailscale values filled in here,

```sh
DOCKER_HOST=ssh://<host> PI_TAILNET_NAME=<pi-name>.<tailnet>.ts.net PI_TAILSCALE_IP=$(ssh <host> tailscale ip -4) \
  docker compose -f deploy/pi/docker-compose.yml --profile sim up -d --build
```

`ssh <host> docker ps` should show 4 containers, `pi-kafka-1` on `<tailscale-ip>:9092` and `pi-sim-1` on `127.0.0.1:8080`. Then run the consumer on the laptop with `-brokers <pi-name>.<tailnet>.ts.net:9092`, and stop any `sim` on the laptop: it holds the laptop's 8080.

| Case | Setup | Expect |
| --- | --- | --- |
| Switch | `PI=<host> scripts/scenario tool-wear` with `SIM-MILL` still Learning | `SIM-MILL: tool-wear. ...` and the Learning warning; `docker ps` on the laptop shows nothing new |
| Starts only the simulator | `ssh <host> docker rm -f pi-sim-1 pi-sim-edge-1`, then `PI=<host> scripts/scenario alarm` | `starting sim and sim-edge on <host>...`, then the switch. On the Pi, `docker ps` shows `pi-kafka-1` and `pi-edge-1` with their old uptimes and Kafka still on the Tailscale IP |
| No Kafka on the Pi | `ssh <host> docker stop pi-kafka-1`, then `PI=<host> scripts/scenario alarm` | `Kafka isn't running on <host> ...`, exit 1, nothing started. `ssh <host> docker start pi-kafka-1` afterwards |
| Report | `PI=<host> scripts/scenario` | `SIM-MILL: <scenario>`, nothing started |
| Port taken | Something listening on the laptop's 127.0.0.1:8080 (`python3 -m http.server 8080 --bind 127.0.0.1`; on macOS a server on all addresses doesn't block the tunnel), then `PI=<host> scripts/scenario` | `couldn't open an ssh tunnel ... try SIM=127.0.0.1:18080`, exit 1; with that `SIM` it works |
| Tunnel closed, port private | After any case, `pgrep -fl 'ssh -fN'` on the laptop; from the laptop, `curl -m 3 <pi-tailscale-ip>:8080/current` | No tunnel left; the curl can't connect |

Checked on 2026-12-09 on a Raspberry Pi 4 (64-bit Raspberry Pi OS) over Tailscale, with the consumer on a Mac: every case above. The first `--profile sim up -d --build` on the Pi brought up all 4 containers with Kafka on the Tailscale IP. Starting `sim` and `sim-edge` again left `pi-kafka-1` and `pi-edge-1` at their 23-minute uptimes; a rebuild on the Pi's CPU took about 3 minutes. The first switch printed no Learning warning because the consumer's database already had `SIM-MILL` Baselines from local runs; after `scripts/baseline-reset SIM-MILL BRACKET` it warned `BRACKET (0/10)`. With `PI` unset in one terminal, the script started the whole stack on the laptop instead, as it should: check `echo $PI` first.

## Cycles

Unit tests cover the Cycle rules (`cmd/consumer/cycles_test.go`) and housekeeping working through stored observations (`cmd/consumer/store_test.go`). These steps check the real feed, a restart and a rebuild. Run the consumer as the README does, with `-continuous-cycle-timing=OKUMA`, and read Cycles from the board or the database:

```sh
curl -s localhost:8090/api/board | jq -c '.cycles[] | {machine, program, learning, baseline, seconds: [.recent[].seconds | floor], health: [.recent[].health]}'
sqlite3 observations.db "SELECT count(*), sum(length(program||start||end||interrupted)) FROM cycles"   # a fingerprint of every Cycle
sqlite3 observations.db "SELECT machine, program, nanos/1e9, learned_at, learned_from FROM baselines"
```

| Case | Setup | Expect |
| --- | --- | --- |
| Live feed | Let the consumer run through at least one Okuma loop (about 25 minutes) | One row per Okuma Program, typically TRAN about 19 s, HOB about 3m25s, 4B about 9m49s and 1E about 10m56s; no Mazak rows |
| Restart | Take the fingerprint, stop the consumer, start it again, wait a few seconds | The same fingerprint, unless a part finished meanwhile |
| Rebuild | With the consumer running, `sqlite3 -cmd ".timeout 5000" observations.db "DELETE FROM cycles; DELETE FROM cycle_progress"`, wait a few seconds | The same fingerprint: housekeeping works through the stored observations again on its next tick. The Baselines are unchanged: a rebuild never learns them again |
| Baselines | A database whose Programs already have 10 non-Interrupted Cycles but no Baselines (one stored before Baselines existed) | Every such Program has a Baseline on the first tick, learned from 10 Cycles, close to its typical time above |

### Cycle monitor

The board's **Cycle monitor** section, below the machines table, draws the same `cycles` rows. On the live feed, look for:

- One row per Okuma Program, each showing the Program, its latest Cycle time against its Baseline (e.g. `10m 56s vs 10m 55s`, just `19s` while Learning), the latest Cycle's health and its last 10 Cycles as bars, oldest on the left, scaled to the row's longest Cycle.
- One `Mazak` row reading "No cycles yet.": its part count never increases.
- "Learning (n/10)" and grey bars while a Program has no Baseline. Once it has one, the latest Cycle reads Normal, Slow or Fast, and bars are green for Normal, yellow for Slow and Fast and red for Interrupted. The Cycles a Baseline was learned from stay grey. On the live Okuma feed every Program has its Baseline within a few hours, and nearly every Cycle is Normal.
- A yellow **Drifting** badge beside the Program when its recent Cycles keep running long (see `GLOSSARY.md`). The live Okuma feed runs steady, so expect none there; `cmd/consumer/cycles_test.go` covers when it starts, stays and clears.
- No buttons, links or other controls: the board is read-only.
- Machine names read as the agents report them, so `SIM-MILL` sits apart from `OKUMA` and `Mazak`.

### Baseline reset

`scripts/baseline-reset <machine> <program>` calls `POST /api/baselines/reset?machine=<m>&program=<p>` on the consumer (at `$BOARD`, default `127.0.0.1:8090`), which clears that Baseline and keeps every Cycle. It prints `reset: ...` and exits 0, or `not reset (404): no Cycles or Baseline of <p> on <m>` and exits 1 for a machine and Program with neither. The endpoint refuses (403) any request with an `Origin` header, which every browser POST carries, so no web page open on the laptop can reset a Baseline. With the consumer running on the live feed and every Okuma Program learned:

1. `scripts/baseline-reset OKUMA TRAN` prints `reset: TRAN on OKUMA is Learning (0/10) ...`; `scripts/baseline-reset OKUMA NOPE` prints `not reset (404)`.
2. The board's TRAN row reads "Learning (0/10)" with grey bars at once, and its past Cycles are still there. The other Programs keep their Baselines, and `sqlite3 observations.db "SELECT * FROM baseline_resets"` shows when TRAN was reset (the end of its newest Cycle then).
3. The count goes up with each non-Interrupted TRAN Cycle, one per Okuma loop (about 25 minutes), and after 10 of them, about 4 hours later, TRAN has a new Baseline close to 19 s and its Cycles read Normal again.

Checked on 2026-12-08 against a scratch database: the script's reset and 404, the Baseline cleared, the Cycle kept and the board's row at Learning (0/10). Step 3 on the live feed has not been run yet; `TestFindNewCyclesLearnsAgainAfterReset` covers it.

A rebuild after a reset finds the Cycles before it with the 5 s floor, not a quarter of the Baseline that was cleared, so in the rare case of a part count increase between the two it can find one more Cycle than before.

A single Cycle much longer than the rest (such as an hours-long Cycle of the TRAN Program) flattens that row's other bars. That is the scaling working, not a bug.

A rebuild covers only observations still within the 7-day retention, so Cycles older than that are lost for good once cleared. A Gap starts a new batch (ADR 0004), so no Cycle is ever timed across one: a Cycle far longer than its Program's normal time is real, not a Gap. A Gap can reach the consumer in a later Kafka fetch than the observations after it, after housekeeping has worked past them. Housekeeping then deletes the one Cycle per machine that spans the Gap, and starts a new batch if a machine is still timing from a part before it (ADR 0006), so no rebuild is needed.

Checked on 2026-11-17 against a copy of the same database: all 4 Programs had a Baseline on the first tick (TRAN 18.9 s, HOB 3m25s, 4B 9m49s, 1E 10m56s), every recent Cycle Normal, and the same 206 Cycles and Baselines after a rebuild.

Checked on 2026-11-11 against a copy of a database holding observations from 2026-11-10 to 2026-11-11: 208 Okuma Cycles in 4 Programs, none Interrupted, and the same 208 after a restart and after a rebuild. Rebuilt on the same copy once a Gap started a new batch: 206 Cycles, the 7.9 h and 1.9 h Cycles across that day's two Gaps gone, every other Cycle within a second of its Program's normal time.
