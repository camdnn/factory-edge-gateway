package main

import (
	"context"
	"log"
	"math"
	"slices"
	"time"

	"github.com/camdnn/factory-edge-gateway/internal/mtconnect"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	retention   = 7 * 24 * time.Hour // observations older than this are deleted
	statusEvery = 2 * time.Second    // how often machine status changes are checked
	pruneEvery  = time.Hour
	cycleReads  = 10000 // observations worked through per tick when finding Cycles
)

// housekeep finds new Cycles, records machine status changes (including machines
// going quiet, which no incoming record would reveal) and deletes observations past
// retention. continuous names the machines with continuous cycle timing.
func housekeep(ctx context.Context, store *Store, state *pipelineState, pinger *kgo.Client, continuous map[string]bool) {
	statusTick, pruneTick := time.NewTicker(statusEvery), time.NewTicker(pruneEvery)
	defer statusTick.Stop()
	defer pruneTick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-statusTick.C:
			// Cycles come only from stored observations, so this goes on while the pipeline is silent
			if err := findNewCycles(store, continuous, cycleReads); err != nil {
				log.Printf("find cycles: %v", err)
			}
			// while the pipeline itself is silent every machine would look Offline;
			// that is a pipeline outage, not machine history
			if !state.flowing(now) {
				pingCtx, cancel := context.WithTimeout(ctx, statusEvery/2)
				err := pinger.Ping(pingCtx)
				cancel()
				msg := ""
				if err != nil {
					msg = err.Error()
				}
				state.kafkaErr.Store(msg)
				continue
			}
			state.kafkaErr.Store("")
			latest, err := store.Latest()
			var receivedAt map[string]time.Time
			if err == nil {
				receivedAt, err = store.ReceivedAt()
			}
			if err == nil {
				// only the statuses are recorded, so no "since" history is needed
				err = store.RecordStatuses(machineStatuses(latest, nil, receivedAt, now), now)
			}
			if err != nil {
				log.Printf("record statuses: %v", err)
			}
		case now := <-pruneTick.C:
			n, err := store.Prune(now.Add(-retention))
			if err != nil {
				log.Printf("prune: %v", err)
			} else if n > 0 {
				log.Printf("pruned %d observations older than %s", n, retention)
			}
		}
	}
}

// findNewCycles finds Cycles in up to limit stored observations past each
// machine's progress and stores them with the progress, in one go. First it
// corrects each machine for Gaps stored after it had worked past them (ADR 0006).
func findNewCycles(store *Store, continuous map[string]bool, limit int) error {
	progress, err := store.CycleProgress()
	if err != nil {
		return err
	}
	latest, err := store.Latest()
	if err != nil {
		return err
	}
	machines := map[string]bool{}
	for _, o := range latest {
		if o.Device != agentDevice {
			machines[o.Device] = true
		}
	}
	// Gaps are never deleted, so skip those every machine has already checked
	checked := int64(math.MaxInt64)
	for m := range machines {
		checked = min(checked, progress[m].GapsSeen)
	}
	stored, err := store.GapsSince(checked)
	if err != nil {
		return err
	}
	var newest int64
	for _, g := range stored {
		newest = max(newest, g.Row)
	}

	var late []LateGap
	saved := map[string]CycleProgress{}
	for m := range machines {
		p := progress[m]
		if p.GapsSeen >= newest {
			continue
		}
		for _, g := range stored {
			if g.Row <= p.GapsSeen {
				continue
			}
			parts, isLate, err := store.Late(m, g.Gap, p.After)
			if err != nil {
				return err
			}
			if !isLate {
				continue // between places it when housekeeping gets there
			}
			late = append(late, LateGap{Machine: m, Parts: parts})
			if !p.Last.IsZero() && !slices.ContainsFunc(parts, p.Last.Equal) {
				p.Last = time.Time{} // still timing from a part before the Gap: start a new batch
			}
		}
		p.GapsSeen = newest
		progress[m], saved[m] = p, p
	}

	learning, err := store.Learning()
	if err != nil {
		return err
	}
	learnt := map[string]Learning{} // each machine's Learning once worked through
	for m := range machines {
		l := learning[m].clone()
		for _, g := range late {
			if g.Machine == m {
				l.forget(g.Parts) // its Cycle spanning the Gap is deleted below
			}
		}
		l.learnAll() // Cycles stored before Baselines were learned
		learnt[m] = l
		p := progress[m]
		p.Learning = l
		progress[m] = p
	}

	// start from the machine furthest behind; one never worked on starts from the beginning
	from := int64(math.MaxInt64)
	for m := range machines {
		from = min(from, progress[m].After)
	}
	arrivals, err := store.CycleObservations(from, limit)
	if err != nil {
		return err
	}
	var cycles []Cycle
	if len(arrivals) > 0 {
		// between places only Gaps in a progress or observation instance; a machine can move instance part way (#16)
		var instances []uint64
		add := func(i uint64) {
			if !slices.Contains(instances, i) {
				instances = append(instances, i)
			}
		}
		for _, p := range progress {
			if p.Instance != 0 { // never worked on: no Gap comes after its progress
				add(p.Instance)
			}
		}
		byMachine := map[string][]mtconnect.Observation{}
		for _, a := range arrivals {
			if machines[a.Device] && a.Row > progress[a.Device].After {
				byMachine[a.Device] = append(byMachine[a.Device], a.Observation)
				add(a.InstanceID)
			}
		}
		// Gaps before a machine's progress are read too: between passes over them
		gaps, err := store.GapsIn(instances)
		if err != nil {
			return err
		}
		end := arrivals[len(arrivals)-1].Row
		for m := range machines {
			if progress[m].After >= end {
				continue
			}
			found, p := findCycles(byMachine[m], gaps, progress[m], continuous[m])
			p.After = end
			cycles = append(cycles, found...)
			saved[m], learnt[m] = p, p.Learning
		}
	}
	var baselines []Baseline
	for m, l := range learnt {
		baselines = append(baselines, l.newSince(learning[m])...)
	}
	if len(saved) == 0 && len(baselines) == 0 {
		return nil
	}
	return store.SaveCycles(late, cycles, saved, baselines)
}
