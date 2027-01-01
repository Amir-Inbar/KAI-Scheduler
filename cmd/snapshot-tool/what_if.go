// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/common_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/pod_status"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/framework"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/plugins/snapshot"
)

const (
	evictAction    = "evict"
	bindAction     = "bind"
	pipelineAction = "pipeline"

	maxReplayTime = time.Minute
)

type decision struct {
	action string
	pod    string
}

type decisionDetails struct {
	queue string
	node  string
}

type replaySummary struct {
	runs         int
	decisionRuns map[decision]int
	details      map[decision]decisionDetails
	minEvicted   int
	maxEvicted   int
	longestCycle time.Duration
}

type podState struct {
	status pod_status.PodStatus
	node   string
}

func runWhatIf(original, changed *snapshot.Snapshot, changesFile string, runs int, out io.Writer) error {
	if runs < 1 {
		return errors.New("at least one run is needed")
	}
	if original.Config.NoActions() {
		return errors.New("the scheduler of the snapshot runs no actions, so it makes no decisions")
	}

	notes, err := applyChanges(changed, changesFile)
	if err != nil {
		return fmt.Errorf("failed to apply %s: %w", changesFile, err)
	}
	if original.Config.UsageDBConfig != nil {
		notes = append(notes,
			"Warning: a snapshot has no historical usage, so time-based fair share is not simulated")
	}

	without, err := replay(original, runs, maxReplayTime)
	if err != nil {
		return fmt.Errorf("failed to replay the snapshot: %w", err)
	}
	with, err := replay(changed, runs, maxReplayTime)
	if err != nil {
		return fmt.Errorf("failed to replay the changed snapshot: %w", err)
	}
	return writeReport(out, notes, without, with)
}

func replay(snap *snapshot.Snapshot, runs int, maxTime time.Duration) (*replaySummary, error) {
	summary := newReplaySummary()
	start := time.Now()
	for summary.runs == 0 || (summary.runs < runs && time.Since(start) < maxTime) {
		decisions, cycleTime, err := replayCycle(snap)
		if err != nil {
			return nil, err
		}
		summary.add(decisions, cycleTime)
	}
	return summary, nil
}

func replayCycle(snap *snapshot.Snapshot) (map[decision]decisionDetails, time.Duration, error) {
	schedulerCache, err := newSchedulerCache(snap)
	if err != nil {
		return nil, 0, err
	}
	stopCh := make(chan struct{})
	defer close(stopCh)
	schedulerCache.Run(stopCh)
	schedulerCache.WaitForCacheSync(stopCh)

	ssn, err := framework.OpenSession(schedulerCache, snap.Config, snap.SchedulerParams, "", &http.ServeMux{})
	if err != nil {
		return nil, 0, err
	}
	defer framework.CloseSession(ssn)

	initialStates := podStates(ssn)
	start := time.Now()
	runActions(ssn, snap.Config)
	cycleTime := time.Since(start)
	return decisionsSince(initialStates, ssn), cycleTime, nil
}

func podStates(ssn *framework.Session) map[common_info.PodID]podState {
	states := map[common_info.PodID]podState{}
	for _, podGroup := range ssn.ClusterInfo.PodGroupInfos {
		for podID, pod := range podGroup.GetAllPodsMap() {
			states[podID] = podState{status: pod.Status, node: pod.NodeName}
		}
	}
	return states
}

func decisionsSince(
	initialStates map[common_info.PodID]podState, ssn *framework.Session,
) map[decision]decisionDetails {
	decisions := map[decision]decisionDetails{}
	for _, podGroup := range ssn.ClusterInfo.PodGroupInfos {
		queue := string(podGroup.Queue)
		for podID, pod := range podGroup.GetAllPodsMap() {
			initial := initialStates[podID]
			if pod.Status == initial.status {
				continue
			}
			podName := pod.Namespace + "/" + pod.Name
			wasEvicted := pod_status.AllocatedStatus(initial.status)
			if wasEvicted {
				decisions[decision{evictAction, podName}] = decisionDetails{queue, initial.node}
			}
			switch pod.Status {
			case pod_status.Binding:
				decisions[decision{bindAction, podName}] = decisionDetails{queue, pod.NodeName}
			case pod_status.Pipelined:
				decisions[decision{pipelineAction, podName}] = decisionDetails{queue, pod.NodeName}
			}
		}
	}
	return decisions
}

func newReplaySummary() *replaySummary {
	return &replaySummary{decisionRuns: map[decision]int{}, details: map[decision]decisionDetails{}}
}

func (s *replaySummary) add(decisions map[decision]decisionDetails, cycleTime time.Duration) {
	evicted := 0
	for decision, details := range decisions {
		s.decisionRuns[decision]++
		s.details[decision] = details
		if decision.action == evictAction {
			evicted++
		}
	}
	if s.runs == 0 || evicted < s.minEvicted {
		s.minEvicted = evicted
	}
	s.maxEvicted = max(s.maxEvicted, evicted)
	s.longestCycle = max(s.longestCycle, cycleTime)
	s.runs++
}

func (s *replaySummary) evictedRange() string {
	if s.minEvicted == s.maxEvicted {
		return strconv.Itoa(s.minEvicted)
	}
	return fmt.Sprintf("%d to %d", s.minEvicted, s.maxEvicted)
}

func (s *replaySummary) decisionsNotIn(other *replaySummary) []decision {
	var decisions []decision
	for decision := range s.decisionRuns {
		if other.decisionRuns[decision] == 0 {
			decisions = append(decisions, decision)
		}
	}
	slices.SortFunc(decisions, func(a, b decision) int {
		return cmp.Or(
			cmp.Compare(a.action, b.action),
			cmp.Compare(s.decisionRuns[b], s.decisionRuns[a]),
			cmp.Compare(a.pod, b.pod),
		)
	})
	return decisions
}

func writeReport(out io.Writer, notes []string, without, with *replaySummary) error {
	report := &strings.Builder{}
	for _, note := range notes {
		fmt.Fprintln(report, note)
	}
	fmt.Fprintf(report, "\nEvicted pods in the next scheduling cycle: %s without the changes, %s with them\n",
		without.evictedRange(), with.evictedRange())
	fmt.Fprintf(report, "Longest scheduling cycle: %s without the changes, %s with them\n",
		without.longestCycle.Round(time.Millisecond), with.longestCycle.Round(time.Millisecond))
	fmt.Fprintln(report, "\nDecisions only with (+) or only without (-) the changes, and in how many of the runs:")

	added, removed := with.decisionsNotIn(without), without.decisionsNotIn(with)
	if len(added)+len(removed) == 0 {
		fmt.Fprintln(report, "No difference")
	}
	table := tabwriter.NewWriter(report, 0, 0, 2, ' ', 0)
	writeDecisions(table, "+", added, with)
	writeDecisions(table, "-", removed, without)
	if err := table.Flush(); err != nil {
		return err
	}

	_, err := io.WriteString(out, report.String())
	return err
}

func writeDecisions(table io.Writer, sign string, decisions []decision, summary *replaySummary) {
	for _, decision := range decisions {
		details := summary.details[decision]
		_, _ = fmt.Fprintf(table, "%s %s\t%s\tqueue=%s\tnode=%s\t%d/%d\n", sign, decision.action, decision.pod,
			details.queue, details.node, summary.decisionRuns[decision], summary.runs)
	}
}
