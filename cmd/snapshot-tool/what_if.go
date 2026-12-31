// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/common_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/pod_status"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/framework"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/plugins/snapshot"
	enginev2 "github.com/kai-scheduler/api/scheduling/v2"
)

const (
	evictDecision    = "evict"
	bindDecision     = "bind"
	pipelineDecision = "pipeline"
)

// repeatTime limits the repetitions of a slow replay. The first run always completes.
var repeatTime = time.Minute

// decision is one thing that the scheduler does to a pod in a cycle. The node is not part of it, because
// another node for the same pod is not a different outcome.
type decision struct {
	action, pod string
}

type decisionTarget struct {
	queue, node string
}

// outcome sums up several replays of one snapshot. The scheduler goes over equal pods in the random order of Go maps, so
// it can choose other victims each time.
type outcome struct {
	runs                   int
	seen                   map[decision]int
	targets                map[decision]decisionTarget
	minEvicted, maxEvicted int
	longestCycle           time.Duration
}

type podState struct {
	status pod_status.PodStatus
	node   string
}

// runWhatIf takes two copies of a snapshot that share no objects. It applies the changes to the second one, replays
// each one several times, and writes the decisions that differ.
func runWhatIf(original, changed *snapshot.Snapshot, changesFile string, runs int, out io.Writer) error {
	if runs < 1 {
		return errors.New("at least one run is needed")
	}
	// A scheduler without actions can still serve snapshots. Every change of such a snapshot would look harmless.
	if original.Config.NoActions() {
		return errors.New("the scheduler of the snapshot runs no actions, so it makes no decisions")
	}

	report, err := applyChanges(changed, changesFile)
	if err != nil {
		return fmt.Errorf("failed to apply %s: %w", changesFile, err)
	}
	if original.Config.UsageDBConfig != nil {
		report = append(report, "Warning: a snapshot has no historical usage, so time-based fair share is not simulated")
	}

	before, err := replayRuns(original, runs)
	if err != nil {
		return fmt.Errorf("failed to replay the snapshot: %w", err)
	}
	after, err := replayRuns(changed, runs)
	if err != nil {
		return fmt.Errorf("failed to replay the changed snapshot: %w", err)
	}
	return writeReport(out, report, before, after)
}

// applyChanges replaces or adds the objects of a YAML file in the snapshot, and describes each change.
func applyChanges(snap *snapshot.Snapshot, filename string) ([]string, error) {
	objects, err := readObjects(filename)
	if err != nil {
		return nil, err
	}
	partition, err := snap.SchedulerParams.PartitionParams.GetLabelSelector()
	if err != nil {
		return nil, err
	}

	var changes []string
	for _, object := range objects {
		meta, isObject := object.(metav1.Object)
		if !isObject || meta.GetName() == "" {
			return nil, fmt.Errorf("%T has no name", object)
		}
		var change string
		switch typed := object.(type) {
		case *enginev2.Queue:
			change, err = applyQueue(snap.RawObjects, typed)
		case *corev1.Node:
			change, err = applyNode(snap.RawObjects, typed)
		default:
			err = fmt.Errorf("%T is not supported, only Queue and Node are", object)
		}
		if err != nil {
			return nil, err
		}
		if !partition.Matches(labels.Set(meta.GetLabels())) {
			return nil, fmt.Errorf("%s: its labels do not match the scheduling shard of the snapshot (%s)",
				change, partition)
		}
		changes = append(changes, change)
	}
	return changes, validateParents(objects, snap.RawObjects.Queues)
}

// validateParents runs after all the changes are applied, so a file can add a queue before its parent.
func validateParents(objects []runtime.Object, queues []*enginev2.Queue) error {
	for _, object := range objects {
		queue, isQueue := object.(*enginev2.Queue)
		if !isQueue || queue.Spec.ParentQueue == "" {
			continue
		}
		if !slices.ContainsFunc(queues, func(q *enginev2.Queue) bool { return q.Name == queue.Spec.ParentQueue }) {
			return fmt.Errorf("the parent of queue %s, %s, does not exist", queue.Name, queue.Spec.ParentQueue)
		}
	}
	return nil
}

func applyQueue(raw *snapshot.RawKubernetesObjects, queue *enginev2.Queue) (string, error) {
	if queue.Spec.Resources == nil {
		return "", fmt.Errorf("queue %s has no spec.resources", queue.Name)
	}
	var existing *enginev2.Queue
	raw.Queues, existing = upsert(raw.Queues, queue)
	return describeChange("Queue", queue.Name, existing != nil), nil
}

func applyNode(raw *snapshot.RawKubernetesObjects, node *corev1.Node) (string, error) {
	var existing *corev1.Node
	raw.Nodes, existing = upsert(raw.Nodes, node)
	if len(node.Status.Allocatable) == 0 {
		if existing == nil {
			return "", fmt.Errorf("node %s is new, so it needs status.allocatable", node.Name)
		}
		node.Status = existing.Status
	}
	return describeChange("Node", node.Name, existing != nil), nil
}

// upsert adds the item, or replaces the one with the same name and returns it. As in the API server, a
// replaced object keeps its UID and creation time.
func upsert[T interface {
	comparable
	metav1.Object
}](items []T, item T) ([]T, T) {
	index := slices.IndexFunc(items, func(other T) bool { return other.GetName() == item.GetName() })
	if index < 0 {
		var none T
		return append(items, item), none
	}
	existing := items[index]
	item.SetUID(existing.GetUID())
	item.SetCreationTimestamp(existing.GetCreationTimestamp())
	items[index] = item
	return items, existing
}

func describeChange(kind, name string, replaced bool) string {
	if replaced {
		return fmt.Sprintf("%s %s replaced", kind, name)
	}
	return fmt.Sprintf("%s %s added", kind, name)
}

func readObjects(filename string) ([]runtime.Object, error) {
	scheme := runtime.NewScheme()
	if err := errors.Join(corev1.AddToScheme(scheme), enginev2.AddToScheme(scheme)); err != nil {
		return nil, err
	}
	// Strict, because an ignored typo in a field name would give a wrong prediction.
	decoder := serializer.NewCodecFactory(scheme, serializer.EnableStrict).UniversalDeserializer()

	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var objects []runtime.Object
	reader := utilyaml.NewYAMLReader(bufio.NewReader(file))
	for {
		document, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		decoded, err := decodeDocument(decoder, document)
		if err != nil {
			return nil, err
		}
		objects = append(objects, decoded...)
	}
	if len(objects) == 0 {
		return nil, errors.New("the file has no objects")
	}
	return objects, nil
}

func decodeDocument(decoder runtime.Decoder, document []byte) ([]runtime.Object, error) {
	asJSON, err := yaml.YAMLToJSONStrict(document)
	if err != nil {
		return nil, err
	}
	if string(asJSON) == "null" {
		return nil, nil
	}
	object, _, err := decoder.Decode(asJSON, nil, nil)
	if err != nil {
		return nil, err
	}
	// kubectl get writes a List when it is asked for more than one object.
	list, isList := object.(*corev1.List)
	if !isList {
		return []runtime.Object{object}, nil
	}
	var objects []runtime.Object
	for _, item := range list.Items {
		decoded, err := decodeDocument(decoder, item.Raw)
		if err != nil {
			return nil, err
		}
		objects = append(objects, decoded...)
	}
	return objects, nil
}

func replayRuns(snap *snapshot.Snapshot, runs int) (*outcome, error) {
	result := &outcome{seen: map[decision]int{}, targets: map[decision]decisionTarget{}}
	start := time.Now()
	for run := 0; run < runs && (run == 0 || time.Since(start) < repeatTime); run++ {
		decisions, cycle, err := replayDecisions(snap)
		if err != nil {
			return nil, err
		}
		result.add(decisions, cycle)
	}
	return result, nil
}

func (o *outcome) add(decisions map[decision]decisionTarget, cycle time.Duration) {
	evicted := 0
	for made, target := range decisions {
		o.seen[made]++
		o.targets[made] = target
		if made.action == evictDecision {
			evicted++
		}
	}
	if o.runs == 0 || evicted < o.minEvicted {
		o.minEvicted = evicted
	}
	o.maxEvicted = max(o.maxEvicted, evicted)
	o.longestCycle = max(o.longestCycle, cycle)
	o.runs++
}

// replayDecisions returns the decisions of one scheduling cycle, and how long its actions took.
func replayDecisions(snap *snapshot.Snapshot) (map[decision]decisionTarget, time.Duration, error) {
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

	before := podStates(ssn)
	start := time.Now()
	runActions(ssn, snap.Config)
	return decisionsSince(before, ssn), time.Since(start), nil
}

func podStates(ssn *framework.Session) map[common_info.PodID]podState {
	states := map[common_info.PodID]podState{}
	for _, podGroup := range ssn.ClusterInfo.PodGroupInfos {
		for id, pod := range podGroup.GetAllPodsMap() {
			states[id] = podState{status: pod.Status, node: pod.NodeName}
		}
	}
	return states
}

func decisionsSince(before map[common_info.PodID]podState, ssn *framework.Session) map[decision]decisionTarget {
	decisions := map[decision]decisionTarget{}
	for _, podGroup := range ssn.ClusterInfo.PodGroupInfos {
		for id, pod := range podGroup.GetAllPodsMap() {
			previous := before[id]
			if pod.Status == previous.status {
				continue
			}
			name := pod.Namespace + "/" + pod.Name
			queue := string(podGroup.Queue)
			// An evicted pod that is moved to another node ends the cycle as pipelined.
			if pod_status.AllocatedStatus(previous.status) {
				decisions[decision{evictDecision, name}] = decisionTarget{queue, previous.node}
			}
			switch pod.Status {
			case pod_status.Binding:
				decisions[decision{bindDecision, name}] = decisionTarget{queue, pod.NodeName}
			case pod_status.Pipelined:
				decisions[decision{pipelineDecision, name}] = decisionTarget{queue, pod.NodeName}
			}
		}
	}
	return decisions
}

func writeReport(out io.Writer, header []string, before, after *outcome) error {
	report := &strings.Builder{}
	for _, line := range header {
		fmt.Fprintln(report, line)
	}
	fmt.Fprintf(report, "\nEvicted pods in the next scheduling cycle: %s without the changes, %s with them\n",
		before.evicted(), after.evicted())
	fmt.Fprintf(report, "Longest scheduling cycle: %s without the changes, %s with them\n",
		before.longestCycle.Round(time.Millisecond), after.longestCycle.Round(time.Millisecond))
	fmt.Fprint(report, "\nDecisions only with (+) or only without (-) the changes, and in how many of the runs:\n")

	table := tabwriter.NewWriter(report, 0, 0, 2, ' ', 0)
	different := writeMissing(table, "+", after, before) + writeMissing(table, "-", before, after)
	if err := table.Flush(); err != nil {
		return err
	}
	if different == 0 {
		fmt.Fprintln(report, "No difference")
	}
	_, err := io.WriteString(out, report.String())
	return err
}

func (o *outcome) evicted() string {
	if o.minEvicted == o.maxEvicted {
		return strconv.Itoa(o.minEvicted)
	}
	return fmt.Sprintf("%d to %d", o.minEvicted, o.maxEvicted)
}

// writeMissing writes the decisions that no run of other has, the most frequent first. It returns their number.
func writeMissing(out io.Writer, sign string, result, other *outcome) int {
	written := 0
	order := func(a, b decision) int {
		return cmp.Or(cmp.Compare(a.action, b.action), cmp.Compare(result.seen[b], result.seen[a]), cmp.Compare(a.pod, b.pod))
	}
	for _, made := range slices.SortedFunc(maps.Keys(result.seen), order) {
		if other.seen[made] > 0 {
			continue
		}
		target := result.targets[made]
		_, _ = fmt.Fprintf(out, "%s %s\t%s\tqueue=%s\tnode=%s\t%d/%d\n",
			sign, made.action, made.pod, target.queue, target.node, result.seen[made], result.runs)
		written++
	}
	return written
}
