// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/actions"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/cache/usagedb/api"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/conf"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/conf_util"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/plugins"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/plugins/snapshot"
	"github.com/kai-scheduler/api/constants"
	schedulingv1alpha2 "github.com/kai-scheduler/api/scheduling/v1alpha2"
	enginev2 "github.com/kai-scheduler/api/scheduling/v2"
	enginev2alpha2 "github.com/kai-scheduler/api/scheduling/v2alpha2"
)

const (
	testNamespace = "team"
	testRuns      = 2
	decisionTitle = "\nDecisions only with (+) or only without (-) the changes, and in how many of the runs:\n"

	cycleTitle      = "Longest scheduling cycle: TIME without the changes, TIME with them\n"
	noEvictionTitle = "\nEvicted pods in the next scheduling cycle: 0 without the changes, 0 with them\n" +
		cycleTitle + decisionTitle
	evictionTitle = "\nEvicted pods in the next scheduling cycle: 0 without the changes, 1 with them\n" +
		cycleTitle + decisionTitle

	queueBWithQuota = `
apiVersion: scheduling.run.ai/v2
kind: Queue
metadata: {name: queue-b}
spec:
  parentQueue: root
  resources:
    cpu: {quota: -1, limit: -1}
    memory: {quota: -1, limit: -1}
    gpu: {quota: 1, limit: -1}
`
	nodeWithTwoGPUs = `
apiVersion: v1
kind: Node
metadata: {name: node-2}
status:
  allocatable: {cpu: "64", memory: 256Gi, pods: "110", nvidia.com/gpu: "2"}
`
)

func TestMain(m *testing.M) {
	actions.InitDefaultActions()
	plugins.InitDefaultPlugins()
	os.Exit(m.Run())
}

func TestWhatIf(t *testing.T) {
	tests := map[string]struct {
		pods    []testPod
		changes string
		report  string
	}{
		"a quota that takes a GPU from another queue": {
			pods:    []testPod{{"a1", "queue-a", "node-1"}, {"a2", "queue-a", "node-1"}, {"b1", "queue-b", ""}},
			changes: queueBWithQuota,
			report: "Queue queue-b replaced\n" + evictionTitle +
				"+ evict     team/a2  queue=queue-a  node=node-1  2/2\n" +
				"+ pipeline  team/b1  queue=queue-b  node=node-1  2/2\n",
		},
		"a quota that needs no eviction": {
			pods:    []testPod{{"a1", "queue-a", "node-1"}, {"b1", "queue-b", ""}},
			changes: queueBWithQuota,
			report: "Queue queue-b replaced\n" + noEvictionTitle +
				"+ bind  team/b1  queue=queue-b  node=node-1  2/2\n",
		},
		"a new node": {
			pods:    []testPod{{"a1", "queue-a", "node-1"}, {"a2", "queue-a", "node-1"}, {"a3", "queue-a", ""}},
			changes: nodeWithTwoGPUs,
			report:  "Node node-2 added\n" + noEvictionTitle + "+ bind  team/a3  queue=queue-a  node=node-2  2/2\n",
		},
		"a decision that no longer happens": {
			pods: []testPod{{"a1", "queue-a", ""}},
			changes: `
apiVersion: v1
kind: Node
metadata: {name: node-1}
spec: {unschedulable: true}
`,
			report: "Node node-1 replaced\n" + noEvictionTitle + "- bind  team/a1  queue=queue-a  node=node-1  2/2\n",
		},
		"a decision that happens either way": {
			pods:    []testPod{{"a1", "queue-a", ""}},
			changes: queueBWithQuota,
			report:  "Queue queue-b replaced\n" + noEvictionTitle + "No difference\n",
		},
		"several documents, with an empty one and a kubectl List": {
			pods: []testPod{{"a1", "queue-a", "node-1"}, {"a2", "queue-a", "node-1"}, {"b1", "queue-b", ""}},
			changes: "# more quota and a node\n---" + queueBWithQuota + "---\n" + `
apiVersion: v1
kind: List
items:
- apiVersion: v1
  kind: Node
  metadata: {name: node-2}
  status:
    allocatable: {cpu: "64", memory: 256Gi, pods: "110", nvidia.com/gpu: "2"}
`,
			report: "Queue queue-b replaced\nNode node-2 added\n" + noEvictionTitle +
				"+ bind  team/b1  queue=queue-b  node=node-2  2/2\n",
		},
		"a queue that is added before its parent": {
			changes: queueManifest("child", "parent") + "---" + queueManifest("parent", ""),
			report:  "Queue child added\nQueue parent added\n" + noEvictionTitle + "No difference\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			report, err := whatIf(t, func() *snapshot.Snapshot { return newSnapshot(t, tt.pods...) }, tt.changes)
			require.NoError(t, err)
			assert.Equal(t, tt.report, report)
		})
	}
}

func TestWhatIfReportsAMovedPod(t *testing.T) {
	report, err := whatIf(t, func() *snapshot.Snapshot {
		snap := newSnapshot(t, testPod{"a1", "queue-a", "node-1"}, testPod{"b1", "queue-b", ""})
		twoGPUs := corev1.ResourceList{constants.NvidiaGpuResource: resource.MustParse("2")}
		snap.RawObjects.Pods[1].Spec.Containers[0].Resources = corev1.ResourceRequirements{
			Limits: twoGPUs, Requests: twoGPUs,
		}
		smallNode := snap.RawObjects.Nodes[0].DeepCopy()
		smallNode.Name, smallNode.UID = "node-2", "node-2"
		smallNode.Status.Allocatable[constants.NvidiaGpuResource] = resource.MustParse("1")
		snap.RawObjects.Nodes = append(snap.RawObjects.Nodes, smallNode)
		return snap
	}, strings.Replace(queueBWithQuota, "gpu: {quota: 1", "gpu: {quota: 2", 1))
	require.NoError(t, err)
	assert.Equal(t, "Queue queue-b replaced\n"+evictionTitle+
		"+ evict     team/a1  queue=queue-a  node=node-1  2/2\n"+
		"+ pipeline  team/a1  queue=queue-a  node=node-2  2/2\n"+
		"+ pipeline  team/b1  queue=queue-b  node=node-1  2/2\n", report)
}

func TestReportOfRunsThatDiffer(t *testing.T) {
	always := decision{evictAction, "t/z"}
	sometimes := decision{evictAction, "t/a"}
	onBothSides := decision{evictAction, "t/both"}
	details := map[decision]decisionDetails{always: {"q", "n"}, sometimes: {"q", "n"}, onBothSides: {"q", "n"}}
	without := &replaySummary{
		runs:         3,
		decisionRuns: map[decision]int{onBothSides: 1},
		details:      details,
		maxEvicted:   1,
		longestCycle: 20 * time.Millisecond,
	}
	with := &replaySummary{
		runs:         3,
		decisionRuns: map[decision]int{always: 3, sometimes: 1, onBothSides: 2},
		details:      details,
		minEvicted:   1,
		maxEvicted:   3,
		longestCycle: 5 * time.Minute,
	}

	var out bytes.Buffer
	require.NoError(t, writeReport(&out, nil, without, with))
	assert.Equal(t, "\nEvicted pods in the next scheduling cycle: 0 to 1 without the changes, 1 to 3 with them\n"+
		"Longest scheduling cycle: 20ms without the changes, 5m0s with them\n"+decisionTitle+
		"+ evict  t/z  queue=q  node=n  3/3\n"+
		"+ evict  t/a  queue=q  node=n  1/3\n", out.String())
}

func TestSummaryOfSeveralRuns(t *testing.T) {
	evictA, evictB, evictC := decision{evictAction, "t/a"}, decision{evictAction, "t/b"}, decision{evictAction, "t/c"}
	bindD := decision{bindAction, "t/d"}
	summary := newReplaySummary()
	summary.add(map[decision]decisionDetails{evictA: {}, evictB: {}}, 2*time.Second)
	summary.add(map[decision]decisionDetails{evictA: {}, evictB: {}, evictC: {}}, 3*time.Second)
	summary.add(map[decision]decisionDetails{evictA: {}, bindD: {}}, time.Second)

	assert.Equal(t, map[decision]int{evictA: 3, evictB: 2, evictC: 1, bindD: 1}, summary.decisionRuns)
	assert.Equal(t, 3, summary.runs)
	assert.Equal(t, "1 to 3", summary.evictedRange())
	assert.Equal(t, 3*time.Second, summary.longestCycle)
}

func TestSlowReplayIsNotRepeated(t *testing.T) {
	summary, err := replay(newSnapshot(t), 3, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, summary.runs)
	assert.Positive(t, summary.longestCycle)
}

func TestWhatIfNeedsARun(t *testing.T) {
	err := runWhatIf(newSnapshot(t), newSnapshot(t), writeChanges(t, queueBWithQuota), 0, &bytes.Buffer{})
	assert.ErrorContains(t, err, "at least one run")
}

func TestWhatIfNeedsActions(t *testing.T) {
	_, err := whatIf(t, func() *snapshot.Snapshot {
		snap := newSnapshot(t)
		snap.Config.Actions = ""
		return snap
	}, queueBWithQuota)
	assert.ErrorContains(t, err, "no actions")
}

func TestWhatIfWarnsAboutTimeBasedFairShare(t *testing.T) {
	report, err := whatIf(t, func() *snapshot.Snapshot {
		snap := newSnapshot(t)
		snap.Config.UsageDBConfig = &api.UsageDBConfig{}
		return snap
	}, queueBWithQuota)
	require.NoError(t, err)
	assert.Contains(t, report, "Warning: a snapshot has no historical usage")
}

func TestWhatIfReportsARetriedBind(t *testing.T) {
	report, err := whatIf(t, func() *snapshot.Snapshot {
		snap := newSnapshot(t, testPod{"b1", "queue-b", ""})
		snap.RawObjects.BindRequests = []*schedulingv1alpha2.BindRequest{{
			ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: testNamespace},
			Spec: schedulingv1alpha2.BindRequestSpec{
				PodName: "b1", SelectedNode: "node-1", BackoffLimit: ptr.To(int32(1)),
			},
			Status: schedulingv1alpha2.BindRequestStatus{
				Phase: schedulingv1alpha2.BindRequestPhaseFailed, FailedAttempts: 1,
			},
		}}
		return snap
	}, queueBWithQuota)
	require.NoError(t, err)
	assert.Contains(t, report, "+ bind  team/b1  queue=queue-b  node=node-1  2/2\n")
}

func TestEvictedPodStaysInTheReplayedCluster(t *testing.T) {
	snap := newSnapshot(t, testPod{"a1", "queue-a", "node-1"})
	kubeClient, _, _ := loadClientsWithSnapshot(snap.RawObjects, nil)
	pods := kubeClient.CoreV1().Pods(testNamespace)

	require.NoError(t, pods.Delete(t.Context(), "a1", metav1.DeleteOptions{}))
	_, err := pods.Get(t.Context(), "a1", metav1.GetOptions{})
	assert.NoError(t, err)
}

func whatIf(t *testing.T, newSnap func() *snapshot.Snapshot, changes string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := runWhatIf(newSnap(), newSnap(), writeChanges(t, changes), testRuns, &out)
	report := regexp.MustCompile(`[0-9.]+m?s (without|with) `).ReplaceAllString(out.String(), "TIME $1 ")
	return report, err
}

func queueManifest(name, parent string) string {
	return strings.NewReplacer("queue-b", name, "root", parent).Replace(queueBWithQuota)
}

func writeChanges(t *testing.T, changes string) string {
	t.Helper()
	filename := filepath.Join(t.TempDir(), "changes.yaml")
	require.NoError(t, os.WriteFile(filename, []byte(changes), 0o600))
	return filename
}

type testPod struct {
	name, queue, node string
}

func newSnapshot(t *testing.T, pods ...testPod) *snapshot.Snapshot {
	t.Helper()
	config, err := conf_util.GetDefaultSchedulerConf()
	require.NoError(t, err)

	created := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	unlimited := enginev2.QueueResource{Quota: -1, Limit: -1}
	queue := func(name, parent string, gpu enginev2.QueueResource) *enginev2.Queue {
		return &enginev2.Queue{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), CreationTimestamp: created},
			Spec: enginev2.QueueSpec{
				ParentQueue: parent,
				Resources:   &enginev2.QueueResources{CPU: unlimited, Memory: unlimited, GPU: gpu},
			},
		}
	}
	raw := &snapshot.RawKubernetesObjects{
		Queues: []*enginev2.Queue{
			queue("root", "", unlimited),
			queue("queue-a", "root", enginev2.QueueResource{Limit: -1, OverQuotaWeight: 1}),
			queue("queue-b", "root", enginev2.QueueResource{}),
		},
		Nodes: []*corev1.Node{{
			ObjectMeta: metav1.ObjectMeta{Name: "node-1", UID: "node-1", CreationTimestamp: created},
			Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:          resource.MustParse("64"),
				corev1.ResourceMemory:       resource.MustParse("256Gi"),
				corev1.ResourcePods:         resource.MustParse("110"),
				constants.NvidiaGpuResource: resource.MustParse("2"),
			}},
		}},
	}
	for index, pod := range pods {
		podCreated := metav1.NewTime(created.Add(time.Duration(index) * time.Minute))
		raw.PodGroups = append(raw.PodGroups, &enginev2alpha2.PodGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name:              pod.name,
				Namespace:         testNamespace,
				UID:               types.UID("group-" + pod.name),
				CreationTimestamp: podCreated,
			},
			Spec: enginev2alpha2.PodGroupSpec{Queue: pod.queue, MinMember: ptr.To(int32(1))},
		})
		phase := corev1.PodPending
		if pod.node != "" {
			phase = corev1.PodRunning
		}
		raw.Pods = append(raw.Pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: pod.name, Namespace: testNamespace, UID: types.UID(pod.name), CreationTimestamp: podCreated,
				Annotations: map[string]string{constants.PodGroupAnnotationForPod: pod.name},
			},
			Spec: corev1.PodSpec{
				SchedulerName: constants.DefaultSchedulerName,
				NodeName:      pod.node,
				Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
					Limits:   corev1.ResourceList{constants.NvidiaGpuResource: resource.MustParse("1")},
					Requests: corev1.ResourceList{constants.NvidiaGpuResource: resource.MustParse("1")},
				}}},
			},
			Status: corev1.PodStatus{Phase: phase, StartTime: &podCreated},
		})
	}

	return &snapshot.Snapshot{
		Config: config,
		SchedulerParams: &conf.SchedulerParams{
			SchedulerName:                    constants.DefaultSchedulerName,
			PartitionParams:                  &conf.SchedulingNodePoolParams{},
			FullHierarchyFairness:            true,
			AllowConsolidatingReclaim:        true,
			MaxNumberConsolidationPreemptees: 16,
			NumOfStatusRecordingWorkers:      1,
			StuckInReleasingThreshold:        time.Hour,
		},
		RawObjects: raw,
	}
}
