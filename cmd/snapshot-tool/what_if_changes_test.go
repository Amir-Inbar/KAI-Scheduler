// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/conf"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/plugins/snapshot"
)

func TestInvalidChanges(t *testing.T) {
	inShard := func(snap *snapshot.Snapshot) {
		snap.SchedulerParams.PartitionParams = &conf.SchedulingNodePoolParams{
			NodePoolLabelKey: "pool", NodePoolLabelValue: "a",
		}
	}
	tests := map[string]struct {
		edit    func(*snapshot.Snapshot)
		changes string
		err     string
	}{
		"no objects": {
			changes: "# nothing\n",
			err:     "no objects",
		},
		"a kind that is not supported": {
			changes: "{apiVersion: v1, kind: Pod, metadata: {name: p}}",
			err:     "only Queue and Node",
		},
		"an unknown kind": {
			changes: "{apiVersion: x/v1, kind: Other, metadata: {name: other}}",
			err:     "no kind",
		},
		"an object without a name": {
			changes: "{apiVersion: v1, kind: Node}",
			err:     "no name",
		},
		"a typo in a field": {
			changes: strings.Replace(queueBWithQuota, "quota", "qouta", 1),
			err:     "qouta",
		},
		"a repeated field": {
			changes: queueBWithQuota + "  parentQueue: other\n",
			err:     "parentQueue",
		},
		"a queue without resources": {
			changes: "{apiVersion: scheduling.run.ai/v2, kind: Queue, metadata: {name: q}, spec: {}}",
			err:     "no spec.resources",
		},
		"a missing parent": {
			changes: queueManifest("queue-b", "missing"),
			err:     "missing, does not exist",
		},
		"a new node without allocatable": {
			changes: "{apiVersion: v1, kind: Node, metadata: {name: node-2}}",
			err:     "status.allocatable",
		},
		"an object of another shard": {
			edit:    inShard,
			changes: nodeWithTwoGPUs,
			err:     "do not match the scheduling shard of the snapshot (pool=a)",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			report, err := whatIf(t, func() *snapshot.Snapshot {
				snap := newSnapshot(t)
				if tt.edit != nil {
					tt.edit(snap)
				}
				return snap
			}, tt.changes)
			assert.ErrorContains(t, err, tt.err)
			assert.Empty(t, report)
		})
	}
}

func TestReplacedObjectsKeepServerFields(t *testing.T) {
	snap := newSnapshot(t)
	node := snap.RawObjects.Nodes[0]
	_, err := applyChanges(snap, writeChanges(t, `
apiVersion: v1
kind: Node
metadata: {name: node-1, labels: {rack: r1}}
`))
	require.NoError(t, err)

	replaced := snap.RawObjects.Nodes[0]
	assert.Len(t, snap.RawObjects.Nodes, 1)
	assert.Equal(t, node.UID, replaced.UID)
	assert.Equal(t, node.CreationTimestamp, replaced.CreationTimestamp)
	assert.Equal(t, node.Status, replaced.Status)
	assert.Equal(t, map[string]string{"rack": "r1"}, replaced.Labels)
}
