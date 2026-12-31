# KAI Scheduler Snapshot Plugin and Tool

## Overview

The KAI Scheduler provides a snapshot plugin and tool that allows capturing and analyzing the state of the scheduler and cluster resources. This documentation covers both the snapshot plugin and the snapshot tool.

## Snapshot Plugin

The snapshot plugin is a framework plugin that provides an HTTP endpoint to capture the current state of the scheduler and cluster resources.

### Features

- Captures scheduler configuration and parameters
- Collects raw Kubernetes objects that the scheduler uses to perform its actions including:
  - Pods
  - Nodes
  - Queues
  - PodGroups
  - BindRequests
  - PriorityClasses
  - ConfigMaps
  - PersistentVolumeClaims
  - CSIStorageCapacities
  - StorageClasses
  - CSIDrivers
  - ResourceClaims
  - ResourceSlices
  - DeviceClasses

### Capturing a Snapshot

The plugin registers an HTTP endpoint `/get-snapshot` that returns a ZIP file containing a JSON snapshot of the cluster state.

A scheduler configured with an empty action list still serves `/get-snapshot`. It keeps the informer cache and opens sessions so this plugin can register, and it does not write scheduling updates back to the cluster.

To capture a snapshot, port-forward to the scheduler Deployment and call the endpoint:

```bash
kubectl port-forward -n kai-scheduler deployment/kai-scheduler-default 8081 &
sleep 2
curl -sSf "localhost:8081/get-snapshot" -o snapshot.zip
```

#### Capturing a Snapshot with Multiple Replicas

When the scheduler Deployment has more than one replica, resolve the leader from the scheduler
lease and port-forward directly to its pod:

```bash
LEADER=$(kubectl get lease -n kai-scheduler kai-scheduler \
           -o jsonpath='{.spec.holderIdentity}' | cut -d'_' -f1)

kubectl port-forward -n kai-scheduler "pod/$LEADER" 8081:8081 &
sleep 2
curl -sSf "localhost:8081/get-snapshot" -o snapshot.zip
```

The lease is named after the scheduler (`kai-scheduler` by default). A shard that sets
`partitionLabelValue` uses `<scheduler-name>-<partition-label-value>` instead — for example
`kai-scheduler-dra`.

### Analyzing a Snapshot

Build the snapshot tool:

```bash
make build-go SERVICE_NAME=snapshot-tool
```

See [Building from Source](../developer/building-from-source.md) for more details. There is no
published `snapshot-tool` release artifact.

Then use the tool to analyze a captured snapshot:

```bash
./bin/snapshot-tool-amd64 --filename snapshot.zip --verbosity 8
```

See the [Snapshot Tool](#snapshot-tool) section below for more details.

### Response Format

The snapshot is returned as a ZIP file containing a single JSON file (`snapshot.json`) with the following structure:

```json
{
  "config": {
    // Scheduler configuration
  },
  "schedulerParams": {
    // Scheduler parameters
  },
  "rawObjects": {
    // Raw Kubernetes objects
  }
}
```

## Snapshot Tool

The snapshot tool is a command-line utility that can load and analyze snapshots captured by the snapshot plugin.

### Features

- Loads snapshots from ZIP files
- Recreates the scheduler environment from a snapshot
- Supports running scheduler actions on the snapshot data
- Provides detailed logging of operations
- Shows how a change of queues or nodes would affect the scheduling decisions

### Usage

```bash
snapshot-tool --filename <snapshot-file> [--verbosity <log-level>] [--what-if <changes-file>]
```

#### Arguments

- `--filename`: Path to the snapshot ZIP file (required)
- `--verbosity`: Logging verbosity level (default: 4)
- `--what-if`: Path to a YAML file of Queues and Nodes to change in the snapshot. See [Trying a Change](#trying-a-change)
- `--what-if-runs`: How many times to replay the snapshot with and without the changes (default: 5)

### Example

```bash
# Load and analyze a snapshot
snapshot-tool --filename snapshot.zip

# Load and analyze a snapshot with increased verbosity
snapshot-tool --filename snapshot.zip --verbosity 5
```

### Trying a Change

`--what-if` shows what the scheduler would do after a change, such as a new quota or another node, without changing the
cluster. It replays the snapshot with and without the change, and prints the decisions that only one side makes.

To try a new quota for `team-b`, take the queue from the cluster and edit it:

```bash
kubectl get queues.scheduling.run.ai team-b -o yaml > changes.yaml
# edit spec.resources in changes.yaml
snapshot-tool --filename snapshot.zip --what-if changes.yaml --verbosity 0
```

```
Queue team-b replaced

Evicted pods in the next scheduling cycle: 0 without the changes, 1 with them
Longest scheduling cycle: 21ms without the changes, 34ms with them

Decisions only with (+) or only without (-) the changes, and in how many of the runs:
+ evict     default/train-7  queue=team-a  node=node-1  5/5
+ pipeline  default/infer-0  queue=team-b  node=node-1  5/5
```

- `evict`: the pod is deleted. A pod that is moved to another node has an `evict` and a `pipeline` line.
- `bind`: the pod starts on the node.
- `pipeline`: the pod waits for the node until the evicted pods are gone. The next cycle can still give the place to
  another pod.

The scheduler can choose between equal pods in another way each time, so the tool replays the snapshot several times
(`--what-if-runs`). `5/5` means that every run made the decision. Pods with a lower count are possible victims, and the
first line shows how many of them are evicted together. A count like `1/5` can also be chance, and not an effect of the
change. Use more runs to tell.

The file can hold several objects, as YAML documents or as a `List`. An object with the name of an existing one replaces
all of it, like `kubectl replace`, and any other object is added. A new node needs its labels and `status.allocatable`.

The prediction covers one scheduling cycle, so a large change can cause more evictions in later cycles. Decisions that
depend on time, such as minimum runtime, use the time of the replay, so use a fresh snapshot. Historical usage is not in
the snapshot, so time-based fair share is not simulated. A new node has no DRA devices.

The tool runs the real scheduling cycle, so it is as slow as the scheduler. `Longest scheduling cycle` shows whether the
change would slow the scheduler down. Runs are not repeated after a minute. If a cycle reaches the scenario search budget,
the prediction also depends on the speed of the machine.

## Implementation Details

### Snapshot Plugin

The snapshot plugin (`pkg/scheduler/plugins/snapshot/snapshot.go`) implements the following key components:

1. `RawKubernetesObjects`: Structure containing all captured Kubernetes objects
2. `Snapshot`: Main structure containing configuration, parameters, and raw objects
3. `snapshotPlugin`: Plugin implementation with HTTP endpoint handler

### Snapshot Tool

The snapshot tool (`cmd/snapshot-tool/main.go`) implements:

1. Snapshot loading and parsing
2. Fake client creation with snapshot data
3. Scheduler cache initialization
4. Session management
5. Action execution

## Limitations

- The snapshot tool runs in a simulated environment
- Some real-time cluster features may not be available
- Resource constraints may differ from the original cluster 
