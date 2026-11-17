/*
Copyright 2026 The Volcano Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cache

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	schedulingapi "volcano.sh/volcano/pkg/scheduler/api"
	k8sutil "volcano.sh/volcano/pkg/scheduler/plugins/util/k8s"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// External evidence, not part of the proposed upstream change.

// newEvidenceCache returns a mock cache with its binder set, which RemoveNode needs.
func newEvidenceCache() *SchedulerCache {
	sc, queue := mockForTest()
	sc.ConflictAwareBinder = NewConflictAwareBinder(sc, queue)
	return sc
}

// nodeView is what a scheduling cycle reads from a node: how much it can
// allocate and which Pods are on it.
type nodeView struct {
	MilliCPU       float64
	Pods           []string
	BindGeneration int64
}

func viewOf(info *schedulingapi.NodeInfo) nodeView {
	pods := make([]string, 0, len(info.Tasks))
	for _, task := range info.Tasks {
		pods = append(pods, task.Namespace+"/"+task.Name)
	}
	sort.Strings(pods)
	return nodeView{MilliCPU: info.Allocatable.MilliCPU, Pods: pods, BindGeneration: info.BindGeneration}
}

// cacheView returns the ready nodes of the cache, the state a snapshot has to
// show after UpdateSnapshot.
func cacheView(sc *SchedulerCache) map[string]nodeView {
	sc.Mutex.RLock()
	defer sc.Mutex.RUnlock()

	view := make(map[string]nodeView, len(sc.Nodes))
	for name, item := range sc.Nodes {
		if item.info.Ready() {
			view[name] = viewOf(item.info)
		}
	}
	return view
}

// snapshotView returns the nodes of the snapshot and checks that its Volcano
// and kube-scheduler sides list the same nodes and Pods.
func snapshotView(t *testing.T, snapshot *k8sutil.Snapshot) map[string]nodeView {
	t.Helper()

	volcanoNodes := snapshot.GetVolcanoNodeInfoMap()
	view := make(map[string]nodeView, len(volcanoNodes))
	for name, info := range volcanoNodes {
		view[name] = viewOf(info)

		fwkNode, err := snapshot.Get(name)
		require.NoError(t, err, "node %s is missing on the kube-scheduler side", name)
		assert.Same(t, info.Node, fwkNode.Node(), "node %s object", name)
		assert.Len(t, fwkNode.GetPods(), len(info.Tasks), "node %s Pods on the kube-scheduler side", name)
	}

	assert.Len(t, snapshot.GetFwkNodeInfoMap(), len(volcanoNodes))
	assert.Len(t, snapshot.GetFwkNodeInfoList(), len(volcanoNodes))
	listed := make(map[string]struct{}, len(volcanoNodes))
	for _, info := range snapshot.GetVolcanoNodeInfoList() {
		listed[info.Name] = struct{}{}
	}
	assert.Len(t, listed, len(volcanoNodes), "node list has duplicate or missing nodes")
	return view
}

func setNode(t *testing.T, sc *SchedulerCache, name, cpu string) {
	t.Helper()
	node := util.BuildNode(name, schedulingapi.BuildResourceList(cpu, "64Gi",
		schedulingapi.ScalarResource{Name: "pods", Value: "1000"}), nil)
	require.NoError(t, sc.AddOrUpdateNode(node))
}

func addRunningPod(t *testing.T, sc *SchedulerCache, name, nodeName string) *schedulingapi.TaskInfo {
	t.Helper()
	pod := util.BuildPod("default", name, nodeName,
		v1.PodRunning, schedulingapi.BuildResourceList("100m", "128Mi"), "", nil, nil)
	task := schedulingapi.NewTaskInfo(pod)

	sc.Mutex.Lock()
	err := sc.addTask(task)
	sc.Mutex.Unlock()
	require.NoError(t, err)
	return task
}

func TestEvidenceUpdateSnapshotAfterNodeRemoval(t *testing.T) {
	tests := []struct {
		name string
		// steps changes the cache and may refresh the snapshot on the way.
		// The test refreshes the snapshot once more when steps returns.
		steps func(t *testing.T, sc *SchedulerCache, snapshot *k8sutil.Snapshot)
		want  map[string]nodeView
	}{
		{
			name: "removed node leaves the snapshot",
			steps: func(t *testing.T, sc *SchedulerCache, snapshot *k8sutil.Snapshot) {
				setNode(t, sc, "node-a", "4")
				setNode(t, sc, "node-b", "4")
				require.NoError(t, sc.UpdateSnapshot(snapshot))
				require.NoError(t, sc.RemoveNode("node-b"))
			},
			want: map[string]nodeView{
				"node-a": {MilliCPU: 4000, Pods: []string{}},
			},
		},
		{
			name: "removed newest node stays out when another node changes later",
			steps: func(t *testing.T, sc *SchedulerCache, snapshot *k8sutil.Snapshot) {
				setNode(t, sc, "node-a", "4")
				setNode(t, sc, "node-b", "4")
				require.NoError(t, sc.UpdateSnapshot(snapshot))
				require.NoError(t, sc.RemoveNode("node-b"))
				require.NoError(t, sc.UpdateSnapshot(snapshot))
				setNode(t, sc, "node-a", "8")
			},
			want: map[string]nodeView{
				"node-a": {MilliCPU: 8000, Pods: []string{}},
			},
		},
		{
			name: "removed older node stays out when another node changes later",
			steps: func(t *testing.T, sc *SchedulerCache, snapshot *k8sutil.Snapshot) {
				setNode(t, sc, "node-b", "4")
				setNode(t, sc, "node-a", "4")
				require.NoError(t, sc.UpdateSnapshot(snapshot))
				require.NoError(t, sc.RemoveNode("node-b"))
				require.NoError(t, sc.UpdateSnapshot(snapshot))
				setNode(t, sc, "node-a", "8")
			},
			want: map[string]nodeView{
				"node-a": {MilliCPU: 8000, Pods: []string{}},
			},
		},
		{
			name: "node added again shows its new allocatable",
			steps: func(t *testing.T, sc *SchedulerCache, snapshot *k8sutil.Snapshot) {
				setNode(t, sc, "node-b", "4")
				setNode(t, sc, "node-a", "4")
				require.NoError(t, sc.UpdateSnapshot(snapshot))
				require.NoError(t, sc.RemoveNode("node-a"))
				setNode(t, sc, "node-a", "8")
			},
			want: map[string]nodeView{
				"node-a": {MilliCPU: 8000, Pods: []string{}},
				"node-b": {MilliCPU: 4000, Pods: []string{}},
			},
		},
		{
			name: "node added again does not show Pods of the removed node",
			steps: func(t *testing.T, sc *SchedulerCache, snapshot *k8sutil.Snapshot) {
				setNode(t, sc, "node-b", "4")
				setNode(t, sc, "node-a", "4")
				require.NoError(t, sc.UpdateSnapshot(snapshot))
				addRunningPod(t, sc, "old-pod", "node-a")
				require.NoError(t, sc.RemoveNode("node-a"))
				setNode(t, sc, "node-a", "4")
			},
			want: map[string]nodeView{
				"node-a": {MilliCPU: 4000, Pods: []string{}},
				"node-b": {MilliCPU: 4000, Pods: []string{}},
			},
		},
		{
			name: "new snapshot of a node added again",
			steps: func(t *testing.T, sc *SchedulerCache, _ *k8sutil.Snapshot) {
				setNode(t, sc, "node-a", "4")
				require.NoError(t, sc.RemoveNode("node-a"))
				setNode(t, sc, "node-a", "8")
			},
			want: map[string]nodeView{
				"node-a": {MilliCPU: 8000, Pods: []string{}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := newEvidenceCache()
			defer sc.cancel()
			snapshot := k8sutil.NewEmptySnapshot()

			tt.steps(t, sc, snapshot)
			require.NoError(t, sc.UpdateSnapshot(snapshot))

			assert.Equal(t, tt.want, snapshotView(t, snapshot))
			assert.Equal(t, cacheView(sc), tt.want, "the expected view should match the cache")
		})
	}
}

// churnWeights sets how often each cache change is picked.
type churnWeights struct {
	addPod, deletePod, updateNode, removeNode, addNode int
}

// churnDriver applies random but reproducible changes to a cache.
type churnDriver struct {
	sc      *SchedulerCache
	rng     *rand.Rand
	weights churnWeights
	names   []string
	present map[string]bool
	pods    map[string][]*schedulingapi.TaskInfo
	podSeq  int
}

func newChurnDriver(t *testing.T, sc *SchedulerCache, seed int64, nodes int, weights churnWeights) *churnDriver {
	t.Helper()
	d := &churnDriver{
		sc:      sc,
		rng:     rand.New(rand.NewSource(seed)),
		weights: weights,
		present: make(map[string]bool, nodes),
		pods:    make(map[string][]*schedulingapi.TaskInfo, nodes),
	}
	for i := range nodes {
		name := fmt.Sprintf("node-%02d", i)
		d.names = append(d.names, name)
		setNode(t, sc, name, "8")
		d.present[name] = true
	}
	return d
}

// pick returns a random node that is, or is not, in the cache.
func (d *churnDriver) pick(present bool) (string, bool) {
	candidates := make([]string, 0, len(d.names))
	for _, name := range d.names {
		if d.present[name] == present {
			candidates = append(candidates, name)
		}
	}
	if len(candidates) == 0 {
		return "", false
	}
	return candidates[d.rng.Intn(len(candidates))], true
}

func (d *churnDriver) step(t *testing.T) {
	t.Helper()
	w := d.weights
	n := d.rng.Intn(w.addPod + w.deletePod + w.updateNode + w.removeNode + w.addNode)

	switch {
	case n < w.addPod:
		if name, ok := d.pick(true); ok {
			d.podSeq++
			d.pods[name] = append(d.pods[name], addRunningPod(t, d.sc, fmt.Sprintf("pod-%d", d.podSeq), name))
		}
	case n < w.addPod+w.deletePod:
		if name, ok := d.pick(true); ok && len(d.pods[name]) > 0 {
			i := d.rng.Intn(len(d.pods[name]))
			task := d.pods[name][i]
			d.pods[name] = append(d.pods[name][:i], d.pods[name][i+1:]...)
			d.sc.Mutex.Lock()
			d.sc.deleteTask(task)
			d.sc.Mutex.Unlock()
		}
	case n < w.addPod+w.deletePod+w.updateNode:
		if name, ok := d.pick(true); ok {
			setNode(t, d.sc, name, []string{"8", "16", "32"}[d.rng.Intn(3)])
		}
	case n < w.addPod+w.deletePod+w.updateNode+w.removeNode:
		// Keep at least two nodes so the snapshot never becomes trivial.
		if name, ok := d.pick(true); ok && len(d.names)-d.absent() > 2 {
			require.NoError(t, d.sc.RemoveNode(name))
			d.present[name] = false
			// The Pods go away with the node; the cache drops them with it.
			delete(d.pods, name)
		}
	default:
		if name, ok := d.pick(false); ok {
			setNode(t, d.sc, name, []string{"8", "16", "32"}[d.rng.Intn(3)])
			d.present[name] = true
		}
	}
}

func (d *churnDriver) absent() int {
	absent := 0
	for _, name := range d.names {
		if !d.present[name] {
			absent++
		}
	}
	return absent
}

var churnCases = []struct {
	name    string
	weights churnWeights
}{
	{
		name:    "remove node",
		weights: churnWeights{addPod: 4, deletePod: 2, removeNode: 2, addNode: 2},
	},
	{
		name:    "update resources",
		weights: churnWeights{addPod: 4, deletePod: 2, updateNode: 4},
	},
	{
		name:    "mixed churn",
		weights: churnWeights{addPod: 4, deletePod: 2, updateNode: 2, removeNode: 1, addNode: 1},
	},
}

const (
	churnSeeds   = 100
	churnNodes   = 12
	churnSteps   = 200
	churnWorkers = 3
)

// TestEvidenceUpdateSnapshotFollowsCacheUnderChurn changes the cache at random and
// refreshes several worker snapshots at random moments. Right after every
// refresh the snapshot has to show the ready nodes of the cache, with their
// current allocatable resources and Pods.
func TestEvidenceUpdateSnapshotFollowsCacheUnderChurn(t *testing.T) {
	for _, tt := range churnCases {
		t.Run(tt.name, func(t *testing.T) {
			for seed := int64(0); seed < churnSeeds; seed++ {
				t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
					sc := newEvidenceCache()
					defer sc.cancel()
					driver := newChurnDriver(t, sc, seed, churnNodes, tt.weights)

					snapshots := make([]*k8sutil.Snapshot, churnWorkers)
					for i := range snapshots {
						snapshots[i] = k8sutil.NewEmptySnapshot()
					}

					for step := range churnSteps {
						driver.step(t)
						for i, snapshot := range snapshots {
							if driver.rng.Intn(2) == 0 {
								continue
							}
							require.NoError(t, sc.UpdateSnapshot(snapshot))
							require.Equal(t, cacheView(sc), snapshotView(t, snapshot),
								"snapshot %d after step %d", i, step)
						}
					}
				})
			}
		})
	}
}

// TestEvidenceUpdateSnapshotConcurrentChurn refreshes worker snapshots from their own
// goroutines while the cache keeps changing, which is how the scheduler uses
// UpdateSnapshot. It is meant to run under the race detector. When the changes
// stop, one more refresh has to bring every snapshot in line with the cache.
func TestEvidenceUpdateSnapshotConcurrentChurn(t *testing.T) {
	for _, tt := range churnCases {
		t.Run(tt.name, func(t *testing.T) {
			for seed := int64(0); seed < churnSeeds; seed++ {
				t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
					sc := newEvidenceCache()
					defer sc.cancel()
					driver := newChurnDriver(t, sc, seed, churnNodes, tt.weights)

					snapshots := make([]*k8sutil.Snapshot, churnWorkers)
					errs := make([]error, churnWorkers)
					stop := make(chan struct{})
					var wg sync.WaitGroup
					for i := range snapshots {
						snapshots[i] = k8sutil.NewEmptySnapshot()
						wg.Add(1)
						go func() {
							defer wg.Done()
							for {
								select {
								case <-stop:
									return
								default:
								}
								if err := sc.UpdateSnapshot(snapshots[i]); err != nil {
									errs[i] = err
									return
								}
							}
						}()
					}

					for range churnSteps {
						driver.step(t)
					}
					close(stop)
					wg.Wait()

					want := cacheView(sc)
					for i, snapshot := range snapshots {
						require.NoError(t, errs[i])
						require.NoError(t, sc.UpdateSnapshot(snapshot))
						assert.Equal(t, want, snapshotView(t, snapshot), "snapshot %d", i)
					}
				})
			}
		})
	}
}
