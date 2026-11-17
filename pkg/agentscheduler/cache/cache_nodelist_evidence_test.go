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

// External evidence, not part of the proposed upstream change.

package cache

import (
	"fmt"
	"runtime"
	"testing"

	v1 "k8s.io/api/core/v1"

	schedulingapi "volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// TestEvidenceNodeListAfterRemovals removes nodes from a cache many times and
// reports how many items the generation list holds and how much heap is live.
// Each removed node is a new name, as with autoscaled node groups.
func TestEvidenceNodeListAfterRemovals(t *testing.T) {
	const (
		liveNodes   = 100
		podsPerNode = 10
	)
	for _, removals := range []int{0, 1000, 5000} {
		t.Run(fmt.Sprintf("removals=%d", removals), func(t *testing.T) {
			sc := newEvidenceCache()
			defer sc.cancel()

			seq := 0
			addNode := func() string {
				seq++
				name := fmt.Sprintf("node-%06d", seq)
				node := util.BuildNode(name, schedulingapi.BuildResourceList("64", "256Gi",
					schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)
				if err := sc.AddOrUpdateNode(node); err != nil {
					t.Fatalf("AddOrUpdateNode failed: %v", err)
				}
				for i := 0; i < podsPerNode; i++ {
					pod := util.BuildPod("default", fmt.Sprintf("%s-pod-%d", name, i), name,
						v1.PodRunning, schedulingapi.BuildResourceList("100m", "128Mi"), "", nil, nil)
					sc.Mutex.Lock()
					err := sc.addTask(schedulingapi.NewTaskInfo(pod))
					sc.Mutex.Unlock()
					if err != nil {
						t.Fatalf("addTask failed: %v", err)
					}
				}
				return name
			}

			names := make([]string, 0, liveNodes)
			for i := 0; i < liveNodes; i++ {
				names = append(names, addNode())
			}
			for i := 0; i < removals; i++ {
				victim := i % liveNodes
				if err := sc.RemoveNode(names[victim]); err != nil {
					t.Fatalf("RemoveNode failed: %v", err)
				}
				names[victim] = addNode()
			}

			listItems := 0
			for item := sc.headNode; item != nil; item = item.next {
				listItems++
			}
			runtime.GC()
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			t.Logf("EVIDENCE removals=%d cache_nodes=%d list_items=%d heap_alloc_bytes=%d",
				removals, len(sc.Nodes), listItems, mem.HeapAlloc)
			if listItems != len(sc.Nodes) {
				t.Errorf("generation list holds %d items for %d cache nodes", listItems, len(sc.Nodes))
			}
			runtime.KeepAlive(sc)
		})
	}
}
