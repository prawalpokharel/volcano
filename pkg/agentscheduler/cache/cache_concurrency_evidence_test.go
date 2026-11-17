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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	k8sframework "k8s.io/kubernetes/pkg/scheduler/framework"

	agentapi "volcano.sh/volcano/pkg/agentscheduler/api"
	schedulingapi "volcano.sh/volcano/pkg/scheduler/api"
	k8sutil "volcano.sh/volcano/pkg/scheduler/plugins/util/k8s"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// TestEvidenceOneWorkerConcurrentChurn refreshes one worker snapshot from its
// own goroutine while the cache keeps changing. With one worker there is no
// pair of concurrent UpdateSnapshot calls, so the race detector only sees
// UpdateSnapshot against the cache writers (node add, update, removal, pods).
func TestEvidenceOneWorkerConcurrentChurn(t *testing.T) {
	for _, tt := range churnCases {
		t.Run(tt.name, func(t *testing.T) {
			for seed := int64(0); seed < churnSeeds; seed++ {
				t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
					sc := newEvidenceCache()
					defer sc.cancel()
					driver := newChurnDriver(t, sc, seed, churnNodes, tt.weights)

					snapshot := k8sutil.NewEmptySnapshot()
					var updateErr error
					stop := make(chan struct{})
					var wg sync.WaitGroup
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							select {
							case <-stop:
								return
							default:
							}
							if err := sc.UpdateSnapshot(snapshot); err != nil {
								updateErr = err
								return
							}
						}
					}()

					for range churnSteps {
						driver.step(t)
					}
					close(stop)
					wg.Wait()

					require.NoError(t, updateErr)
					require.NoError(t, sc.UpdateSnapshot(snapshot))
					assert.Equal(t, cacheView(sc), snapshotView(t, snapshot))
				})
			}
		})
	}
}

// TestEvidenceResyncTaskSnapshot binds a pod in the cache, then undoes the
// bind the way a failed API bind does (resyncTask), and reports what a worker
// snapshot shows after its next refresh.
func TestEvidenceResyncTaskSnapshot(t *testing.T) {
	sc := newEvidenceCache()
	defer sc.cancel()
	setNode(t, sc, "node-00", "8")
	snapshot := k8sutil.NewEmptySnapshot()
	require.NoError(t, sc.UpdateSnapshot(snapshot))

	pod := util.BuildPod("default", "pod-a", "", v1.PodPending,
		schedulingapi.BuildResourceList("1", "1Gi"), "", nil, nil)
	task := schedulingapi.NewTaskInfo(pod)
	task.NodeName = "node-00"
	podInfo, err := k8sframework.NewPodInfo(pod)
	require.NoError(t, err)
	schedCtx := &agentapi.SchedulingContext{Task: task, QueuedPodInfo: &k8sframework.QueuedPodInfo{PodInfo: podInfo}}

	require.NoError(t, sc.AddBindTask(&agentapi.BindContext{SchedCtx: schedCtx}))
	require.NoError(t, sc.UpdateSnapshot(snapshot))
	afterBind := len(snapshotView(t, snapshot)["node-00"].Pods)

	sc.resyncTask(schedCtx)
	inCache := len(cacheView(sc)["node-00"].Pods)
	require.NoError(t, sc.UpdateSnapshot(snapshot))
	afterResync := len(snapshotView(t, snapshot)["node-00"].Pods)

	t.Logf("EVIDENCE resync snapshot_pods_after_bind=%d cache_pods_after_resync=%d snapshot_pods_after_resync=%d",
		afterBind, inCache, afterResync)
	assert.Equal(t, inCache, afterResync, "the snapshot should show the node as the cache has it after a failed bind")
}
