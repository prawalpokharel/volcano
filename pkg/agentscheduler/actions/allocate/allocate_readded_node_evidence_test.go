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

// External evidence, not part of the proposed upstream change. It drives whole
// scheduling cycles (queue, snapshot refresh, predicates, node order, binder)
// around a node that is removed and added again with the same name.

package allocate

import (
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"volcano.sh/volcano/cmd/agent-scheduler/app/options"
	scheduleroptions "volcano.sh/volcano/cmd/scheduler/app/options"
	agentapi "volcano.sh/volcano/pkg/agentscheduler/api"
	"volcano.sh/volcano/pkg/agentscheduler/framework"
	agentuthelper "volcano.sh/volcano/pkg/agentscheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/util"
	commonutil "volcano.sh/volcano/pkg/util"
)

// maxAttempts bounds how often one pod is taken from the queue again after a
// bind conflict. The scheduler itself retries without a bound.
const maxAttempts = 50

func TestEvidenceScheduleOnReAddedNode(t *testing.T) {
	tests := []struct {
		name    string
		workers int
		// podsBefore is how many pods are bound to the node before it is removed.
		podsBefore int
		// podsAfter is how many pods are submitted after the node is back.
		podsAfter int
	}{
		{name: "one worker, one pod before removal", workers: 1, podsBefore: 1, podsAfter: 4},
		{name: "one worker, five pods before removal", workers: 1, podsBefore: 5, podsAfter: 4},
		{name: "four workers, five pods before removal", workers: 4, podsBefore: 5, podsAfter: 8},
		{name: "control: node never scheduled to before removal", workers: 1, podsBefore: 0, podsAfter: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agentuthelper.InitTestEnv(t)
			options.ServerOpts.ShardingMode = commonutil.NoneShardingMode
			scheduleroptions.ServerOpts.ShardingMode = commonutil.NoneShardingMode

			tf, err := agentuthelper.NewTestFramework("test-scheduler", tt.workers,
				[]framework.Action{New()}, agentuthelper.DefaultTiers(), nil)
			if err != nil {
				t.Fatalf("Failed to create test framework: %v", err)
			}
			defer tf.Close()

			addNode := func() {
				node := util.BuildNode("node-0",
					api.BuildResourceList("64", "256Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)
				if err := tf.MockCache.AddOrUpdateNode(node); err != nil {
					t.Fatalf("AddOrUpdateNode failed: %v", err)
				}
			}

			cycle := 0
			// schedule submits one pod and runs scheduling cycles, on the workers in
			// turn, until the pod is bound or maxAttempts cycles have been spent.
			// It returns the number of cycles used, or 0 when the pod was not bound.
			schedule := func(name string) int {
				pod := util.BuildPod("default", name, "", v1.PodPending,
					api.BuildResourceList("1", "1G"), "", nil, nil)
				tf.MockCache.AddTaskInfo(api.NewTaskInfo(pod))
				tf.SchedulingQueue.Add(klog.Background(), pod)

				for attempt := 1; attempt <= maxAttempts; attempt++ {
					fwk := tf.Frameworks[cycle%tt.workers]
					workerIdx := cycle % tt.workers
					cycle++

					queue := fwk.Cache.SchedulingQueue()
					podInfo, err := queue.Pop(klog.Background())
					if err != nil {
						t.Fatalf("Pop failed: %v", err)
					}
					task, exist := fwk.Cache.GetTaskInfo(api.TaskID(podInfo.Pod.UID))
					if !exist {
						t.Fatalf("task %s not found in cache", podInfo.Pod.UID)
					}
					schedCtx := &agentapi.SchedulingContext{Task: task, QueuedPodInfo: podInfo}

					if err := fwk.Cache.UpdateSnapshot(fwk.GetSnapshot()); err != nil {
						t.Fatalf("UpdateSnapshot failed: %v", err)
					}
					fwk.Cache.OnWorkerStartSchedulingCycle(workerIdx, schedCtx)
					for _, action := range fwk.Actions {
						action.Execute(fwk, schedCtx)
					}
					fwk.Cache.OnWorkerEndSchedulingCycle(workerIdx)
					fwk.ClearCycleState()

					select {
					case result := <-tf.MockCache.ConflictAwareBinder.BindCheckChannel:
						tf.MockCache.ConflictAwareBinder.CheckAndBindPod(result)
					default:
						t.Fatalf("pod %s: no schedule result, the pod did not pass predicates", name)
					}

					select {
					case <-tf.MockCache.BindFlowChannel:
						return attempt
					default:
						// Bind conflict: the binder put the pod back into the queue.
					}
				}
				return 0
			}

			addNode()
			for i := 0; i < tt.podsBefore; i++ {
				if used := schedule(fmt.Sprintf("before-%d", i)); used == 0 {
					t.Fatalf("pod before-%d was not bound in %d cycles", i, maxAttempts)
				}
			}

			if err := tf.MockCache.RemoveNode("node-0"); err != nil {
				t.Fatalf("RemoveNode failed: %v", err)
			}
			addNode()

			bound := 0
			for i := 0; i < tt.podsAfter; i++ {
				used := schedule(fmt.Sprintf("after-%d", i))
				if used == 0 {
					t.Errorf("pod after-%d was not bound to the node in %d scheduling cycles", i, maxAttempts)
					// The pod is still in the queue; later pods would be popped behind it.
					break
				}
				bound++
				t.Logf("pod after-%d bound after %d cycle(s)", i, used)
			}
			t.Logf("EVIDENCE workers=%d podsBefore=%d bound_after_readd=%d of %d", tt.workers, tt.podsBefore, bound, tt.podsAfter)
		})
	}
}
