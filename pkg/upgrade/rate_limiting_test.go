/*
Copyright 2022 NVIDIA CORPORATION & AFFILIATES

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

package upgrade

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type recordingPodManager struct {
	PodManager
	daemonsetRevision string
	scheduled         []*corev1.Pod
}

func (m *recordingPodManager) SchedulePodsRestart(_ context.Context, pods []*corev1.Pod) error {
	m.scheduled = pods
	return nil
}

func (m *recordingPodManager) GetPodControllerRevisionHash(pod *corev1.Pod) (string, error) {
	return pod.Labels[PodControllerRevisionHashLabelKey], nil
}

func (m *recordingPodManager) GetDaemonsetControllerRevisionHash(
	_ context.Context, _ *appsv1.DaemonSet) (string, error) {
	return m.daemonsetRevision, nil
}

type noopSafeDriverLoadManager struct{}

func (noopSafeDriverLoadManager) IsWaitingForSafeDriverLoad(context.Context, *corev1.Node) (bool, error) {
	return false, nil
}

func (noopSafeDriverLoadManager) UnblockLoading(context.Context, *corev1.Node) error {
	return nil
}

func newPodRestartManager(t *testing.T, maxParallelUpgrades int) (*CommonUpgradeManagerImpl, *recordingPodManager) {
	t.Helper()
	podManager := &recordingPodManager{}
	return &CommonUpgradeManagerImpl{
		Log:                 logr.Discard(),
		K8sClient:           fake.NewClientBuilder().WithScheme(Scheme).Build(),
		PodManager:          podManager,
		maxParallelUpgrades: maxParallelUpgrades,
	}, podManager
}

type staleReadCacheClient struct {
	client.Client
	staleReads int
}

func (c *staleReadCacheClient) Get(
	ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	if c.staleReads > 0 {
		c.staleReads--
		return nil
	}
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	return nil
}

// newOrphanPodRestartState builds PodRestartRequired nodes with orphaned pods, which
// skip the DaemonSet revision hash comparison and go straight to the deletion decision.
func newOrphanPodRestartState(nodes int, terminating map[int]bool) *ClusterUpgradeState {
	state := NewClusterUpgradeState()
	for i := 0; i < nodes; i++ {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("driver-pod-%d", i),
			Namespace: "gpu-operator",
		}}
		if terminating[i] {
			now := metav1.Now()
			pod.DeletionTimestamp = &now
		}
		state.NodeStates[UpgradeStatePodRestartRequired] = append(
			state.NodeStates[UpgradeStatePodRestartRequired],
			&NodeUpgradeState{
				Node:      &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}},
				DriverPod: pod,
			})
	}
	return &state
}

func newManagedNodeState(name, podRevision string, ready bool) *NodeUpgradeState {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "driver-pod-" + name,
			Namespace: "gpu-operator",
			Labels:    map[string]string{PodControllerRevisionHashLabelKey: podRevision},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "nvidia-driver", Ready: ready}},
		},
	}
	return &NodeUpgradeState{
		Node:            &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
		DriverPod:       pod,
		DriverDaemonSet: &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "nvidia-driver"}},
	}
}

func scheduledNames(pods []*corev1.Pod) []string {
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return names
}

func TestProcessPodRestartNodesLimitsDeletionsPerPass(t *testing.T) {
	manager, podManager := newPodRestartManager(t, 2)

	if err := manager.ProcessPodRestartNodes(context.Background(), newOrphanPodRestartState(5, nil)); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := len(podManager.scheduled); got != 2 {
		t.Fatalf("scheduled %d pod deletions, want 2", got)
	}
}

func TestProcessPodRestartNodesCountsRestartingPods(t *testing.T) {
	manager, podManager := newPodRestartManager(t, 2)

	if err := manager.ProcessPodRestartNodes(context.Background(),
		newOrphanPodRestartState(4, map[int]bool{0: true})); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := len(podManager.scheduled); got != 1 {
		t.Fatalf("scheduled %d pod deletions with one pod already restarting, want 1", got)
	}

	if err := manager.ProcessPodRestartNodes(context.Background(),
		newOrphanPodRestartState(4, map[int]bool{0: true, 1: true})); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := len(podManager.scheduled); got != 0 {
		t.Fatalf("scheduled %d pod deletions with all slots busy, want 0", got)
	}
}

func TestProcessPodRestartNodesNeverReschedulesTerminatingPods(t *testing.T) {
	manager, podManager := newPodRestartManager(t, 0)

	if err := manager.ProcessPodRestartNodes(context.Background(),
		newOrphanPodRestartState(3, map[int]bool{1: true})); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	want := []string{"driver-pod-0", "driver-pod-2"}
	if got := scheduledNames(podManager.scheduled); !slices.Equal(got, want) {
		t.Fatalf("scheduled pods %v, want %v", got, want)
	}
}

func TestProcessPodRestartNodesUnlimited(t *testing.T) {
	manager, podManager := newPodRestartManager(t, 0)

	if err := manager.ProcessPodRestartNodes(context.Background(), newOrphanPodRestartState(5, nil)); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := len(podManager.scheduled); got != 5 {
		t.Fatalf("scheduled %d pod deletions in unlimited mode, want 5", got)
	}
}

func TestProcessPodRestartNodesKeepsSlotUntilReplacementReady(t *testing.T) {
	manager, podManager := newPodRestartManager(t, 1)
	podManager.daemonsetRevision = "new"
	manager.SafeDriverLoadManager = noopSafeDriverLoadManager{}

	// node-a was restarted already: its pod has the current revision but is still starting.
	state := NewClusterUpgradeState()
	state.NodeStates[UpgradeStatePodRestartRequired] = []*NodeUpgradeState{
		newManagedNodeState("node-a", "new", false),
		newManagedNodeState("node-b", "old", true),
	}

	if err := manager.ProcessPodRestartNodes(context.Background(), &state); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := len(podManager.scheduled); got != 0 {
		t.Fatalf("scheduled %d pod deletions while the replacement is starting, want 0", got)
	}

	// node-a is ready and leaves the state, so node-b takes the freed slot.
	next := NewClusterUpgradeState()
	next.NodeStates[UpgradeStatePodRestartRequired] = []*NodeUpgradeState{
		newManagedNodeState("node-b", "old", true),
	}

	if err := manager.ProcessPodRestartNodes(context.Background(), &next); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	want := []string{"driver-pod-node-b"}
	if got := scheduledNames(podManager.scheduled); !slices.Equal(got, want) {
		t.Fatalf("scheduled pods %v, want %v", got, want)
	}
}

func TestProcessPodRestartNodesKeepsSlotWhileReplacementIsUnscheduled(t *testing.T) {
	manager, podManager := newPodRestartManager(t, 1)
	podManager.daemonsetRevision = "new"

	// node-a's driver pod was deleted and its replacement has no node yet, so node-a
	// is missing from the snapshot.
	state := NewClusterUpgradeState()
	state.unscheduledDriverPods = 1
	state.NodeStates[UpgradeStatePodRestartRequired] = []*NodeUpgradeState{
		newManagedNodeState("node-b", "old", true),
	}

	if err := manager.ProcessPodRestartNodes(context.Background(), &state); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := len(podManager.scheduled); got != 0 {
		t.Fatalf("scheduled %d pod deletions while the replacement waits for a node, want 0", got)
	}
}

func TestProcessPodRestartNodesWaitsForDeletionInCache(t *testing.T) {
	manager, podManager := newPodRestartManager(t, 1)
	podManager.daemonsetRevision = "new"
	manager.SafeDriverLoadManager = noopSafeDriverLoadManager{}

	nodeA := newManagedNodeState("node-a", "old", true)
	nodeB := newManagedNodeState("node-b", "old", true)
	manager.K8sClient = &staleReadCacheClient{
		Client: fake.NewClientBuilder().WithScheme(Scheme).WithObjects(nodeA.DriverPod.DeepCopy()).Build(),
		staleReads: 1,
	}

	state := NewClusterUpgradeState()
	state.NodeStates[UpgradeStatePodRestartRequired] = []*NodeUpgradeState{nodeA, nodeB}
	if err := manager.ProcessPodRestartNodes(context.Background(), &state); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := scheduledNames(podManager.scheduled); !slices.Equal(got, []string{"driver-pod-node-a"}) {
		t.Fatalf("scheduled pods %v, want [driver-pod-node-a]", got)
	}

	cachedNodeA := *nodeA
	cachedPod := &corev1.Pod{}
	err := manager.K8sClient.Get(context.Background(),
		types.NamespacedName{Namespace: nodeA.DriverPod.Namespace, Name: nodeA.DriverPod.Name}, cachedPod)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	cachedNodeA.DriverPod = cachedPod

	next := NewClusterUpgradeState()
	next.NodeStates[UpgradeStatePodRestartRequired] = []*NodeUpgradeState{&cachedNodeA, nodeB}
	if err := manager.ProcessPodRestartNodes(context.Background(), &next); err != nil {
		t.Fatalf("ProcessPodRestartNodes() error = %v", err)
	}
	if got := len(podManager.scheduled); got != 0 {
		t.Fatalf("scheduled %d pod deletions before the cache showed the first one, want 0", got)
	}
}

func TestBuildStateCountsUnscheduledDriverPods(t *testing.T) {
	const namespace = "gpu-operator"
	labels := map[string]string{"app": "nvidia-driver"}
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "nvidia-driver", Namespace: namespace, UID: "ds-uid", Labels: labels},
		Status:     appsv1.DaemonSetStatus{DesiredNumberScheduled: 1},
	}
	replacement := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "nvidia-driver-replacement",
			Namespace:       namespace,
			Labels:          labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	orphan := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "orphan", Namespace: namespace, Labels: labels},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	manager := &ClusterUpgradeStateManagerImpl{CommonUpgradeManagerImpl: &CommonUpgradeManagerImpl{
		Log:       logr.Discard(),
		K8sClient: fake.NewClientBuilder().WithScheme(Scheme).WithObjects(ds, replacement, orphan).Build(),
	}}

	state, err := manager.BuildState(context.Background(), namespace, labels)
	if err != nil {
		t.Fatalf("BuildState() error = %v", err)
	}
	if state.unscheduledDriverPods != 1 {
		t.Fatalf("unscheduledDriverPods = %d, want 1", state.unscheduledDriverPods)
	}
}
