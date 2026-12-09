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

package upgrade_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/stretchr/testify/mock"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	maintenancev1alpha1 "github.com/Mellanox/maintenance-operator/api/v1alpha1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/NVIDIA/k8s-operator-libs/api/upgrade/v1alpha1"
	"github.com/NVIDIA/k8s-operator-libs/pkg/upgrade"
	"github.com/NVIDIA/k8s-operator-libs/pkg/upgrade/mocks"
)

var (
	stateManager          *upgrade.ClusterUpgradeStateManagerImpl
	stateManagerInterface upgrade.ClusterUpgradeStateManager
	opts                  upgrade.StateOptions
)

// fakeSafeDriverLoadManager lets tests control the result of the safe driver load check,
// including the error path that the default annotation-based implementation never returns.
type fakeSafeDriverLoadManager struct {
	waiting bool
	err     error
}

func (f *fakeSafeDriverLoadManager) IsWaitingForSafeDriverLoad(_ context.Context, _ *corev1.Node) (bool, error) {
	return f.waiting, f.err
}

func (f *fakeSafeDriverLoadManager) UnblockLoading(_ context.Context, _ *corev1.Node) error {
	return nil
}

var _ = Describe("UpgradeStateManager tests", func() {
	var id string

	BeforeEach(func() {
		var err error
		id = randSeq(5)
		opts := upgrade.StateOptions{}
		// Create new ClusterUpgradeStateManagerImpl using mocked managers initialized in BeforeSuite()
		stateManagerInterface, err = upgrade.NewClusterUpgradeStateManager(log, k8sConfig, k8sClient,
			eventRecorder, opts)
		Expect(err).NotTo(HaveOccurred())

		stateManager, _ = stateManagerInterface.(*upgrade.ClusterUpgradeStateManagerImpl)
		stateManager.NodeUpgradeStateProvider = &nodeUpgradeStateProvider
		stateManager.DrainManager = &drainManager
		stateManager.CordonManager = &cordonManager
		stateManager.PodManager = &podManager
		stateManager.ValidationManager = &validationManager

		testRequestorID = PrimaryTestRequestorID
	})

	AfterEach(func() {
		By("Cleanup NodeMaintenance resources")
		Eventually(func() bool {
			nodes := &corev1.NodeList{}
			err := k8sClient.List(testCtx, nodes)
			if err != nil && k8serrors.IsNotFound(err) {
				return true
			}
			Expect(err).NotTo(HaveOccurred())
			if len(nodes.Items) == 0 {
				return true
			}
			Expect(err).NotTo(HaveOccurred())
			for _, item := range nodes.Items {
				err = k8sClient.Delete(testCtx, &item)
				if err != nil && k8serrors.IsNotFound(err) {
					err = nil
				}
				Expect(err).NotTo(HaveOccurred())
			}
			return false
		}).WithTimeout(10 * time.Second).WithPolling(1 * 500 * time.Millisecond).Should(BeTrue())

		Eventually(func() bool {
			nms := &maintenancev1alpha1.NodeMaintenanceList{}
			err := k8sClient.List(testCtx, nms)
			if err != nil && k8serrors.IsNotFound(err) {
				return true
			}
			Expect(err).NotTo(HaveOccurred())
			if len(nms.Items) == 0 {
				return true
			}
			Expect(err).NotTo(HaveOccurred())
			for _, item := range nms.Items {
				err = removeFinalizersOrDelete(testCtx, &item)
				Expect(err).NotTo(HaveOccurred())
			}
			return false
		}).WithTimeout(10 * time.Second).WithPolling(1 * 500 * time.Millisecond).Should(BeTrue())
	})

	Describe("BuildState", func() {
		var namespace *corev1.Namespace

		BeforeEach(func() {
			namespace = createNamespace(fmt.Sprintf("namespace-%s", id))
		})

		It("should not fail when no pods exist", func() {
			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, map[string]string{"foo": "bar"})
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates)).To(Equal(0))
		})

		It("should process running daemonset pods without error", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{
					APIVersion: "apps/v1",
					Kind:       "DaemonSet",
					Name:       ds.Name,
					UID:        ds.UID,
				}).
				Create()

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates)).To(Equal(1))
		})

		It("should not process daemonset pods which have not been scheduled yet", func() {
			selector := map[string]string{"foo": "bar"}
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			pod := NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, "").
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{
					APIVersion: "apps/v1",
					Kind:       "DaemonSet",
					Name:       ds.Name,
					UID:        ds.UID,
				}).
				Create()
			pod.Status.Phase = corev1.PodPending
			err := updatePodStatus(pod)
			Expect(err).To(Succeed())

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates)).To(Equal(0))
			Expect(upgradeState.NodesWithMissingDriverPods[ds.UID]).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesInProgress(upgradeState)).To(Equal(1))
		})

		It("should build state when a daemonset pod is misscheduled (desired below pod count)", func() {
			// A NotReady node leaves DesiredNumberScheduled while its pod keeps running.
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(0).
				WithNumberMisscheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{
					APIVersion: "apps/v1",
					Kind:       "DaemonSet",
					Name:       ds.Name,
					UID:        ds.UID,
				}).
				Create()

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates)).To(Equal(1))
			Expect(upgradeState.TotalNodesWithMissingDriverPods()).To(Equal(0))
		})

		It("should build state when a daemonset pod is missing (desired above pod count)", func() {
			// A deleted pod that the DaemonSet controller has not recreated yet.
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(2).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{
					APIVersion: "apps/v1",
					Kind:       "DaemonSet",
					Name:       ds.Name,
					UID:        ds.UID,
				}).
				Create()

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates)).To(Equal(1))
			Expect(len(upgradeState.NodeStates[""])).To(Equal(1))
			// The node without a pod is invisible, so it is held as in progress and unavailable.
			Expect(upgradeState.NodesWithMissingDriverPods[ds.UID]).To(Equal(1))
			Expect(upgradeState.DriverDaemonSets[ds.UID]).NotTo(BeNil())
			Expect(stateManagerInterface.GetTotalManagedNodes(upgradeState)).To(Equal(2))
			Expect(stateManagerInterface.GetUpgradesInProgress(upgradeState)).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 2, 2)).To(Equal(1))
			// With maxUnavailable 1 the missing node already fills the unavailable budget.
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 2, 1)).To(Equal(0))
		})

		It("should count a missing node even when another node has a terminating pod and its replacement", func() {
			selector := map[string]string{"foo": "bar"}
			nodeA := createNode(fmt.Sprintf("node-a-%s", id))
			_ = createNode(fmt.Sprintf("node-b-%s", id))
			nodeC := createNode(fmt.Sprintf("node-c-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(3).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			owner := v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID}
			old := NewPod(fmt.Sprintf("pod-a-old-%s", id), namespace.Name, nodeA.Name).
				WithLabels(selector).WithOwnerReference(owner).WithFinalizers([]string{"test/hold"}).Create()
			_ = NewPod(fmt.Sprintf("pod-a-new-%s", id), namespace.Name, nodeA.Name).
				WithLabels(selector).WithOwnerReference(owner).Create()
			_ = NewPod(fmt.Sprintf("pod-c-%s", id), namespace.Name, nodeC.Name).
				WithLabels(selector).WithOwnerReference(owner).Create()
			Expect(k8sClient.Delete(testCtx, old)).To(Succeed())

			// Three pods for three desired, but node B has none: the deficit must be 1.
			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates[""])).To(Equal(2))
			Expect(upgradeState.NodesWithMissingDriverPods[ds.UID]).To(Equal(1))
			Expect(stateManagerInterface.GetTotalManagedNodes(upgradeState)).To(Equal(3))
			Expect(stateManagerInterface.GetUpgradesInProgress(upgradeState)).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 2, 3)).To(Equal(1))

			current := &corev1.Pod{}
			Expect(k8sClient.Get(testCtx, client.ObjectKeyFromObject(old), current)).To(Succeed())
			patch := client.MergeFrom(current.DeepCopy())
			current.Finalizers = nil
			Expect(k8sClient.Patch(testCtx, current, patch)).To(Succeed())
		})

		It("should not let a misscheduled pod cover a desired node that has no pod", func() {
			// Node D is NotReady: its pod is misscheduled and it left the desired count.
			// Node A's replacement pod is not bound yet. Node B is healthy.
			selector := map[string]string{"foo": "bar"}
			nodeB := createNode(fmt.Sprintf("node-b-%s", id))
			nodeD := createNode(fmt.Sprintf("node-d-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(2).
				WithNumberMisscheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			owner := v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID}
			_ = NewPod(fmt.Sprintf("pod-b-%s", id), namespace.Name, nodeB.Name).WithLabels(selector).WithOwnerReference(owner).Create()
			_ = NewPod(fmt.Sprintf("pod-d-%s", id), namespace.Name, nodeD.Name).WithLabels(selector).WithOwnerReference(owner).Create()
			unbound := NewPod(fmt.Sprintf("pod-a-%s", id), namespace.Name, "").WithLabels(selector).WithOwnerReference(owner).Create()
			unbound.Status.Phase = corev1.PodPending
			Expect(updatePodStatus(unbound)).To(Succeed())

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates[""])).To(Equal(2))
			Expect(upgradeState.NodesWithMissingDriverPods[ds.UID]).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesInProgress(upgradeState)).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 1, 3)).To(Equal(0))
		})

		It("should not count a missing pod for a node that still runs an orphaned pod", func() {
			// Migration case: the orphan holds the node, the new DaemonSet's pod cannot bind
			// until it is gone. The node is already in NodeStates through the orphan.
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			owner := v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID}
			_ = NewPod(fmt.Sprintf("pod-orphan-%s", id), namespace.Name, node.Name).WithLabels(selector).Create()
			unbound := NewPod(fmt.Sprintf("pod-new-%s", id), namespace.Name, "").
				WithLabels(selector).
				WithOwnerReference(owner).
				WithDaemonSetNodeAffinity(node.Name).
				Create()
			unbound.Status.Phase = corev1.PodPending
			Expect(updatePodStatus(unbound)).To(Succeed())

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates[""])).To(Equal(1))
			Expect(upgradeState.NodeStates[""][0].IsOrphanedPod()).To(BeTrue())
			Expect(upgradeState.TotalNodesWithMissingDriverPods()).To(Equal(0))
			Expect(stateManagerInterface.GetTotalManagedNodes(upgradeState)).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 1, 1)).To(Equal(1))
		})

		It("should count a missing pod for an orphan node until a pending pod targets the node", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			owner := v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID}
			_ = NewPod(fmt.Sprintf("pod-orphan-%s", id), namespace.Name, node.Name).WithLabels(selector).Create()

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(upgradeState.NodesWithMissingDriverPods[ds.UID]).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 1, 10)).To(Equal(0))

			replacement := NewPod(fmt.Sprintf("pod-new-%s", id), namespace.Name, "").
				WithLabels(selector).
				WithOwnerReference(owner).
				WithDaemonSetNodeAffinity(node.Name).
				Create()
			replacement.Status.Phase = corev1.PodPending
			Expect(updatePodStatus(replacement)).To(Succeed())

			upgradeState, err = stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(upgradeState.TotalNodesWithMissingDriverPods()).To(Equal(0))
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 1, 10)).To(Equal(1))
		})

		It("should not count the orphan node only for the DaemonSet whose Pending pod waits for it", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			dsA := NewDaemonSet(fmt.Sprintf("ds-a-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			dsB := NewDaemonSet(fmt.Sprintf("ds-b-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(2).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			_ = NewPod(fmt.Sprintf("pod-orphan-%s", id), namespace.Name, node.Name).WithLabels(selector).Create()
			replacement := NewPod(fmt.Sprintf("pod-new-%s", id), namespace.Name, "").
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: dsA.Name, UID: dsA.UID}).
				WithDaemonSetNodeAffinity(node.Name).
				Create()
			replacement.Status.Phase = corev1.PodPending
			Expect(updatePodStatus(replacement)).To(Succeed())

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(upgradeState.NodesWithMissingDriverPods).NotTo(HaveKey(dsA.UID))
			Expect(upgradeState.NodesWithMissingDriverPods[dsB.UID]).To(Equal(2))
		})

		It("should let the orphan node start with a small maxParallel while another DaemonSet misses a node", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			dsA := NewDaemonSet(fmt.Sprintf("ds-a-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			dsB := NewDaemonSet(fmt.Sprintf("ds-b-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			_ = NewPod(fmt.Sprintf("pod-orphan-%s", id), namespace.Name, node.Name).WithLabels(selector).Create()
			replacement := NewPod(fmt.Sprintf("pod-new-%s", id), namespace.Name, "").
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: dsA.Name, UID: dsA.UID}).
				WithDaemonSetNodeAffinity(node.Name).
				Create()
			replacement.Status.Phase = corev1.PodPending
			Expect(updatePodStatus(replacement)).To(Succeed())

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(upgradeState.NodesWithMissingDriverPods).To(Equal(map[types.UID]int{dsB.UID: 1}))
			Expect(stateManagerInterface.GetUpgradesInProgress(upgradeState)).To(Equal(1))
			Expect(stateManagerInterface.GetUpgradesAvailable(upgradeState, 2, 10)).To(Equal(1))
		})

		It("should attribute missing nodes to their own DaemonSet", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			dsFull := NewDaemonSet(fmt.Sprintf("ds-full-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			dsShort := NewDaemonSet(fmt.Sprintf("ds-short-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(2).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: dsFull.Name, UID: dsFull.UID}).
				Create()

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(upgradeState.NodesWithMissingDriverPods[dsFull.UID]).To(Equal(0))
			Expect(upgradeState.NodesWithMissingDriverPods[dsShort.UID]).To(Equal(2))
			Expect(upgradeState.TotalNodesWithMissingDriverPods()).To(Equal(2))
			Expect(stateManagerInterface.GetTotalManagedNodes(upgradeState)).To(Equal(3))
		})

		It("should keep one state per node when a terminating pod and its replacement coexist", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(map[string]string{"foo": "bar"}).
				Create()
			owner := v1.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID}
			// The old pod's name sorts first, so that BuildState sees it first and must replace it.
			old := NewPod(fmt.Sprintf("pod-1-old-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				WithOwnerReference(owner).
				WithFinalizers([]string{"test/hold"}).
				Create()
			replacement := NewPod(fmt.Sprintf("pod-2-new-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				WithOwnerReference(owner).
				Create()
			// The finalizer keeps the old pod around with a deletion timestamp.
			Expect(k8sClient.Delete(testCtx, old)).To(Succeed())

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates[""])).To(Equal(1))
			Expect(upgradeState.NodeStates[""][0].DriverPod.Name).To(Equal(replacement.Name))
			Expect(upgradeState.TotalNodesWithMissingDriverPods()).To(Equal(0))
			Expect(stateManagerInterface.GetTotalManagedNodes(upgradeState)).To(Equal(1))

			// Release the finalizer so cleanup can remove the old pod.
			current := &corev1.Pod{}
			Expect(k8sClient.Get(testCtx, client.ObjectKeyFromObject(old), current)).To(Succeed())
			patch := client.MergeFrom(current.DeepCopy())
			current.Finalizers = nil
			Expect(k8sClient.Patch(testCtx, current, patch)).To(Succeed())
		})

		It("should keep a running orphaned pod over a DaemonSet pod on the same node", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).WithLabels(selector).Create()
			owned := NewPod(fmt.Sprintf("pod-owned-%s", id), namespace.Name, node.Name).WithLabels(selector).
				WithOwnerReference(*v1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))).Create()
			orphan := NewPod(fmt.Sprintf("pod-orphan-%s", id), namespace.Name, node.Name).WithLabels(selector).
				WithFinalizers([]string{"test/hold"}).Create()

			state, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(state.NodeStates[""]).To(HaveLen(1))
			Expect(state.NodeStates[""][0].DriverPod.Name).To(Equal(orphan.Name))
			Expect(state.TotalNodesWithMissingDriverPods()).To(Equal(0))

			Expect(k8sClient.Delete(testCtx, orphan)).To(Succeed())
			state, err = stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(state.NodeStates[""]).To(HaveLen(1))
			Expect(state.NodeStates[""][0].DriverPod.Name).To(Equal(owned.Name))
			Expect(state.TotalNodesWithMissingDriverPods()).To(Equal(0))

			current := &corev1.Pod{}
			Expect(k8sClient.Get(testCtx, client.ObjectKeyFromObject(orphan), current)).To(Succeed())
			patch := client.MergeFrom(current.DeepCopy())
			current.Finalizers = nil
			Expect(k8sClient.Patch(testCtx, current, patch)).To(Succeed())
		})

		It("should process orphaned pods without error", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				Create()

			upgradeState, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates)).To(Equal(1))
			Expect(upgradeState.NodeStates[""][0].IsOrphanedPod()).To(BeTrue())
		})

		It("should filter DaemonSets while preserving orphaned pods", func() {
			selector := map[string]string{"foo": "bar"}
			selected := NewDaemonSet("selected", namespace.Name, selector).
				WithDesiredNumberScheduled(1).WithLabels(selector).Create()
			// Another caller's DaemonSet that misses the pod of one desired node.
			excluded := NewDaemonSet("excluded", namespace.Name, selector).
				WithDesiredNumberScheduled(2).WithLabels(selector).Create()
			for _, ds := range []*appsv1.DaemonSet{selected, excluded} {
				node := createNode(fmt.Sprintf("node-%s-%s", ds.Name, id))
				NewPod(ds.Name, namespace.Name, node.Name).WithLabels(selector).
					WithOwnerReference(*v1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))).Create()
			}
			orphanNode := createNode(fmt.Sprintf("node-orphan-%s", id))
			NewPod("orphan", namespace.Name, orphanNode.Name).WithLabels(selector).Create()
			keepSelected := func(ds *appsv1.DaemonSet) bool { return ds.UID == selected.UID }
			podNames := func(state *upgrade.ClusterUpgradeState) []string {
				var pods []string
				for _, nodeState := range state.NodeStates[""] {
					pods = append(pods, nodeState.DriverPod.Name)
				}
				return pods
			}

			state, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector, nil, keepSelected)
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(state)).To(ConsistOf("selected", "orphan"))
			Expect(state.NodesWithMissingDriverPods).To(BeEmpty())

			// Filtering is per call: omitted and nil filters include every matching DaemonSet.
			for _, filters := range [][]upgrade.DaemonSetFilter{nil, {nil}} {
				state, err = stateManagerInterface.BuildState(testCtx, namespace.Name, selector, filters...)
				Expect(err).NotTo(HaveOccurred())
				Expect(podNames(state)).To(ConsistOf("selected", "excluded", "orphan"))
				Expect(state.NodesWithMissingDriverPods).To(Equal(map[types.UID]int{excluded.UID: 1}))
			}

			state, err = stateManagerInterface.BuildState(testCtx, namespace.Name, selector,
				keepSelected, func(*appsv1.DaemonSet) bool { return false })
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(state)).To(ConsistOf("orphan"))
			Expect(state.NodesWithMissingDriverPods).To(BeEmpty())

			// Selected DaemonSets still count their missing pods.
			selected.Status.DesiredNumberScheduled = 2
			Expect(k8sClient.Status().Update(testCtx, selected)).To(Succeed())
			state, err = stateManagerInterface.BuildState(testCtx, namespace.Name, selector, keepSelected)
			Expect(err).NotTo(HaveOccurred())
			Expect(state.NodesWithMissingDriverPods).To(Equal(map[types.UID]int{selected.UID: 1}))
		})

		It("should skip a driver pod whose node does not exist and not count it for a desired node", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(2).WithLabels(selector).Create()
			owner := *v1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))
			NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(selector).WithOwnerReference(owner).Create()
			NewPod(fmt.Sprintf("pod-deleted-node-%s", id), namespace.Name, fmt.Sprintf("deleted-node-%s", id)).
				WithLabels(selector).WithOwnerReference(owner).Create()
			stateManager.NodeUpgradeStateProvider = upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)

			state, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(state.NodeStates[""]).To(HaveLen(1))
			Expect(state.NodeStates[""][0].Node.Name).To(Equal(node.Name))
			Expect(state.NodesWithMissingDriverPods).To(Equal(map[types.UID]int{ds.UID: 1}))
		})

		It("should set UntoleratedTaint only for nodes in upgrade-required and pod-restart-required", func() {
			selector := map[string]string{"foo": "bar"}
			taint := corev1.Taint{Key: "example.com/remediation", Effect: corev1.TaintEffectNoSchedule}
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(0).WithNumberMisscheduled(3).WithLabels(selector).Create()
			for _, upgradeState := range []string{upgrade.UpgradeStateUpgradeRequired,
				upgrade.UpgradeStatePodRestartRequired, upgrade.UpgradeStateDone} {
				node := NewNode(fmt.Sprintf("%s-%s", upgradeState, id)).WithUpgradeState(upgradeState).Create()
				setNodeTaints(node, taint)
				NewPod(node.Name, namespace.Name, node.Name).WithLabels(selector).
					WithOwnerReference(*v1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))).Create()
			}
			orphanNode := NewNode(fmt.Sprintf("orphan-%s", id)).WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Create()
			setNodeTaints(orphanNode, taint)
			NewPod(orphanNode.Name, namespace.Name, orphanNode.Name).WithLabels(selector).Create()

			state, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(state.NodesWithMissingDriverPods).To(BeEmpty())
			upgradeRequired := state.NodeStates[upgrade.UpgradeStateUpgradeRequired]
			Expect(upgradeRequired).To(HaveLen(2))
			for _, nodeState := range upgradeRequired {
				if nodeState.IsOrphanedPod() {
					Expect(nodeState.UntoleratedTaint).To(BeNil())
				} else {
					Expect(nodeState.UntoleratedTaint).To(HaveField("Key", taint.Key))
				}
			}
			Expect(state.NodeStates[upgrade.UpgradeStatePodRestartRequired]).To(HaveLen(1))
			Expect(state.NodeStates[upgrade.UpgradeStatePodRestartRequired][0].UntoleratedTaint).
				To(HaveField("Key", taint.Key))
			Expect(state.NodeStates[upgrade.UpgradeStateDone]).To(HaveLen(1))
			Expect(state.NodeStates[upgrade.UpgradeStateDone][0].UntoleratedTaint).To(BeNil())
		})

		It("should use the template tolerations and the DaemonSet default tolerations, not the current pod's", func() {
			selector := map[string]string{"foo": "bar"}
			toleration := func(taint corev1.Taint) corev1.Toleration {
				return corev1.Toleration{Key: taint.Key, Operator: corev1.TolerationOpExists, Effect: taint.Effect}
			}
			templateTaint := corev1.Taint{Key: "example.com/template", Effect: corev1.TaintEffectNoSchedule}
			// The DaemonSet controller adds a toleration for this taint to every pod that it creates.
			defaultTaint := corev1.Taint{Key: corev1.TaintNodeUnschedulable, Effect: corev1.TaintEffectNoSchedule}
			// The current pod tolerates this taint, but the template no longer does.
			removedTaint := corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule}
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).WithLabels(selector)
			ds.Spec.Template.Spec.Tolerations = []corev1.Toleration{toleration(templateTaint)}
			owner := *v1.NewControllerRef(ds.Create(), appsv1.SchemeGroupVersion.WithKind("DaemonSet"))
			node := NewNode(fmt.Sprintf("node-%s", id)).WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Create()
			setNodeTaints(node, templateTaint, defaultTaint, removedTaint)
			pod := NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).WithLabels(selector).
				WithOwnerReference(owner)
			pod.Spec.Tolerations = []corev1.Toleration{toleration(defaultTaint), toleration(removedTaint)}
			pod.Create()

			state, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(state.NodeStates[upgrade.UpgradeStateUpgradeRequired]).To(HaveLen(1))
			// BuildState reports the first untolerated taint, so the first two taints are tolerated.
			Expect(state.NodeStates[upgrade.UpgradeStateUpgradeRequired][0].UntoleratedTaint).
				To(HaveField("Key", removedTaint.Key))
		})

		Context("with ApplyState and a tainted node", func() {
			var (
				selector    map[string]string
				taintedNode *corev1.Node
				taintedPod  *corev1.Pod
				deletedPods []string
			)
			policy := &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true, MaxParallelUpgrades: 1}

			BeforeEach(func() {
				selector = map[string]string{"foo": "bar"}
				deletedPods = nil
				// The tainted node left the desired count, and its pod is misscheduled.
				ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
					WithDesiredNumberScheduled(1).WithNumberMisscheduled(1).WithLabels(selector).Create()
				owner := *v1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))
				outdatedLabels := map[string]string{
					"foo": "bar", upgrade.PodControllerRevisionHashLabelKey: "test-hash-outdated"}

				taintedNode = NewNode(fmt.Sprintf("tainted-%s", id)).
					WithUpgradeState(upgrade.UpgradeStatePodRestartRequired).Unschedulable(true).Create()
				setNodeTaints(taintedNode, corev1.Taint{Key: "example.com/remediation", Effect: corev1.TaintEffectNoSchedule})
				taintedPod = NewPod("tainted-pod", namespace.Name, taintedNode.Name).
					WithLabels(outdatedLabels).WithOwnerReference(owner).Create()

				freeNode := NewNode(fmt.Sprintf("free-%s", id)).
					WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Create()
				setNodeTaints(freeNode)
				NewPod("free-pod", namespace.Name, freeNode.Name).WithLabels(outdatedLabels).WithOwnerReference(owner).Create()

				podManagerMock := &mocks.PodManager{}
				podManagerMock.On("SchedulePodsRestart", mock.Anything, mock.Anything).
					Return(func(_ context.Context, pods []*corev1.Pod) error {
						for _, pod := range pods {
							deletedPods = append(deletedPods, pod.Name)
						}
						return nil
					})
				podManagerMock.On("GetPodControllerRevisionHash", mock.Anything).
					Return(func(pod *corev1.Pod) string {
						return pod.Labels[upgrade.PodControllerRevisionHashLabelKey]
					}, func(*corev1.Pod) error { return nil })
				podManagerMock.On("GetDaemonsetControllerRevisionHash", mock.Anything, mock.Anything).
					Return("test-hash-12345", nil)
				stateManager.PodManager = podManagerMock
			})

			It("should not delete the driver pod and should start the upgrade on another node", func() {
				state, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
				Expect(err).NotTo(HaveOccurred())
				// The tainted node waits for an outside change, so it does not use a parallel upgrade slot.
				Expect(stateManagerInterface.GetUpgradesInProgress(state)).To(Equal(0))
				Expect(stateManager.GetCurrentUnavailableNodes(state)).To(Equal(1))
				Expect(stateManagerInterface.ApplyState(testCtx, state, policy)).To(Succeed())

				Expect(deletedPods).To(BeEmpty())
				Expect(getNodeUpgradeState(state.NodeStates[upgrade.UpgradeStatePodRestartRequired][0].Node)).
					To(Equal(upgrade.UpgradeStatePodRestartRequired))
				Expect(getNodeUpgradeState(state.NodeStates[upgrade.UpgradeStateUpgradeRequired][0].Node)).
					To(Equal(upgrade.UpgradeStateCordonRequired))
			})

			It("should delete the driver pod after the taint is removed", func() {
				setNodeTaints(taintedNode)

				state, err := stateManagerInterface.BuildState(testCtx, namespace.Name, selector)
				Expect(err).NotTo(HaveOccurred())
				Expect(stateManagerInterface.ApplyState(testCtx, state, policy)).To(Succeed())

				Expect(deletedPods).To(ConsistOf(taintedPod.Name))
			})
		})

		It("should read through the client passed to the constructor", func() {
			selector := map[string]string{"foo": "bar"}
			node := createNode(fmt.Sprintf("node-%s", id))
			ds := NewDaemonSet(fmt.Sprintf("ds-%s", id), namespace.Name, selector).
				WithDesiredNumberScheduled(1).
				WithLabels(selector).
				Create()
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(selector).
				WithOwnerReference(v1.OwnerReference{
					APIVersion: "apps/v1",
					Kind:       "DaemonSet",
					Name:       ds.Name,
					UID:        ds.UID,
				}).
				Create()

			c, err := client.NewWithWatch(k8sConfig, client.Options{Scheme: upgrade.Scheme})
			Expect(err).NotTo(HaveOccurred())
			reads := map[string]int{}
			countingClient := interceptor.NewClient(c, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
					opts ...client.GetOption) error {
					reads[fmt.Sprintf("%T", obj)]++
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList,
					opts ...client.ListOption) error {
					reads[fmt.Sprintf("%T", list)]++
					return c.List(ctx, list, opts...)
				},
			})
			manager, err := upgrade.NewClusterUpgradeStateManager(log, k8sConfig, countingClient,
				eventRecorder, upgrade.StateOptions{})
			Expect(err).NotTo(HaveOccurred())

			upgradeState, err := manager.BuildState(testCtx, namespace.Name, selector)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(upgradeState.NodeStates)).To(Equal(1))
			Expect(reads).To(HaveKeyWithValue("*v1.DaemonSetList", BeNumerically(">", 0)))
			Expect(reads).To(HaveKeyWithValue("*v1.PodList", BeNumerically(">", 0)))
			Expect(reads).To(HaveKeyWithValue("*v1.Node", BeNumerically(">", 0)))
		})
		It("should return an error when the client is nil", func() {
			_, err := upgrade.NewClusterUpgradeStateManager(log, k8sConfig, nil, eventRecorder, upgrade.StateOptions{})
			Expect(err).To(HaveOccurred())
		})
	})

	Describe("ApplyState", func() {

		It("UpgradeStateManager should fail on nil currentState", func() {
			Expect(stateManagerInterface.ApplyState(testCtx, nil, &v1alpha1.DriverUpgradePolicySpec{})).ToNot(Succeed())
		})
		It("UpgradeStateManager should not fail on nil upgradePolicy", func() {
			Expect(stateManagerInterface.ApplyState(testCtx, &upgrade.ClusterUpgradeState{}, nil)).To(Succeed())
		})
		It("UpgradeStateManager should move up-to-date nodes to Done and outdated nodes to UpgradeRequired states", func() {
			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			upToDatePod := &corev1.Pod{
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}
			outdatedPod := &corev1.Pod{
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-outadated"}}}

			UnknownToDoneNode := nodeWithUpgradeState("")
			UnknownToUpgradeRequiredNode := nodeWithUpgradeState("")
			DoneToDoneNode := nodeWithUpgradeState(upgrade.UpgradeStateDone)
			DoneToUpgradeRequiredNode := nodeWithUpgradeState(upgrade.UpgradeStateDone)

			clusterState := upgrade.NewClusterUpgradeState()
			unknownNodes := []*upgrade.NodeUpgradeState{
				{Node: UnknownToDoneNode, DriverPod: upToDatePod, DriverDaemonSet: daemonSet},
				{Node: UnknownToUpgradeRequiredNode, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
			}
			doneNodes := []*upgrade.NodeUpgradeState{
				{Node: DoneToDoneNode, DriverPod: upToDatePod, DriverDaemonSet: daemonSet},
				{Node: DoneToUpgradeRequiredNode, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
			}
			clusterState.NodeStates[""] = unknownNodes
			clusterState.NodeStates[upgrade.UpgradeStateDone] = doneNodes

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
			Expect(getNodeUpgradeState(UnknownToDoneNode)).To(Equal(upgrade.UpgradeStateDone))
			Expect(getNodeUpgradeState(UnknownToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			Expect(getNodeUpgradeState(DoneToDoneNode)).To(Equal(upgrade.UpgradeStateDone))
			Expect(getNodeUpgradeState(DoneToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
		})
		It("UpgradeStateManager should move outdated nodes to UpgradeRequired state and annotate node if unschedulable", func() {
			testCtx := context.TODO()

			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			upToDatePod := &corev1.Pod{
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}
			outdatedPod := &corev1.Pod{
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-outdated"}}}

			UnknownToDoneNode := NewNode(fmt.Sprintf("node1-%s", id)).Create()
			UnknownToUpgradeRequiredNode := NewNode(fmt.Sprintf("node2-%s", id)).Unschedulable(true).Create()
			DoneToDoneNode := NewNode(fmt.Sprintf("node3-%s", id)).WithUpgradeState(upgrade.UpgradeStateDone).Create()
			DoneToUpgradeRequiredNode := NewNode(fmt.Sprintf("node4-%s", id)).WithUpgradeState(upgrade.UpgradeStateDone).Unschedulable(true).Create()

			clusterState := upgrade.NewClusterUpgradeState()
			unknownNodes := []*upgrade.NodeUpgradeState{
				{Node: UnknownToDoneNode, DriverPod: upToDatePod, DriverDaemonSet: daemonSet},
				{Node: UnknownToUpgradeRequiredNode, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
			}
			doneNodes := []*upgrade.NodeUpgradeState{
				{Node: DoneToDoneNode, DriverPod: upToDatePod, DriverDaemonSet: daemonSet},
				{Node: DoneToUpgradeRequiredNode, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
			}
			clusterState.NodeStates[""] = unknownNodes
			clusterState.NodeStates[upgrade.UpgradeStateDone] = doneNodes

			provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
			stateManager.NodeUpgradeStateProvider = provider

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
			Expect(getNodeUpgradeState(UnknownToDoneNode)).To(Equal(upgrade.UpgradeStateDone))
			Expect(getNodeUpgradeState(UnknownToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			Expect(getNodeUpgradeState(DoneToDoneNode)).To(Equal(upgrade.UpgradeStateDone))
			Expect(getNodeUpgradeState(DoneToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))

			Expect(isUnschedulableAnnotationPresent(UnknownToUpgradeRequiredNode)).
				To(Equal(true))
			Expect(isUnschedulableAnnotationPresent(DoneToUpgradeRequiredNode)).
				To(Equal(true))
			Expect(isUnschedulableAnnotationPresent(UnknownToDoneNode)).
				To(Equal(false))
			Expect(isUnschedulableAnnotationPresent(DoneToDoneNode)).
				To(Equal(false))

		})
		It("UpgradeStateManager should move up-to-date nodes with safe driver loading annotation "+
			"to UpgradeRequired state", func() {
			testCtx := context.TODO()

			safeLoadAnnotationKey := upgrade.GetUpgradeDriverWaitForSafeLoadAnnotationKey()
			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			upToDatePod := &corev1.Pod{
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}

			waitForSafeLoadNode := NewNode(fmt.Sprintf("node1-%s", id)).
				WithAnnotations(map[string]string{safeLoadAnnotationKey: "true"}).
				Create()
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateDone] = []*upgrade.NodeUpgradeState{{
				Node: waitForSafeLoadNode, DriverPod: upToDatePod, DriverDaemonSet: daemonSet,
			}}

			provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
			stateManager.NodeUpgradeStateProvider = provider

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
			Expect(getNodeUpgradeState(waitForSafeLoadNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
		})
		It("UpgradeStateManager should schedule upgrade on all nodes if maxParallel upgrades is set to 0", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			nodeStates := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
			}

			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = nodeStates

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
				// Unlimited upgrades
				MaxParallelUpgrades: 0,
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for i := range nodeStates {
				state := getNodeUpgradeState(clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired][i].Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(0))
			Expect(stateCount[upgrade.UpgradeStateCordonRequired]).To(Equal(len(nodeStates)))
		})
		It("UpgradeStateManager should start upgrade on limited amount of nodes "+
			"if maxParallel upgrades is less than node count", func() {
			const maxParallelUpgrades = 3

			clusterState := upgrade.NewClusterUpgradeState()
			nodeStates := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
			}

			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = nodeStates

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade:         true,
				MaxParallelUpgrades: maxParallelUpgrades,
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for i := range nodeStates {
				state := getNodeUpgradeState(nodeStates[i].Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(2))
			Expect(stateCount[upgrade.UpgradeStateCordonRequired]).To(Equal(maxParallelUpgrades))
		})
		It("UpgradeStateManager should count a missing driver pod as an upgrade in progress", func() {
			// The upgrade deleted the driver pod of one node, and the DaemonSet controller has not
			// created or bound the new pod yet. That node has no entry in NodeStates.
			for _, tc := range []struct {
				maxParallelUpgrades int
				wantStarted         int
			}{
				{maxParallelUpgrades: 1, wantStarted: 0},
				{maxParallelUpgrades: 2, wantStarted: 1},
			} {
				clusterState := upgrade.NewClusterUpgradeState()
				nodeStates := []*upgrade.NodeUpgradeState{
					{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
					{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				}
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = nodeStates
				clusterState.NodesWithMissingDriverPods["driver-ds"] = 1
				policy := &v1alpha1.DriverUpgradePolicySpec{
					AutoUpgrade:         true,
					MaxParallelUpgrades: tc.maxParallelUpgrades,
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
				started := 0
				for _, nodeState := range nodeStates {
					if getNodeUpgradeState(nodeState.Node) == upgrade.UpgradeStateCordonRequired {
						started++
					}
				}
				Expect(started).To(Equal(tc.wantStarted), "maxParallelUpgrades %d", tc.maxParallelUpgrades)
			}
		})
		It("UpgradeStateManager should not start the upgrade on a node with an untolerated taint", func() {
			taint := &corev1.Taint{Key: "example.com/remediation", Effect: corev1.TaintEffectNoSchedule}
			taintedNode := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
			freeNode := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
			taintedCordonedNode := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
			taintedCordonedNode.Spec.Unschedulable = true
			clusterState := upgrade.NewClusterUpgradeState()
			// The cordoned node comes after the free node, so it is processed when no slot is left.
			// A cordoned node can start without a free slot, but not with an untolerated taint.
			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
				{Node: taintedNode, UntoleratedTaint: taint},
				{Node: freeNode},
				{Node: taintedCordonedNode, UntoleratedTaint: taint},
			}
			policy := &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true, MaxParallelUpgrades: 1}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(taintedNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			Expect(getNodeUpgradeState(freeNode)).To(Equal(upgrade.UpgradeStateCordonRequired))
			Expect(getNodeUpgradeState(taintedCordonedNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
		})
		When("a RestartOnlyPredicate is registered", func() {
			var (
				daemonSet   *appsv1.DaemonSet
				outdatedPod *corev1.Pod
			)
			BeforeEach(func() {
				namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
				daemonSet = NewDaemonSet("driver", namespace, map[string]string{"app": "driver"}).Create()
				// pod revision hash differs from the mocked DS hash ("test-hash-12345") -> out of sync
				outdatedPod = &corev1.Pod{ObjectMeta: v1.ObjectMeta{
					Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-outdated"}}}
			})

			It("cordons the node and routes it to PodRestartRequired when the predicate returns true", func() {
				var gotRunning, gotDesired *corev1.PodSpec
				stateManagerInterface.WithRestartOnlyPredicate(
					func(running, desired *corev1.PodSpec) (bool, error) {
						gotRunning, gotDesired = running, desired
						return true, nil
					})
				localCordonManager := mocks.CordonManager{}
				localCordonManager.On("Cordon", mock.Anything, mock.Anything).Return(nil)
				stateManager.CordonManager = &localCordonManager
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStatePodRestartRequired))
				localCordonManager.AssertCalled(GinkgoT(), "Cordon", mock.Anything, node)
				// predicate received the running pod spec and the desired DaemonSet template spec
				Expect(gotRunning).To(Equal(&outdatedPod.Spec))
				Expect(gotDesired).To(Equal(&daemonSet.Spec.Template.Spec))
			})

			It("compares the running pod with the DaemonSet from the API server, not with the snapshot", func() {
				stateManagerInterface.WithRestartOnlyPredicate(
					func(running, desired *corev1.PodSpec) (bool, error) {
						return running.Containers[0].Image == desired.Containers[0].Image, nil
					})
				// The snapshot holds an old template from a cache that is behind. The API server has image "foo".
				cached := daemonSet.DeepCopy()
				cached.Spec.Template.Spec.Containers[0].Image = "driver:old"
				outdatedPod.Spec.Containers = []corev1.Container{{Name: "foo", Image: "driver:old"}}
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: cached},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateCordonRequired))
			})

			It("leaves the node in UpgradeRequired for retry when the cordon fails", func() {
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						return true, nil
					})
				localCordonManager := mocks.CordonManager{}
				localCordonManager.On("Cordon", mock.Anything, mock.Anything).Return(fmt.Errorf("cordon failure"))
				stateManager.CordonManager = &localCordonManager
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			})

			It("routes the node to CordonRequired when the predicate returns false", func() {
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						return false, nil
					})
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateCordonRequired))
			})

			It("leaves the node in UpgradeRequired for retry when the predicate returns an error", func() {
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						return true, fmt.Errorf("predicate failure")
					})
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			})

			It("does not invoke the predicate for an orphaned pod", func() {
				called := false
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						called = true
						return true, nil
					})
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: &corev1.Pod{}, DriverDaemonSet: nil}, // orphaned
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(called).To(BeFalse())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateCordonRequired))
			})

			It("does not invoke the predicate for an upgrade-requested node", func() {
				called := false
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						called = true
						return true, nil
					})
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				node.Annotations[upgrade.GetUpgradeRequestedAnnotationKey()] = "true"
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(called).To(BeFalse())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateCordonRequired))
			})

			It("does not invoke the predicate for a node waiting for safe driver load", func() {
				called := false
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						called = true
						return true, nil
					})
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				node.Annotations[upgrade.GetUpgradeDriverWaitForSafeLoadAnnotationKey()] = "true"
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(called).To(BeFalse())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateCordonRequired))
			})

			It("leaves the node in UpgradeRequired for retry when the safe driver load check fails", func() {
				called := false
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						called = true
						return true, nil
					})
				stateManager.SafeDriverLoadManager = &fakeSafeDriverLoadManager{
					err: fmt.Errorf("safe load check failure")}
				node := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = []*upgrade.NodeUpgradeState{
					{Node: node, DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
					&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
				Expect(called).To(BeFalse())
				Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			})

			It("honors the maxParallelUpgrades throttle for restart-only nodes", func() {
				const maxParallelUpgrades = 1
				stateManagerInterface.WithRestartOnlyPredicate(
					func(_, _ *corev1.PodSpec) (bool, error) {
						return true, nil
					})
				nodeStates := []*upgrade.NodeUpgradeState{
					{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired),
						DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
					{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired),
						DriverPod: outdatedPod, DriverDaemonSet: daemonSet},
				}
				clusterState := upgrade.NewClusterUpgradeState()
				clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = nodeStates
				policy := &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true, MaxParallelUpgrades: maxParallelUpgrades}

				Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
				stateCount := make(map[string]int)
				for i := range nodeStates {
					stateCount[getNodeUpgradeState(nodeStates[i].Node)]++
				}
				Expect(stateCount[upgrade.UpgradeStatePodRestartRequired]).To(Equal(maxParallelUpgrades))
				Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(1))
			})
		})
		It("UpgradeStateManager should start additional upgrades if maxParallelUpgrades limit is not reached", func() {
			const maxParallelUpgrades = 4

			upgradeRequiredNodes := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
			}
			cordonRequiredNodes := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
			}
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = upgradeRequiredNodes
			clusterState.NodeStates[upgrade.UpgradeStateCordonRequired] = cordonRequiredNodes

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade:         true,
				MaxParallelUpgrades: maxParallelUpgrades,
				DrainSpec: &v1alpha1.DrainSpec{
					Enable: true,
				},
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for _, state := range append(upgradeRequiredNodes, cordonRequiredNodes...) {
				state := getNodeUpgradeState(state.Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(1))
			Expect(stateCount[upgrade.UpgradeStateCordonRequired] +
				stateCount[upgrade.UpgradeStateWaitForJobsRequired]).To(Equal(4))
		})
		It("UpgradeStateManager should schedule upgrade all nodes if maxParallel upgrades is set to 0 and maxUnavailable is set to 100%", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			nodeStates := []*upgrade.NodeUpgradeState{
				{Node: NewNode("node1").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node2").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node3").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node4").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Unschedulable(true).Node},
				{Node: NewNode("node5").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Unschedulable(true).Node},
			}

			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = nodeStates

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
				// Unlimited upgrades
				MaxParallelUpgrades: 0,
				// Unlimited unavailable
				MaxUnavailable: &intstr.IntOrString{Type: intstr.String, StrVal: "100%"},
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for i := range nodeStates {
				state := getNodeUpgradeState(clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired][i].Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(0))
			Expect(stateCount[upgrade.UpgradeStateCordonRequired]).To(Equal(len(nodeStates)))
		})
		It("UpgradeStateManager should schedule upgrade based on maxUnavailable constraint if maxParallel upgrades is set to 0 and maxUnavailable is set to 50%", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			nodeStates := []*upgrade.NodeUpgradeState{
				{Node: NewNode("node1").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node2").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node3").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node4").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Unschedulable(true).Node},
				{Node: NewNode("node5").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Unschedulable(true).Node},
			}

			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = nodeStates

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
				// Unlimited upgrades
				MaxParallelUpgrades: 0,
				MaxUnavailable:      &intstr.IntOrString{Type: intstr.String, StrVal: "50%"},
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for i := range nodeStates {
				state := getNodeUpgradeState(clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired][i].Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(2))
			Expect(stateCount[upgrade.UpgradeStateCordonRequired]).To(Equal(3))
		})
		It("UpgradeStateManager should schedule upgrade based on 50% maxUnavailable, with some unavailable nodes already upgraded", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			upToDatePod := &corev1.Pod{
				Status:     corev1.PodStatus{Phase: "Running"},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}

			upgradeRequiredNodes := []*upgrade.NodeUpgradeState{
				{Node: NewNode("node1").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node2").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
				{Node: NewNode("node3").WithUpgradeState(upgrade.UpgradeStateUpgradeRequired).Node},
			}
			upgradeDoneNodes := []*upgrade.NodeUpgradeState{
				{
					Node:            NewNode("node4").WithUpgradeState(upgrade.UpgradeStateDone).Unschedulable(true).Node,
					DriverPod:       upToDatePod,
					DriverDaemonSet: daemonSet,
				},
				{
					Node:            NewNode("node5").WithUpgradeState(upgrade.UpgradeStateDone).Unschedulable(true).Node,
					DriverPod:       upToDatePod,
					DriverDaemonSet: daemonSet,
				},
			}
			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = upgradeRequiredNodes
			clusterState.NodeStates[upgrade.UpgradeStateDone] = upgradeDoneNodes

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
				// Unlimited upgrades
				MaxParallelUpgrades: 0,
				MaxUnavailable:      &intstr.IntOrString{Type: intstr.String, StrVal: "50%"},
			}

			podManagerMock := mocks.PodManager{}
			podManagerMock.
				On("SchedulePodsRestart", mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, podsToDelete []*corev1.Pod) error {
					Expect(podsToDelete).To(HaveLen(0))
					return nil
				})
			podManagerMock.
				On("GetPodControllerRevisionHash", mock.Anything).
				Return(
					func(pod *corev1.Pod) string {
						return pod.Labels[upgrade.PodControllerRevisionHashLabelKey]
					},
					func(pod *corev1.Pod) error {
						return nil
					},
				)
			podManagerMock.
				On("GetDaemonsetControllerRevisionHash", mock.Anything, mock.Anything, mock.Anything).
				Return("test-hash-12345", nil)
			stateManager.PodManager = &podManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for i := range upgradeRequiredNodes {
				state := getNodeUpgradeState(clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired][i].Node)
				stateCount[state]++
			}
			for i := range upgradeDoneNodes {
				state := getNodeUpgradeState(clusterState.NodeStates[upgrade.UpgradeStateDone][i].Node)
				stateCount[state]++
			}
			// check if already upgraded node states are not changed
			Expect(stateCount[upgrade.UpgradeStateDone]).To(Equal(2))
			// expect only single node to move to next state as upgradesUnavailble = maxUnavailable(3) - currentlyUnavailable(2)
			Expect(stateCount[upgrade.UpgradeStateCordonRequired]).To(Equal(1))
			// remaining nodes to be in same original state
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(2))
		})
		It("UpgradeStateManager should start upgrade on limited amount of nodes "+
			"if maxParallel upgrades  and maxUnavailable are less than node count", func() {
			const maxParallelUpgrades = 3

			clusterState := upgrade.NewClusterUpgradeState()
			nodeStates := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
			}

			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = nodeStates

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade:         true,
				MaxParallelUpgrades: maxParallelUpgrades,
				MaxUnavailable:      &intstr.IntOrString{Type: intstr.Int, IntVal: 2},
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for i := range nodeStates {
				state := getNodeUpgradeState(nodeStates[i].Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(3))
			// only maxUnavailable nodes should progress to next state
			Expect(stateCount[upgrade.UpgradeStateCordonRequired]).To(Equal(2))
		})
		It("UpgradeStateManager should start additional upgrades if maxParallelUpgrades and maxUnavailable limits are not reached", func() {
			const maxParallelUpgrades = 4

			upgradeRequiredNodes := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
			}
			cordonRequiredNodes := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
			}
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = upgradeRequiredNodes
			clusterState.NodeStates[upgrade.UpgradeStateCordonRequired] = cordonRequiredNodes

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade:         true,
				MaxParallelUpgrades: maxParallelUpgrades,
				MaxUnavailable:      &intstr.IntOrString{Type: intstr.Int, IntVal: 4},
				DrainSpec: &v1alpha1.DrainSpec{
					Enable: true,
				},
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for _, state := range append(upgradeRequiredNodes, cordonRequiredNodes...) {
				state := getNodeUpgradeState(state.Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(1))
			Expect(stateCount[upgrade.UpgradeStateCordonRequired] +
				stateCount[upgrade.UpgradeStateWaitForJobsRequired]).To(Equal(4))
		})
		It("UpgradeStateManager should start additional upgrades if maxParallelUpgrades and maxUnavailable limits are not reached", func() {
			const maxParallelUpgrades = 4

			upgradeRequiredNodes := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)},
			}
			cordonRequiredNodes := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateCordonRequired)},
			}
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = upgradeRequiredNodes
			clusterState.NodeStates[upgrade.UpgradeStateCordonRequired] = cordonRequiredNodes

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade:         true,
				MaxParallelUpgrades: maxParallelUpgrades,
				MaxUnavailable:      &intstr.IntOrString{Type: intstr.Int, IntVal: 4},
				DrainSpec: &v1alpha1.DrainSpec{
					Enable: true,
				},
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			stateCount := make(map[string]int)
			for _, state := range append(upgradeRequiredNodes, cordonRequiredNodes...) {
				state := getNodeUpgradeState(state.Node)
				stateCount[state]++
			}
			Expect(stateCount[upgrade.UpgradeStateUpgradeRequired]).To(Equal(1))
			Expect(stateCount[upgrade.UpgradeStateCordonRequired] +
				stateCount[upgrade.UpgradeStateWaitForJobsRequired]).To(Equal(4))
		})
		It("UpgradeStateManager should skip pod deletion if no filter is provided to PodManager at contruction", func() {
			testCtx := context.TODO()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateWaitForJobsRequired] = []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateWaitForJobsRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateWaitForJobsRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateWaitForJobsRequired)},
			}

			policyWithNoDrainSpec := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policyWithNoDrainSpec)).To(Succeed())
			for _, state := range clusterState.NodeStates[upgrade.UpgradeStateWaitForJobsRequired] {
				Expect(getNodeUpgradeState(state.Node)).To(Equal(upgrade.UpgradeStateDrainRequired))
			}
		})
		It("UpgradeStateManager should not skip pod deletion if a filter is provided to PodManager at contruction", func() {
			testCtx := context.TODO()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateWaitForJobsRequired] = []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateWaitForJobsRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateWaitForJobsRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateWaitForJobsRequired)},
			}

			policyWithNoDrainSpec := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			filter := func(pod corev1.Pod) bool { return false }
			commonStateManager := stateManager.WithPodDeletionEnabled(filter)
			Expect(commonStateManager.IsPodDeletionEnabled()).To(Equal(true))

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policyWithNoDrainSpec)).To(Succeed())
			for _, state := range clusterState.NodeStates[upgrade.UpgradeStateWaitForJobsRequired] {
				Expect(getNodeUpgradeState(state.Node)).To(Equal(upgrade.UpgradeStatePodDeletionRequired))
			}

		})
		It("UpgradeStateManager should not attempt to delete pods if pod deletion is disabled", func() {
			testCtx := context.TODO()

			clusterState := upgrade.NewClusterUpgradeState()
			nodes := []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStatePodDeletionRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStatePodDeletionRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStatePodDeletionRequired)},
			}

			clusterState.NodeStates[upgrade.UpgradeStatePodDeletionRequired] = nodes

			policyWithNoPodDeletionSpec := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			podEvictionCalled := false

			podManagerMock := mocks.PodManager{}
			podManagerMock.
				On("SchedulePodEviction", mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, config *upgrade.PodManagerConfig) error {
					podEvictionCalled = true
					return nil
				}).
				On("SchedulePodsRestart", mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, pods []*corev1.Pod) error {
					return nil
				})
			stateManager.PodManager = &podManagerMock

			Eventually(podEvictionCalled).ShouldNot(Equal(true))

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policyWithNoPodDeletionSpec)).To(Succeed())
			for _, state := range nodes {
				Expect(getNodeUpgradeState(state.Node)).To(Equal(upgrade.UpgradeStateDrainRequired))
			}
		})
		It("UpgradeStateManager should skip drain if it's disabled by policy", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateDrainRequired] = []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
			}

			policyWithNoDrainSpec := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			policyWithDisabledDrain := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
				DrainSpec: &v1alpha1.DrainSpec{
					Enable: false,
				},
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policyWithNoDrainSpec)).To(Succeed())
			for _, state := range clusterState.NodeStates[upgrade.UpgradeStateDrainRequired] {
				Expect(getNodeUpgradeState(state.Node)).To(Equal(upgrade.UpgradeStatePodRestartRequired))
			}

			clusterState.NodeStates[upgrade.UpgradeStateDrainRequired] = []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
			}
			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policyWithDisabledDrain)).To(Succeed())
			for _, state := range clusterState.NodeStates[upgrade.UpgradeStateDrainRequired] {
				Expect(getNodeUpgradeState(state.Node)).To(Equal(upgrade.UpgradeStatePodRestartRequired))
			}
		})
		It("UpgradeStateManager should schedule drain for UpgradeStateDrainRequired nodes and pass drain config", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateDrainRequired] = []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
			}

			policy := v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
				DrainSpec: &v1alpha1.DrainSpec{
					Enable: true,
				},
			}

			// Upgrade state manager should add the pod selector for skipping network-operator pods
			expectedDrainSpec := *policy.DrainSpec

			drainManagerMock := mocks.DrainManager{}
			drainManagerMock.
				On("ScheduleNodesDrain", mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, config *upgrade.DrainConfiguration) error {
					Expect(config.Spec).To(Equal(&expectedDrainSpec))
					Expect(config.Nodes).To(HaveLen(3))
					return nil
				})
			stateManager.DrainManager = &drainManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &policy)).To(Succeed())

			policy.DrainSpec.PodSelector = "test-label=test-value"
			expectedDrainSpec.PodSelector = policy.DrainSpec.PodSelector
			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &policy)).To(Succeed())
		})
		It("UpgradeStateManager should fail if drain manager returns an error", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateDrainRequired] = []*upgrade.NodeUpgradeState{
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
				{Node: nodeWithUpgradeState(upgrade.UpgradeStateDrainRequired)},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
				DrainSpec: &v1alpha1.DrainSpec{
					Enable: true,
				},
			}

			drainManagerMock := mocks.DrainManager{}
			drainManagerMock.
				On("ScheduleNodesDrain", mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, config *upgrade.DrainConfiguration) error {
					return errors.New("drain failed")
				})
			stateManager.DrainManager = &drainManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).ToNot(Succeed())
		})
		It("UpgradeStateManager should not restart pod if it's up to date or already terminating", func() {
			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			upToDatePod := &corev1.Pod{
				Status:     corev1.PodStatus{Phase: "Running"},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}
			outdatedRunningPod := &corev1.Pod{
				Status:     corev1.PodStatus{Phase: "Running"},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-outdated"}}}
			outdatedTerminatingPod := &corev1.Pod{
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-outdated"}}}
			now := v1.Now()
			outdatedTerminatingPod.ObjectMeta.DeletionTimestamp = &now

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{
				{
					Node:            nodeWithUpgradeState(upgrade.UpgradeStatePodRestartRequired),
					DriverPod:       upToDatePod,
					DriverDaemonSet: daemonSet,
				},
				{
					Node:            nodeWithUpgradeState(upgrade.UpgradeStatePodRestartRequired),
					DriverPod:       outdatedRunningPod,
					DriverDaemonSet: daemonSet,
				},
				{
					Node:            nodeWithUpgradeState(upgrade.UpgradeStatePodRestartRequired),
					DriverPod:       outdatedTerminatingPod,
					DriverDaemonSet: daemonSet,
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			podManagerMock := mocks.PodManager{}
			podManagerMock.
				On("SchedulePodsRestart", mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, podsToDelete []*corev1.Pod) error {
					Expect(podsToDelete).To(HaveLen(1))
					Expect(podsToDelete[0]).To(Equal(outdatedRunningPod))
					return nil
				})
			podManagerMock.
				On("GetPodControllerRevisionHash", mock.Anything).
				Return(
					func(pod *corev1.Pod) string {
						return pod.Labels[upgrade.PodControllerRevisionHashLabelKey]
					},
					func(pod *corev1.Pod) error {
						return nil
					},
				)
			podManagerMock.
				On("GetDaemonsetControllerRevisionHash", mock.Anything, mock.Anything, mock.Anything).
				Return("test-hash-12345", nil)
			stateManager.PodManager = &podManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		})
		It("UpgradeStateManager should unblock loading of the driver instead of restarting the Pod when node "+
			"is waiting for safe driver loading", func() {
			safeLoadAnnotation := upgrade.GetUpgradeDriverWaitForSafeLoadAnnotationKey()
			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}

			upToDatePod := &corev1.Pod{
				Status:     corev1.PodStatus{Phase: "Running"},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}

			waitForSafeLoadNode := NewNode(fmt.Sprintf("node1-%s", id)).
				WithUpgradeState(upgrade.UpgradeStatePodRestartRequired).
				WithAnnotations(map[string]string{safeLoadAnnotation: "true"}).
				Create()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{
				{
					Node:            waitForSafeLoadNode,
					DriverPod:       upToDatePod,
					DriverDaemonSet: daemonSet,
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}
			provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
			stateManager.NodeUpgradeStateProvider = provider

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(k8sClient.Get(testCtx, types.NamespacedName{Name: waitForSafeLoadNode.Name}, waitForSafeLoadNode)).
				NotTo(HaveOccurred())
			Expect(waitForSafeLoadNode.Annotations[safeLoadAnnotation]).To(BeEmpty())
		})
		It("UpgradeStateManager should move pod to UncordonRequired state "+
			"if it's in PodRestart or UpgradeFailed, up to date and ready", func() {
			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			pod := &corev1.Pod{
				Status: corev1.PodStatus{
					Phase:             "Running",
					ContainerStatuses: []corev1.ContainerStatus{{Ready: true}},
				},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}
			podRestartNode := NewNode("pod-restart-node").WithUpgradeState(upgrade.UpgradeStatePodRestartRequired).Create()
			upgradeFailedNode := NewNode("upgrade-failed-node").WithUpgradeState(upgrade.UpgradeStateFailed).Create()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{
				{
					Node:            podRestartNode,
					DriverPod:       pod,
					DriverDaemonSet: daemonSet,
				},
			}
			clusterState.NodeStates[upgrade.UpgradeStateFailed] = []*upgrade.NodeUpgradeState{
				{
					Node:            upgradeFailedNode,
					DriverPod:       pod,
					DriverDaemonSet: daemonSet,
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(podRestartNode)).To(Equal(upgrade.UpgradeStateUncordonRequired))
			Expect(getNodeUpgradeState(upgradeFailedNode)).To(Equal(upgrade.UpgradeStateUncordonRequired))
		})
		It("UpgradeStateManager should read the revision hash once per DaemonSet in ApplyState", func() {
			dsA := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{UID: "ds-a"}}
			dsB := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{UID: "ds-b"}}
			podWithHash := func(hash string) *corev1.Pod {
				return &corev1.Pod{
					Status: corev1.PodStatus{
						Phase:             corev1.PodRunning,
						ContainerStatuses: []corev1.ContainerStatus{{Ready: true}},
					},
					ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: hash}}}
			}
			nodeState := func(state string, ds *appsv1.DaemonSet, podHash string) *upgrade.NodeUpgradeState {
				return &upgrade.NodeUpgradeState{
					Node: nodeWithUpgradeState(state), DriverPod: podWithHash(podHash), DriverDaemonSet: ds}
			}

			clusterState := upgrade.NewClusterUpgradeState()
			unknownSynced := nodeState("", dsA, "hash-a")
			unknownOutdated := nodeState("", dsA, "hash-b")
			doneSynced := nodeState(upgrade.UpgradeStateDone, dsB, "hash-b")
			doneOutdated := nodeState(upgrade.UpgradeStateDone, dsB, "hash-a")
			podRestartSynced := nodeState(upgrade.UpgradeStatePodRestartRequired, dsB, "hash-b")
			failedSynced := nodeState(upgrade.UpgradeStateFailed, dsA, "hash-a")
			clusterState.NodeStates[""] = []*upgrade.NodeUpgradeState{unknownSynced, unknownOutdated}
			clusterState.NodeStates[upgrade.UpgradeStateDone] = []*upgrade.NodeUpgradeState{doneSynced, doneOutdated}
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{podRestartSynced}
			clusterState.NodeStates[upgrade.UpgradeStateFailed] = []*upgrade.NodeUpgradeState{failedSynced}

			hashes := map[types.UID]string{dsA.UID: "hash-a", dsB.UID: "hash-b"}
			podManagerMock := revisionHashPodManager(
				func(_ context.Context, ds *appsv1.DaemonSet) string { return hashes[ds.UID] }, nil)
			stateManager.PodManager = podManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
				&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
			podManagerMock.AssertNumberOfCalls(GinkgoT(), "GetDaemonsetControllerRevisionHash", 2)
			Expect(getNodeUpgradeState(unknownSynced.Node)).To(Equal(upgrade.UpgradeStateDone))
			Expect(getNodeUpgradeState(unknownOutdated.Node)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			Expect(getNodeUpgradeState(doneSynced.Node)).To(Equal(upgrade.UpgradeStateDone))
			Expect(getNodeUpgradeState(doneOutdated.Node)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
			Expect(getNodeUpgradeState(podRestartSynced.Node)).To(Equal(upgrade.UpgradeStateUncordonRequired))
			Expect(getNodeUpgradeState(failedSynced.Node)).To(Equal(upgrade.UpgradeStateUncordonRequired))
		})
		It("UpgradeStateManager should read the revision hash once for a synced PodRestartRequired node", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			node := nodeWithUpgradeState(upgrade.UpgradeStatePodRestartRequired)
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{{
				Node: node,
				DriverPod: &corev1.Pod{
					Status: corev1.PodStatus{
						Phase:             corev1.PodRunning,
						ContainerStatuses: []corev1.ContainerStatus{{Ready: true}},
					},
					ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}},
				DriverDaemonSet: &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{UID: "ds"}},
			}}
			podManagerMock := revisionHashPodManager("test-hash-12345", nil)
			stateManager.PodManager = podManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
				&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
			podManagerMock.AssertNumberOfCalls(GinkgoT(), "GetDaemonsetControllerRevisionHash", 1)
			Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateUncordonRequired))
		})
		It("UpgradeStateManager should return the error when the revision hash read fails", func() {
			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateDone] = []*upgrade.NodeUpgradeState{{
				Node: nodeWithUpgradeState(upgrade.UpgradeStateDone),
				DriverPod: &corev1.Pod{ObjectMeta: v1.ObjectMeta{
					Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}},
				DriverDaemonSet: &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{UID: "ds"}},
			}}
			listErr := errors.New("list failed")
			podManagerMock := revisionHashPodManager("", listErr)
			stateManager.PodManager = podManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState,
				&v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(MatchError(listErr))
			Expect(getNodeUpgradeState(clusterState.NodeStates[upgrade.UpgradeStateDone][0].Node)).
				To(Equal(upgrade.UpgradeStateDone))
		})
		It("UpgradeStateManager should move pod to UpgradeDone state "+
			"if it's in PodRestart or UpgradeFailed, driver pod is up-to-date and ready, and node was initially Unschedulable", func() {
			testCtx := context.TODO()

			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			pod := &corev1.Pod{
				Status: corev1.PodStatus{
					Phase:             "Running",
					ContainerStatuses: []corev1.ContainerStatus{{Ready: true}},
				},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}
			podRestartNode := NewNode("pod-restart-node-unschedulable").
				WithUpgradeState(upgrade.UpgradeStatePodRestartRequired).
				WithAnnotations(map[string]string{upgrade.GetUpgradeInitialStateAnnotationKey(): "true"}).
				Unschedulable(true).
				Create()
			upgradeFailedNode := NewNode("upgrade-failed-node-unschedulable").
				WithUpgradeState(upgrade.UpgradeStateFailed).
				WithAnnotations(map[string]string{upgrade.GetUpgradeInitialStateAnnotationKey(): "true"}).
				Unschedulable(true).
				Create()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{
				{
					Node:            podRestartNode,
					DriverPod:       pod,
					DriverDaemonSet: daemonSet,
				},
			}
			clusterState.NodeStates[upgrade.UpgradeStateFailed] = []*upgrade.NodeUpgradeState{
				{
					Node:            upgradeFailedNode,
					DriverPod:       pod,
					DriverDaemonSet: daemonSet,
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
			stateManager.NodeUpgradeStateProvider = provider

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(podRestartNode)).To(Equal(upgrade.UpgradeStateDone))
			Expect(getNodeUpgradeState(upgradeFailedNode)).To(Equal(upgrade.UpgradeStateDone))
			// unschedulable annotation should be removed
			Expect(isUnschedulableAnnotationPresent(podRestartNode)).To(Equal(false))
			Expect(isUnschedulableAnnotationPresent(upgradeFailedNode)).To(Equal(false))
		})
		It("UpgradeStateManager should move pod to UpgradeFailed state "+
			"if it's in PodRestart and driver pod is failing with repeated restarts", func() {
			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			// pod1, mainCtr not Ready w/ no repeated restarts
			pod1 := &corev1.Pod{
				Status: corev1.PodStatus{
					Phase:             "Running",
					ContainerStatuses: []corev1.ContainerStatus{{Ready: false, RestartCount: 0}},
				},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}},
			}
			// pod2, initCtr finished, mainCtr not Ready w/ no repeated restarts
			pod2 := pod1.DeepCopy()
			pod2.Status.InitContainerStatuses = []corev1.ContainerStatus{{Ready: true, RestartCount: 0}}
			// pod3, initCtr finished, mainCtr not Ready w/ repeated restarts
			pod3 := pod2.DeepCopy()
			pod3.Status.ContainerStatuses[0].RestartCount = 11
			// pod4, initCtr repeated restarts, mainCtr not Ready w/ no repeated restarts
			pod4 := pod1.DeepCopy()
			pod4.Status.InitContainerStatuses = []corev1.ContainerStatus{{Ready: false, RestartCount: 11}}

			nodes := make([]*corev1.Node, 4)
			for i := range nodes {
				nodes[i] = NewNode(fmt.Sprintf("node%d-%s", i, id)).
					WithUpgradeState(upgrade.UpgradeStatePodRestartRequired).
					Create()
			}

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{
				{Node: nodes[0], DriverPod: pod1, DriverDaemonSet: daemonSet},
				{Node: nodes[1], DriverPod: pod2, DriverDaemonSet: daemonSet},
				{Node: nodes[2], DriverPod: pod3, DriverDaemonSet: daemonSet},
				{Node: nodes[3], DriverPod: pod4, DriverDaemonSet: daemonSet},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(nodes[0])).To(Equal(upgrade.UpgradeStatePodRestartRequired))
			Expect(getNodeUpgradeState(nodes[1])).To(Equal(upgrade.UpgradeStatePodRestartRequired))
			Expect(getNodeUpgradeState(nodes[2])).To(Equal(upgrade.UpgradeStateFailed))
			Expect(getNodeUpgradeState(nodes[3])).To(Equal(upgrade.UpgradeStateFailed))
		})
		It("UpgradeStateManager should move pod to UpgradeValidationRequired state "+
			"if it's in PodRestart, driver pod is up-to-date and ready, and validation is enabled", func() {
			testCtx := context.TODO()

			daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
			pod := &corev1.Pod{
				Status: corev1.PodStatus{
					Phase:             "Running",
					ContainerStatuses: []corev1.ContainerStatus{{Ready: true}},
				},
				ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}},
			}
			podRestartNode := NewNode(fmt.Sprintf("node1-%s", id)).
				WithUpgradeState(upgrade.UpgradeStatePodRestartRequired).
				Create()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{
				{
					Node:            podRestartNode,
					DriverPod:       pod,
					DriverDaemonSet: daemonSet,
				},
			}
			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}
			commonStateManager := stateManager.WithValidationEnabled("app=validator")
			Expect(commonStateManager.IsValidationEnabled()).To(Equal(true))
			// do not mock NodeUpgradeStateProvider as it is used during ProcessUpgradeValidationRequiredNodes()
			provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
			stateManager.NodeUpgradeStateProvider = provider

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(podRestartNode)).To(Equal(upgrade.UpgradeStateValidationRequired))
		})
		It("UpgradeStateManager should move pod to UpgradeUncordonRequired state "+
			"if it's in ValidationRequired and validation has completed", func() {
			testCtx := context.TODO()

			node := NewNode(fmt.Sprintf("node1-%s", id)).
				WithUpgradeState(upgrade.UpgradeStateValidationRequired).
				Create()

			namespace := createNamespace(fmt.Sprintf("namespace-%s", id))
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(map[string]string{"app": "validator"}).
				Create()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateValidationRequired] = []*upgrade.NodeUpgradeState{
				{
					Node:            node,
					DriverPod:       &corev1.Pod{},
					DriverDaemonSet: &appsv1.DaemonSet{},
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			commonStateManager := stateManager.WithValidationEnabled("app=validator")
			Expect(commonStateManager.IsValidationEnabled()).To(Equal(true))
			// do not mock NodeUpgradeStateProvider as it is used during ProcessUpgradeValidationRequiredNodes()
			provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
			stateManager.NodeUpgradeStateProvider = provider

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateUncordonRequired))
		})
		It("UpgradeStateManager should move pod to UpgradeDone state"+
			"if it's in ValidationRequired, validation has completed, and node was initially Unschedulable", func() {
			testCtx := context.TODO()

			node := NewNode(fmt.Sprintf("node1-%s", id)).
				WithUpgradeState(upgrade.UpgradeStateValidationRequired).
				WithAnnotations(map[string]string{upgrade.GetUpgradeInitialStateAnnotationKey(): "true"}).
				Unschedulable(true).
				Create()

			namespace := createNamespace(fmt.Sprintf("namespace-%s", id))
			_ = NewPod(fmt.Sprintf("pod-%s", id), namespace.Name, node.Name).
				WithLabels(map[string]string{"app": "validator"}).
				Create()

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateValidationRequired] = []*upgrade.NodeUpgradeState{
				{
					Node:            node,
					DriverPod:       &corev1.Pod{},
					DriverDaemonSet: &appsv1.DaemonSet{},
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			commonStateManager := stateManager.WithValidationEnabled("app=validator")
			Expect(commonStateManager.IsValidationEnabled()).To(Equal(true))
			// do not mock NodeUpgradeStateProvider as it is used during ProcessUpgradeValidationRequiredNodes()
			provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
			stateManager.NodeUpgradeStateProvider = provider

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateDone))
			// unschedulable annotation should be removed
			Expect(isUnschedulableAnnotationPresent(node)).To(Equal(false))
		})
		It("UpgradeStateManager should uncordon UncordonRequired pod and finish upgrade", func() {
			node := nodeWithUpgradeState(upgrade.UpgradeStateUncordonRequired)

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateUncordonRequired] = []*upgrade.NodeUpgradeState{
				{
					Node: node,
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			cordonManagerMock := mocks.CordonManager{}
			cordonManagerMock.
				On("Uncordon", mock.Anything, mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, node *corev1.Node) error {
					Expect(node).To(Equal(node))
					return nil
				})
			stateManager.CordonManager = &cordonManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
			Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateDone))
		})
		It("UpgradeStateManager should fail if cordonManager fails", func() {
			node := nodeWithUpgradeState(upgrade.UpgradeStateUncordonRequired)

			clusterState := upgrade.NewClusterUpgradeState()
			clusterState.NodeStates[upgrade.UpgradeStateUncordonRequired] = []*upgrade.NodeUpgradeState{
				{
					Node: node,
				},
			}

			policy := &v1alpha1.DriverUpgradePolicySpec{
				AutoUpgrade: true,
			}

			cordonManagerMock := mocks.CordonManager{}
			cordonManagerMock.
				On("Uncordon", mock.Anything, mock.Anything, mock.Anything).
				Return(func(testCtx context.Context, node *corev1.Node) error {
					return errors.New("cordonManagerFailed")
				})
			stateManager.CordonManager = &cordonManagerMock

			Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).ToNot(Succeed())
			Expect(getNodeUpgradeState(node)).ToNot(Equal(upgrade.UpgradeStateDone))
		})
	})
	It("UpgradeStateManager should not move outdated node to UpgradeRequired states with orphaned pod", func() {
		orphanedPod := &corev1.Pod{}

		UnknownToUpgradeDoneNode := nodeWithUpgradeState("")
		DoneToUpgradeDoneNode := nodeWithUpgradeState(upgrade.UpgradeStateDone)

		clusterState := upgrade.NewClusterUpgradeState()
		unknownNodes := []*upgrade.NodeUpgradeState{
			{Node: UnknownToUpgradeDoneNode, DriverPod: orphanedPod, DriverDaemonSet: nil},
		}
		doneNodes := []*upgrade.NodeUpgradeState{
			{Node: DoneToUpgradeDoneNode, DriverPod: orphanedPod, DriverDaemonSet: nil},
		}
		clusterState.NodeStates[""] = unknownNodes
		clusterState.NodeStates[upgrade.UpgradeStateDone] = doneNodes

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
		Expect(getNodeUpgradeState(UnknownToUpgradeDoneNode)).To(Equal(upgrade.UpgradeStateDone))
		Expect(getNodeUpgradeState(DoneToUpgradeDoneNode)).To(Equal(upgrade.UpgradeStateDone))
	})
	It("UpgradeStateManager should move outdated node to UpgradeRequired states with orphaned pod if upgrade-requested", func() {
		orphanedPod := &corev1.Pod{}

		UnknownToUpgradeRequiredNode := nodeWithUpgradeState("")
		UnknownToUpgradeRequiredNode.Annotations[upgrade.GetUpgradeRequestedAnnotationKey()] = "true"
		DoneToUpgradeRequiredNode := nodeWithUpgradeState(upgrade.UpgradeStateDone)
		DoneToUpgradeRequiredNode.Annotations[upgrade.GetUpgradeRequestedAnnotationKey()] = "true"

		clusterState := upgrade.NewClusterUpgradeState()
		unknownNodes := []*upgrade.NodeUpgradeState{
			{Node: UnknownToUpgradeRequiredNode, DriverPod: orphanedPod, DriverDaemonSet: nil},
		}
		doneNodes := []*upgrade.NodeUpgradeState{
			{Node: DoneToUpgradeRequiredNode, DriverPod: orphanedPod, DriverDaemonSet: nil},
		}
		clusterState.NodeStates[""] = unknownNodes
		clusterState.NodeStates[upgrade.UpgradeStateDone] = doneNodes

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
		Expect(getNodeUpgradeState(UnknownToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
		Expect(getNodeUpgradeState(DoneToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
	})
	It("UpgradeStateManager should move upgrade required node to CordonRequired states with orphaned pod and remove upgrade-requested annotation", func() {
		orphanedPod := &corev1.Pod{}

		UpgradeRequiredToCordonNodes := nodeWithUpgradeState(upgrade.UpgradeStateUpgradeRequired)
		UpgradeRequiredToCordonNodes.Annotations[upgrade.GetUpgradeRequestedAnnotationKey()] = "true"

		clusterState := upgrade.NewClusterUpgradeState()
		upgradeRequiredNodes := []*upgrade.NodeUpgradeState{
			{Node: UpgradeRequiredToCordonNodes, DriverPod: orphanedPod, DriverDaemonSet: nil},
		}
		clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] = upgradeRequiredNodes

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
		Expect(getNodeUpgradeState(UpgradeRequiredToCordonNodes)).To(Equal(upgrade.UpgradeStateCordonRequired))
		Expect(UpgradeRequiredToCordonNodes.Annotations[upgrade.GetUpgradeRequestedAnnotationKey()]).To(Equal(""))
	})
	It("UpgradeStateManager should restart pod if it is Orphaned", func() {
		orphanedPod := &corev1.Pod{
			Status:     corev1.PodStatus{Phase: "Running"},
			ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-outdated"}}}

		clusterState := upgrade.NewClusterUpgradeState()
		clusterState.NodeStates[upgrade.UpgradeStatePodRestartRequired] = []*upgrade.NodeUpgradeState{
			{
				Node:            nodeWithUpgradeState(upgrade.UpgradeStatePodRestartRequired),
				DriverPod:       orphanedPod,
				DriverDaemonSet: nil,
			},
		}

		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
		}

		podManagerMock := mocks.PodManager{}
		podManagerMock.
			On("SchedulePodsRestart", mock.Anything, mock.Anything).
			Return(func(testCtx context.Context, podsToDelete []*corev1.Pod) error {
				Expect(podsToDelete).To(HaveLen(1))
				Expect(podsToDelete[0]).To(Equal(orphanedPod))
				return nil
			})
		stateManager.PodManager = &podManagerMock

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
	})
	It("UpgradeStateManager should not move to UncordonRequired state "+
		"if it's in UpgradeFailed, and Orphaned Pod", func() {
		daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
		pod := &corev1.Pod{
			Status: corev1.PodStatus{
				Phase:             "Running",
				ContainerStatuses: []corev1.ContainerStatus{{Ready: true}},
			},
		}
		upgradeFailedNode := NewNode("upgrade-failed-node").WithUpgradeState(upgrade.UpgradeStateFailed).Create()

		clusterState := upgrade.NewClusterUpgradeState()
		clusterState.NodeStates[upgrade.UpgradeStateFailed] = []*upgrade.NodeUpgradeState{
			{
				Node:            upgradeFailedNode,
				DriverPod:       pod,
				DriverDaemonSet: daemonSet,
			},
		}

		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
		}

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		Expect(getNodeUpgradeState(upgradeFailedNode)).To(Equal(upgrade.UpgradeStateFailed))
	})

	It("UpgradeStateManager should move to 'node-maintenance-required' while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateUpgradeRequired, namespace, nil, false)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable:      true,
				PodSelector: "nvidia.com/gpu-driver-upgrade-drain.skip!=true,nvidia.com/ofed-driver-upgrade-drain.skip!=true",
			},
		}
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())

		By("verify node requestor-mode-annotation")

		for _, nodeState := range clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] {
			node := corev1.Node{}
			nodeKey := client.ObjectKey{
				Name: nodeState.Node.Name,
			}
			err := k8sClient.Get(testCtx, nodeKey, &node)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Annotations[upgrade.GetUpgradeRequestorModeAnnotationKey()]).To(Equal("true"))
		}

		By("verify generated node-maintenance obj(s)")
		nms := &maintenancev1alpha1.NodeMaintenanceList{}
		k8sClient.List(testCtx, nms)
		Expect(len(nms.Items) == len(clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired]))

		By("set node-maintenance(s) finalizer to mimic maintenance-operator obj deletion ownership")
		for _, item := range nms.Items {
			nm := &maintenancev1alpha1.NodeMaintenance{}
			err := k8sClient.Get(testCtx, client.ObjectKey{Name: item.Name, Namespace: namespace}, nm)
			Expect(err).NotTo(HaveOccurred())
			// validate requestor's opts
			Expect(nm.Spec.RequestorID).To(Equal(opts.Requestor.MaintenanceOPRequestorID))
			Expect(nm.Name).To(Equal(opts.Requestor.NodeMaintenanceNamePrefix + "-" + nm.Spec.NodeName))
			nm.Finalizers = append(nm.Finalizers, maintenancev1alpha1.MaintenanceFinalizerName)
			err = k8sClient.Update(testCtx, nm)
			Expect(err).NotTo(HaveOccurred())

			nm = &maintenancev1alpha1.NodeMaintenance{}
			err = k8sClient.Get(testCtx, client.ObjectKey{Name: item.Name, Namespace: namespace}, nm)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(nm.Finalizers)).NotTo(BeZero())
			Expect(strings.Contains(item.Spec.DrainSpec.PodSelector,
				"nvidia.com/gpu-driver-upgrade-drain.skip!=true,nvidia.com/ofed-driver-upgrade-drain.skip!=true")).To(BeTrue())
		}

		By("verify node is in 'node-maintennace-required' state")
		nodes := &corev1.NodeList{}
		k8sClient.List(testCtx, nodes)
		for _, node := range nodes.Items {
			Expect(getNodeUpgradeState(&node) != upgrade.UpgradeStateNodeMaintenanceRequired)
		}
	})

	It("UpgradeStateManager should move to 'node-maintenance-required' while using upgrade requestor mode"+
		"and shared-requestor flow", func() {

		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		testRequestorID = SecondaryTestRequestorID
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateUpgradeRequired, namespace, nil, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())

		By("verify node requestor-mode-annotation")

		for _, nodeState := range clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired] {
			node := corev1.Node{}
			nodeKey := client.ObjectKey{
				Name: nodeState.Node.Name,
			}
			err := k8sClient.Get(testCtx, nodeKey, &node)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Annotations[upgrade.GetUpgradeRequestorModeAnnotationKey()]).To(Equal("true"))
		}

		By("verify modified node maintenance obj(s)")
		nms := &maintenancev1alpha1.NodeMaintenanceList{}
		err := k8sClient.List(testCtx, nms)
		Expect(err).NotTo(HaveOccurred())

		for _, item := range nms.Items {
			Expect(len(item.Spec.AdditionalRequestors)).NotTo(BeZero())
			Expect(item.Spec.RequestorID).To(Equal(SecondaryTestRequestorID))
			Expect(item.Spec.AdditionalRequestors).To(ContainElement(PrimaryTestRequestorID))
		}

	})
	It("UpgradeStateManager should stay on 'node-maintenance-required' while using upgrade requestor mode."+
		"owning node-maintenance obj while new shared-requestor added", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateNodeMaintenanceRequired, namespace, nil, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		nms := &maintenancev1alpha1.NodeMaintenanceList{}
		err := k8sClient.List(testCtx, nms)
		Expect(err).NotTo(HaveOccurred())
		for _, item := range nms.Items {
			if item.Spec.AdditionalRequestors == nil {
				item.Spec.AdditionalRequestors = make([]string, 0)
			}
			originalNm := item.DeepCopy()
			item.Spec.AdditionalRequestors = append(item.Spec.AdditionalRequestors, SecondaryTestRequestorID)
			err := k8sClient.Patch(testCtx, &item, client.MergeFrom(originalNm))
			Expect(err).NotTo(HaveOccurred())
		}

		By("verify modified node maintenance obj(s)")
		nms = &maintenancev1alpha1.NodeMaintenanceList{}
		err = k8sClient.List(testCtx, nms)
		Expect(err).NotTo(HaveOccurred())

		for _, item := range nms.Items {
			Expect(len(item.Spec.AdditionalRequestors)).NotTo(BeZero())

		}
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		node := &corev1.Node{}
		err = k8sClient.Get(testCtx, client.ObjectKey{Name: "node-1", Namespace: namespace}, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateNodeMaintenanceRequired))

	})

	It("UpgradeStateManager should move to 'post-maintenance-required' while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		clusterState := withClusterUpgradeState(1, upgrade.UpgradeStateNodeMaintenanceRequired, namespace,
			map[string]string{upgrade.GetUpgradeRequestedAnnotationKey(): "true"}, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		// eventually wait for node to be created
		node := &corev1.Node{}
		err := k8sClient.Get(testCtx, client.ObjectKey{Name: "node-1", Namespace: namespace}, node)
		Expect(err).NotTo(HaveOccurred())

		nmObj := &maintenancev1alpha1.NodeMaintenance{}
		err = k8sClient.Get(testCtx, client.ObjectKey{Name: opts.Requestor.NodeMaintenanceNamePrefix + "-node-1",
			Namespace: namespace}, nmObj)
		Expect(err).NotTo(HaveOccurred())
		By("set node-maintenance(s) status to mimic maintenance-operator 'Ready' condition flow")
		status := maintenancev1alpha1.NodeMaintenanceStatus{
			Conditions: []v1.Condition{{
				Type:               maintenancev1alpha1.ConditionTypeReady,
				Status:             v1.ConditionTrue,
				Reason:             maintenancev1alpha1.ConditionReasonReady,
				Message:            "Maintenance completed successfully",
				LastTransitionTime: v1.NewTime(time.Now()),
			}},
		}
		nmObj.Status = status
		err = k8sClient.Status().Update(testCtx, nmObj)
		Expect(err).NotTo(HaveOccurred())

		nm := &maintenancev1alpha1.NodeMaintenance{}
		err = k8sClient.Get(testCtx, client.ObjectKey{Name: opts.Requestor.NodeMaintenanceNamePrefix + "-" + "node-1",
			Namespace: namespace}, nm)
		Expect(err).NotTo(HaveOccurred())
		Expect(nm.Status.Conditions).NotTo(BeEmpty())
		clusterState.NodeStates[upgrade.UpgradeStateNodeMaintenanceRequired][0].NodeMaintenance = nm
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())

		By("verify node is in post-maintenace-required' state")
		node = &corev1.Node{}
		err = k8sClient.Get(testCtx, client.ObjectKey{Name: "node-1", Namespace: namespace}, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStatePodRestartRequired))
	})

	It("UpgradeStateManager should move node to 'upgrade-required' in case nodeMaintenance obj is missing "+
		"while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		clusterState := withClusterUpgradeState(1, upgrade.UpgradeStateNodeMaintenanceRequired, namespace,
			map[string]string{upgrade.GetUpgradeRequestedAnnotationKey(): "true"}, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		// eventually wait for node to be created
		node := &corev1.Node{}
		err := k8sClient.Get(testCtx, client.ObjectKey{Name: "node-1", Namespace: namespace}, node)
		Expect(err).NotTo(HaveOccurred())
		clusterState.NodeStates[upgrade.UpgradeStateNodeMaintenanceRequired][0].NodeMaintenance = nil
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())

		By("verify node is in 'upgrade-required' state")
		node = &corev1.Node{}
		err = k8sClient.Get(testCtx, client.ObjectKey{Name: "node-1", Namespace: namespace}, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
	})

	It("UpgradeStateManager should retry when the client does not show an existing nodeMaintenance "+
		"while using upgrade requestor mode and shared-requestor flow", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		testRequestorID = SecondaryTestRequestorID
		clusterState := withClusterUpgradeState(1, upgrade.UpgradeStateUpgradeRequired, namespace, nil, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		By("a stale read does not show the nodeMaintenance of the other requestor")
		nodeState := clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired][0]
		nm := nodeState.NodeMaintenance
		nodeState.NodeMaintenance = nil
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).NotTo(Succeed())
		Expect(getNodeUpgradeState(getNode(nodeState.Node.Name))).To(Equal(upgrade.UpgradeStateUpgradeRequired))

		By("the next pass reads the nodeMaintenance and adds the requestor")
		nodeState.NodeMaintenance = nm
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		updated := &maintenancev1alpha1.NodeMaintenance{}
		Expect(k8sClient.Get(testCtx, client.ObjectKeyFromObject(nm), updated)).To(Succeed())
		Expect(updated.Spec.AdditionalRequestors).To(ContainElement(PrimaryTestRequestorID))
		Expect(getNodeUpgradeState(getNode(nodeState.Node.Name))).To(
			Equal(upgrade.UpgradeStateNodeMaintenanceRequired))
	})

	It("UpgradeStateManager should move node to 'upgrade-required' when the requestor is not in the "+
		"nodeMaintenance while using upgrade requestor mode and shared-requestor flow", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		testRequestorID = SecondaryTestRequestorID
		clusterState := withClusterUpgradeState(1, upgrade.UpgradeStateNodeMaintenanceRequired, namespace, nil, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		nodeState := clusterState.NodeStates[upgrade.UpgradeStateNodeMaintenanceRequired][0]
		nm, ok := nodeState.NodeMaintenance.(*maintenancev1alpha1.NodeMaintenance)
		Expect(ok).To(BeTrue())
		nm.Status.Conditions = []v1.Condition{{
			Type:               maintenancev1alpha1.ConditionTypeReady,
			Status:             v1.ConditionTrue,
			Reason:             maintenancev1alpha1.ConditionReasonReady,
			Message:            "Maintenance completed successfully",
			LastTransitionTime: v1.NewTime(time.Now()),
		}}
		Expect(k8sClient.Status().Update(testCtx, nm)).To(Succeed())

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		Expect(getNodeUpgradeState(getNode(nodeState.Node.Name))).To(Equal(upgrade.UpgradeStateUpgradeRequired))
	})

	It("UpgradeStateManager should reuse an owned nodeMaintenance with a custom prefix "+
		"while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		clusterState := withClusterUpgradeState(1, upgrade.UpgradeStateUpgradeRequired, namespace, nil, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		nodeState := clusterState.NodeStates[upgrade.UpgradeStateUpgradeRequired][0]
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		Expect(getNodeUpgradeState(getNode(nodeState.Node.Name))).To(
			Equal(upgrade.UpgradeStateNodeMaintenanceRequired))
	})

	It("UpgradeStateManager continue inplace upgrade logic, move to 'wait-for-jobs-required' "+
		"while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateCordonRequired, namespace, nil, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		By("verify node is in wait-for-jobs-required' state")
		node := &corev1.Node{}
		err := k8sClient.Get(testCtx, client.ObjectKey{Name: "node-1", Namespace: namespace}, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateWaitForJobsRequired))
	})

	It("UpgradeStateManager move to 'upgrade-done' using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateUncordonRequired, namespace,
			map[string]string{upgrade.GetUpgradeRequestedAnnotationKey(): "true",
				upgrade.GetUpgradeRequestorModeAnnotationKey(): "true"}, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}
		By("verify node-maintenance obj(s) exists")
		nms := &maintenancev1alpha1.NodeMaintenanceList{}
		k8sClient.List(testCtx, nms)
		Expect(len(nms.Items)).To(Equal(len(clusterState.NodeStates[upgrade.UpgradeStateUncordonRequired])))

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		By("verify node-maintenance obj(s) have been deleted")
		nms = &maintenancev1alpha1.NodeMaintenanceList{}
		k8sClient.List(testCtx, nms)
		Expect(len(nms.Items)).To(BeZero())

		By("verify nodes are in 'upgrade-done' state")
		nodes := &corev1.NodeList{}
		err := k8sClient.List(testCtx, nodes)
		Expect(err).NotTo(HaveOccurred())
		for _, node := range nodes.Items {
			Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeRequestorModeAnnotationKey()))
			Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeInitialStateAnnotationKey()))
			Expect(getNodeUpgradeState(&node)).To(Equal(upgrade.UpgradeStateDone))
		}
	})

	It("UpgradeStateManager should move to 'uncordon-required' while using upgrade requestor mode"+
		"and shared-requestor flow", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		testRequestorID = SecondaryTestRequestorID
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateValidationRequired, namespace,
			map[string]string{upgrade.GetUpgradeRequestorModeAnnotationKey(): "true",
				fmt.Sprintf(upgrade.UpgradeRequestorModeAnnotationKeyFmt, "ofed"): "true",
				upgrade.GetUpgradeInitialStateAnnotationKey():                     "true"}, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: false,
			},
		}
		By("verify node-maintenance obj(s) exists")
		nms := &maintenancev1alpha1.NodeMaintenanceList{}
		k8sClient.List(testCtx, nms)
		Expect(len(nms.Items)).To(Equal(len(clusterState.NodeStates[upgrade.UpgradeStateValidationRequired])))

		By("update node-maintenance obj(s) additional requestors list")
		for _, item := range nms.Items {
			if item.Spec.AdditionalRequestors == nil {
				item.Spec.AdditionalRequestors = make([]string, 0)
			}
			originalNm := item.DeepCopy()
			item.Spec.AdditionalRequestors = append(item.Spec.AdditionalRequestors, PrimaryTestRequestorID)
			patch := client.MergeFromWithOptions(originalNm, client.MergeFromWithOptimisticLock{})
			err := k8sClient.Patch(testCtx, &item, patch)
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		By("verify nodes is in 'uncordon-required' state")

		nodes := &corev1.NodeList{}
		err := k8sClient.List(testCtx, nodes)
		Expect(err).NotTo(HaveOccurred())
		for _, node := range nodes.Items {
			Expect(node.Annotations).To(HaveKey(upgrade.GetUpgradeRequestorModeAnnotationKey()))
			Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeInitialStateAnnotationKey()))
			Expect(getNodeUpgradeState(&node)).To(Equal(upgrade.UpgradeStateUncordonRequired))
		}
	})

	It("UpgradeStateManager should move to 'uncordon-required' while using upgrade requestor mode."+
		"not-owning node-maintenance obj while new shared-requestor added", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		testRequestorID = SecondaryTestRequestorID
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateValidationRequired, namespace,
			map[string]string{upgrade.GetUpgradeInitialStateAnnotationKey(): "true",
				upgrade.GetUpgradeRequestorModeAnnotationKey(): "true"}, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}
		By("verify node-maintenance obj(s) exists")
		nms := &maintenancev1alpha1.NodeMaintenanceList{}
		k8sClient.List(testCtx, nms)
		Expect(len(nms.Items)).To(Equal(len(clusterState.NodeStates[upgrade.UpgradeStateValidationRequired])))

		By("update node-maintenance obj(s) additional requestors list")
		for _, item := range nms.Items {
			if item.Spec.AdditionalRequestors == nil {
				item.Spec.AdditionalRequestors = make([]string, 0)
			}
			originalNm := item.DeepCopy()
			item.Spec.AdditionalRequestors = append(item.Spec.AdditionalRequestors, PrimaryTestRequestorID)
			patch := client.MergeFromWithOptions(originalNm, client.MergeFromWithOptimisticLock{})
			err := k8sClient.Patch(testCtx, &item, patch)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())

		node := &corev1.Node{}
		err := k8sClient.Get(testCtx, client.ObjectKey{Name: "node-1", Namespace: namespace}, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateUncordonRequired))
	})

	It("UpgradeStateManager should move to 'upgrade-done' while using upgrade requestor mode"+
		"and shared-requestor flow", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		testRequestorID = SecondaryTestRequestorID
		clusterState := withClusterUpgradeState(3, upgrade.UpgradeStateUncordonRequired, namespace,
			map[string]string{upgrade.GetUpgradeRequestorModeAnnotationKey(): "true",
				fmt.Sprintf(upgrade.UpgradeRequestorModeAnnotationKeyFmt, "ofed"): "true",
				upgrade.GetUpgradeInitialStateAnnotationKey():                     "true"}, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}
		By("verify node-maintenance obj(s) exists")
		nms := &maintenancev1alpha1.NodeMaintenanceList{}
		k8sClient.List(testCtx, nms)
		Expect(len(nms.Items)).To(Equal(len(clusterState.NodeStates[upgrade.UpgradeStateUncordonRequired])))

		By("update node-maintenance obj(s) additional requestors list")
		for _, item := range nms.Items {
			if item.Spec.AdditionalRequestors == nil {
				item.Spec.AdditionalRequestors = make([]string, 0)
			}
			originalNm := item.DeepCopy()
			item.Spec.AdditionalRequestors = append(item.Spec.AdditionalRequestors, PrimaryTestRequestorID)
			patch := client.MergeFromWithOptions(originalNm, client.MergeFromWithOptimisticLock{})
			err := k8sClient.Patch(testCtx, &item, patch)
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		By("verify nodes is in 'upgrade-done' state")

		nodes := &corev1.NodeList{}
		err := k8sClient.List(testCtx, nodes)
		Expect(err).NotTo(HaveOccurred())
		for _, node := range nodes.Items {
			Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeRequestorModeAnnotationKey()))
			Expect(getNodeUpgradeState(&node)).To(Equal(upgrade.UpgradeStateDone))
		}

		By("verify node-maintenance obj(s) exists")
		nms = &maintenancev1alpha1.NodeMaintenanceList{}
		k8sClient.List(testCtx, nms)
		Expect(len(nms.Items)).To(Equal(len(clusterState.NodeStates[upgrade.UpgradeStateUncordonRequired])))
	})

	It("UpgradeStateManager should keep a node in 'uncordon-required' until the requestor is removed "+
		"from a shared nodeMaintenance while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, false)
		testRequestorID = SecondaryTestRequestorID
		clusterState := withClusterUpgradeState(1, upgrade.UpgradeStateUncordonRequired, namespace,
			map[string]string{upgrade.GetUpgradeRequestorModeAnnotationKey(): "true"}, true)
		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
			DrainSpec: &v1alpha1.DrainSpec{
				Enable: true,
			},
		}

		nodeState := clusterState.NodeStates[upgrade.UpgradeStateUncordonRequired][0]
		nm := &maintenancev1alpha1.NodeMaintenance{}
		Expect(k8sClient.Get(testCtx, client.ObjectKeyFromObject(nodeState.NodeMaintenance), nm)).To(Succeed())
		nm.Spec.AdditionalRequestors = []string{PrimaryTestRequestorID}
		Expect(k8sClient.Update(testCtx, nm)).To(Succeed())
		// Another requestor changes the object after the pass read it, so the release patch gets a conflict.
		nodeState.NodeMaintenance = nm.DeepCopy()
		nm.Spec.AdditionalRequestors = append(nm.Spec.AdditionalRequestors, "other.requestor.com")
		Expect(k8sClient.Update(testCtx, nm)).To(Succeed())

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).NotTo(Succeed())
		Expect(getNodeUpgradeState(getNode(nodeState.Node.Name))).To(Equal(upgrade.UpgradeStateUncordonRequired))

		Expect(k8sClient.Get(testCtx, client.ObjectKeyFromObject(nm), nm)).To(Succeed())
		nodeState.NodeMaintenance = nm
		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		Expect(getNodeUpgradeState(getNode(nodeState.Node.Name))).To(Equal(upgrade.UpgradeStateDone))
		Expect(k8sClient.Get(testCtx, client.ObjectKeyFromObject(nm), nm)).To(Succeed())
		Expect(nm.Spec.AdditionalRequestors).To(Equal([]string{"other.requestor.com"}))
	})

	It("UpgradeStateManager should move outdated node to UpgradeRequired states with orphaned pod if 'upgrade-requested' "+
		"while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		orphanedPod := &corev1.Pod{}
		UnknownToUpgradeRequiredNode := NewNode("node-1").WithUpgradeState(upgrade.UpgradeStateUnknown).
			WithAnnotations(map[string]string{upgrade.GetUpgradeRequestedAnnotationKey(): "true"}).Create()
		DoneToUpgradeRequiredNode := NewNode("node-2").WithUpgradeState(upgrade.UpgradeStateDone).
			WithAnnotations(map[string]string{upgrade.GetUpgradeRequestedAnnotationKey(): "true"}).Create()

		clusterState := upgrade.NewClusterUpgradeState()
		unknownNodes := []*upgrade.NodeUpgradeState{
			{Node: UnknownToUpgradeRequiredNode, DriverPod: orphanedPod, DriverDaemonSet: nil},
		}
		doneNodes := []*upgrade.NodeUpgradeState{
			{Node: DoneToUpgradeRequiredNode, DriverPod: orphanedPod, DriverDaemonSet: nil},
		}
		clusterState.NodeStates[upgrade.UpgradeStateUnknown] = unknownNodes
		clusterState.NodeStates[upgrade.UpgradeStateDone] = doneNodes

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
		Expect(getNodeUpgradeState(UnknownToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
		Expect(getNodeUpgradeState(DoneToUpgradeRequiredNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
	})

	It("UpgradeStateManager should move up-to-date nodes with safe driver loading annotation "+
		"to UpgradeRequired state, while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		safeLoadAnnotationKey := upgrade.GetUpgradeDriverWaitForSafeLoadAnnotationKey()
		daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
		upToDatePod := &corev1.Pod{
			ObjectMeta: v1.ObjectMeta{Labels: map[string]string{upgrade.PodControllerRevisionHashLabelKey: "test-hash-12345"}}}

		waitForSafeLoadNode := NewNode(fmt.Sprintf("node1-%s", id)).
			WithAnnotations(map[string]string{safeLoadAnnotationKey: "true"}).
			Create()
		clusterState := upgrade.NewClusterUpgradeState()
		clusterState.NodeStates[upgrade.UpgradeStateDone] = []*upgrade.NodeUpgradeState{{
			Node: waitForSafeLoadNode, DriverPod: upToDatePod, DriverDaemonSet: daemonSet,
		}}

		provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
		stateManager.NodeUpgradeStateProvider = provider

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, &v1alpha1.DriverUpgradePolicySpec{AutoUpgrade: true})).To(Succeed())
		Expect(getNodeUpgradeState(waitForSafeLoadNode)).To(Equal(upgrade.UpgradeStateUpgradeRequired))
	})
	It("UpgradeStateManager should move pod to UpgradeDone state"+
		"if it's in ValidationRequired, validation has completed, and node was initially Unschedulable "+
		"while using upgrade requestor mode", func() {
		namespace := createNamespace(fmt.Sprintf("namespace-%s", id)).Name
		withUpgradeRequestorMode(testCtx, namespace, true)
		node := NewNode(fmt.Sprintf("node1-%s", id)).
			WithUpgradeState(upgrade.UpgradeStateValidationRequired).
			WithAnnotations(map[string]string{upgrade.GetUpgradeInitialStateAnnotationKey(): "true"}).
			Unschedulable(true).
			Create()

		_ = NewPod(fmt.Sprintf("pod-%s", id), namespace, node.Name).
			WithLabels(map[string]string{"app": "validator"}).
			Create()

		clusterState := upgrade.NewClusterUpgradeState()
		clusterState.NodeStates[upgrade.UpgradeStateValidationRequired] = []*upgrade.NodeUpgradeState{
			{
				Node:            node,
				DriverPod:       &corev1.Pod{},
				DriverDaemonSet: &appsv1.DaemonSet{},
			},
		}

		policy := &v1alpha1.DriverUpgradePolicySpec{
			AutoUpgrade: true,
		}

		commonStateManager := stateManager.WithValidationEnabled("app=validator")
		Expect(commonStateManager.IsValidationEnabled()).To(Equal(true))
		// do not mock NodeUpgradeStateProvider as it is used during ProcessUpgradeValidationRequiredNodes()
		provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
		stateManager.NodeUpgradeStateProvider = provider

		Expect(stateManagerInterface.ApplyState(testCtx, &clusterState, policy)).To(Succeed())
		Expect(getNodeUpgradeState(node)).To(Equal(upgrade.UpgradeStateDone))
		// unschedulable annotation should be removed
		Expect(isUnschedulableAnnotationPresent(node)).To(Equal(false))
	})

})

// revisionHashPodManager returns a PodManager mock that returns hash and err for each
// DaemonSet revision hash read. hash is a string or a func(context.Context, *appsv1.DaemonSet) string.
func revisionHashPodManager(hash any, err error) *mocks.PodManager {
	podManagerMock := &mocks.PodManager{}
	podManagerMock.On("SchedulePodsRestart", mock.Anything, mock.Anything).Return(nil)
	podManagerMock.
		On("GetPodControllerRevisionHash", mock.Anything).
		Return(
			func(pod *corev1.Pod) string {
				return pod.Labels[upgrade.PodControllerRevisionHashLabelKey]
			},
			func(pod *corev1.Pod) error {
				return nil
			},
		)
	podManagerMock.On("GetDaemonsetControllerRevisionHash", mock.Anything, mock.Anything).Return(hash, err)
	return podManagerMock
}

// setNodeTaints replaces the taints of a node. The API server adds node.kubernetes.io/not-ready:NoSchedule
// to every new node, and the node lifecycle controller removes it when the node is Ready. envtest does not
// run that controller, so tests call setNodeTaints to get the taints of a Ready node.
func setNodeTaints(node *corev1.Node, taints ...corev1.Taint) {
	node.Spec.Taints = taints
	Expect(k8sClient.Update(context.TODO(), node)).To(Succeed())
}

func nodeWithUpgradeState(state string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: v1.ObjectMeta{
			Labels:      map[string]string{upgrade.GetUpgradeStateLabelKey(): state},
			Annotations: map[string]string{},
		},
	}
}

func removeFinalizersOrDelete(testCtx context.Context, nm *maintenancev1alpha1.NodeMaintenance) error {
	var err error
	instanceFinalizers := nm.GetFinalizers()
	if len(instanceFinalizers) == 0 {
		err = k8sClient.Delete(testCtx, nm)
		return err
	}

	nm.SetFinalizers([]string{})
	err = k8sClient.Update(testCtx, nm)
	if err != nil && k8serrors.IsNotFound(err) {
		err = nil
		Expect(err).NotTo(HaveOccurred())
	}

	return err
}

func withClusterUpgradeState(nodeCount int, nodeState string, namespace string,
	annotations map[string]string, withNodeMaintenance bool) upgrade.ClusterUpgradeState {
	clusterState := upgrade.NewClusterUpgradeState()

	daemonSet := &appsv1.DaemonSet{ObjectMeta: v1.ObjectMeta{}}
	for i := 1; i <= nodeCount; i++ {
		nodeName := fmt.Sprintf("node-%d", i)
		nodeUpgradeState := &upgrade.NodeUpgradeState{
			Node: NewNode(nodeName).WithUpgradeState(nodeState).
				WithAnnotations(annotations).Create(),
			DriverPod:       NewPod(fmt.Sprintf("pod-%d", i), namespace, nodeName).Create(),
			DriverDaemonSet: daemonSet,
		}
		if withNodeMaintenance {
			nodeUpgradeState.NodeMaintenance = NewNodeMaintenance(nodeName, namespace).Create()
		}
		clusterState.NodeStates[nodeState] =
			append(clusterState.NodeStates[nodeState], nodeUpgradeState)
	}

	return clusterState

}

func withUpgradeRequestorMode(testCtx context.Context, namespace string, useCustomPrefix bool) {
	var (
		err    error
		prefix string
	)
	if useCustomPrefix {
		prefix = "test"
	}
	os.Setenv("MAINTENANCE_OPERATOR_ENABLED", "true")
	os.Setenv("MAINTENANCE_OPERATOR_REQUESTOR_NAMESPACE", namespace)
	os.Setenv("MAINTENANCE_OPERATOR_REQUESTOR_ID", testRequestorID)
	os.Setenv("MAINTENANCE_OPERATOR_NODE_MAINTENANCE_PREFIX", prefix)

	opts.Requestor = upgrade.GetRequestorOptsFromEnvs()

	stateManagerInterface, err = upgrade.NewClusterUpgradeStateManager(log, k8sConfig, k8sClient,
		eventRecorder, upgrade.StateOptions{Requestor: opts.Requestor})
	Expect(err).NotTo(HaveOccurred())

	stateManager, _ = stateManagerInterface.(*upgrade.ClusterUpgradeStateManagerImpl)
	provider := upgrade.NewNodeUpgradeStateProvider(k8sClient, log, eventRecorder)
	stateManager.NodeUpgradeStateProvider = provider
	stateManager.DrainManager = &drainManager
	stateManager.CordonManager = &cordonManager
	stateManager.PodManager = &podManager
	stateManager.ValidationManager = &validationManager
}
