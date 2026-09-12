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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	upgrade "github.com/NVIDIA/k8s-operator-libs/pkg/upgrade"
)

func setUnschedulableAs(node *corev1.Node, fieldManager string, unschedulable bool) *corev1.Node {
	patch := fmt.Sprintf(`{"spec":{"unschedulable":%t}}`, unschedulable)
	updated, err := k8sInterface.CoreV1().Nodes().Patch(context.TODO(), node.Name,
		types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{FieldManager: fieldManager})
	Expect(err).NotTo(HaveOccurred())
	return updated
}

func removeAnnotationAs(node *corev1.Node, fieldManager, key string) *corev1.Node {
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:null}}}`, key)
	updated, err := k8sInterface.CoreV1().Nodes().Patch(context.TODO(), node.Name,
		types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{FieldManager: fieldManager})
	Expect(err).NotTo(HaveOccurred())
	return updated
}

var _ = Describe("CordonManager tests", func() {
	It("CordonManager should mark a node as schedulable/unschedulable", func() {
		// A node created without fields never gets managedFields, unlike kubelet-registered nodes.
		node := NewNode("test-node").Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		err := cordonManager.Cordon(testCtx, node)
		Expect(err).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeControllerCordonClaimAnnotationKey(), "true"))
		err = cordonManager.Uncordon(testCtx, node)
		Expect(err).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
	})

	It("CordonManager should preserve the driver-manager claim when releasing its own", func() {
		node := NewNode("shared-cordon-node").
			WithAnnotations(map[string]string{upgrade.DriverManagerCordonClaimAnnotation: "true"}).
			Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())

		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.DriverManagerCordonClaimAnnotation, "true"))
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
	})

	It("CordonManager should not claim a cordon recorded as external", func() {
		node := NewNode("external-cordon-node").
			WithAnnotations(map[string]string{upgrade.GetUpgradeInitialStateAnnotationKey(): "true"}).
			Unschedulable(true).
			Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())

		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
	})

	It("CordonManager should record an administrator cordon and keep it on uncordon", func() {
		node := NewNode("admin-cordon-node").Unschedulable(true).CreateAs("kubectl-cordon")

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeInitialStateAnnotationKey(), "true"))
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))

		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
	})

	It("CordonManager should not treat a driver-manager \"true\" recording as a claim", func() {
		node := NewNode("dm-recorded-admin-cordon-node").
			WithAnnotations(map[string]string{upgrade.DriverManagerInitialUnschedulableAnnotation: "true"}).
			Unschedulable(true).
			CreateAs(upgrade.DriverManagerFieldManager)

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeInitialStateAnnotationKey(), "true"))
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
	})

	It("CordonManager should clear a stale initial state once the node was uncordoned", func() {
		node := NewNode("stale-initial-state-node").
			WithAnnotations(map[string]string{upgrade.GetUpgradeInitialStateAnnotationKey(): "true"}).
			Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeControllerCordonClaimAnnotationKey(), "true"))
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeInitialStateAnnotationKey()))
	})

	It("CordonManager should record a cordon someone else re-applied and drop the stale claim", func() {
		node := NewNode("reapplied-cordon-node").Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		// kubectl uncordon leaves the claim annotation behind.
		setUnschedulableAs(node, "kubectl-cordon", false)
		node = setUnschedulableAs(node, "kubectl-cordon", true)
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeControllerCordonClaimAnnotationKey(), "true"))

		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeInitialStateAnnotationKey(), "true"))
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
	})

	It("CordonManager should leave a cordon re-applied mid-upgrade in place on uncordon", func() {
		node := NewNode("reapplied-mid-upgrade-node").Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		setUnschedulableAs(node, "kubectl-cordon", false)
		node = setUnschedulableAs(node, "kubectl-cordon", true)

		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
	})

	It("CordonManager should keep a cordon re-applied mid-upgrade when uncordon is retried", func() {
		node := NewNode("reapplied-uncordon-retry-node").Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		setUnschedulableAs(node, "kubectl-cordon", false)
		node = setUnschedulableAs(node, "kubectl-cordon", true)

		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeInitialStateAnnotationKey(), "true"))

		// A failed move to upgrade-done leaves the node in uncordon-required, so Uncordon runs again.
		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
	})

	It("CordonManager should not adopt or release another driver's cordon claim", func() {
		DeferCleanup(upgrade.SetDriverName, upgrade.DriverName)
		node := NewNode("other-driver-claim-node").Create()

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		gpuClaimKey := upgrade.GetUpgradeControllerCordonClaimAnnotationKey()

		upgrade.SetDriverName("ofed")
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeInitialStateAnnotationKey(), "true"))
		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Annotations).To(HaveKeyWithValue(gpuClaimKey, "true"))

		upgrade.SetDriverName("gpu")
		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Annotations).NotTo(HaveKey(gpuClaimKey))
	})

	It("CordonManager should uncordon when driver-manager has handed its cordon over", func() {
		node := NewNode("dm-handoff-node").
			WithAnnotations(map[string]string{
				upgrade.DriverManagerCordonClaimAnnotation:          "true",
				upgrade.DriverManagerInitialUnschedulableAnnotation: "false",
			}).
			Unschedulable(true).
			CreateAs(upgrade.DriverManagerFieldManager)

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeControllerCordonClaimAnnotationKey(), "true"))

		// driver-manager releases while the controller holds the cordon and keeps its "false" recording.
		node = removeAnnotationAs(node, upgrade.DriverManagerFieldManager, upgrade.DriverManagerCordonClaimAnnotation)

		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Annotations).NotTo(HaveKey(upgrade.GetUpgradeControllerCordonClaimAnnotationKey()))
		Expect(node.Annotations).NotTo(HaveKey(upgrade.DriverManagerInitialUnschedulableAnnotation))
	})

	It("CordonManager should uncordon a node cordoned by a controller without the claim annotation", func() {
		node := NewNode("legacy-controller-cordon-node").Unschedulable(true).CreateAs("gpu-operator")

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Uncordon(testCtx, node)).To(Succeed())
		Expect(node.Spec.Unschedulable).To(BeFalse())
	})

	It("CordonManager should accept a requestor-mode claim on a maintenance operator cordon", func() {
		node := NewNode("requestor-cordon-node").
			WithAnnotations(map[string]string{
				upgrade.GetUpgradeControllerCordonClaimAnnotationKey(): "true",
				upgrade.GetUpgradeRequestorModeAnnotationKey(): "true",
			}).
			Unschedulable(true).
			CreateAs("maintenance-operator")

		cordonManager := upgrade.NewCordonManager(k8sInterface, log)
		Expect(cordonManager.Cordon(testCtx, node)).To(Succeed())
		Expect(node.Annotations).To(HaveKeyWithValue(upgrade.GetUpgradeControllerCordonClaimAnnotationKey(), "true"))
	})
})
