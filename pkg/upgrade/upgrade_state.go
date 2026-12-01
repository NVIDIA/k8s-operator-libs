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

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/NVIDIA/k8s-operator-libs/api/upgrade/v1alpha1"
	"github.com/NVIDIA/k8s-operator-libs/pkg/consts"
)

// ClusterUpgradeStateManager is an interface for performing cluster upgrades of driver containers
type ClusterUpgradeStateManager interface {
	CommonUpgradeStateManager
	// WithPodDeletionEnabled provides an option to enable the optional 'pod-deletion'
	// state and pass a custom PodDeletionFilter to use
	WithPodDeletionEnabled(filter PodDeletionFilter) ClusterUpgradeStateManager
	// WithValidationEnabled provides an option to enable the optional 'validation' state
	// and pass a podSelector to specify which pods are performing the validation
	WithValidationEnabled(podSelector string) ClusterUpgradeStateManager
	// WithRestartOnlyPredicate registers an optional predicate (see RestartOnlyPredicate);
	// a nil predicate, the default, keeps the full upgrade flow for every out-of-sync node.
	WithRestartOnlyPredicate(predicate RestartOnlyPredicate) ClusterUpgradeStateManager
	// BuildState builds a point-in-time snapshot of the driver upgrade state in the cluster.
	// Each non-nil filter must accept a DaemonSet, or BuildState skips that DaemonSet and its pods.
	// Filters apply only to DaemonSets. BuildState always includes pods that have no controller.
	// BuildState also adds nodes in pod-restart-required that have no driver pod, with a nil DriverPod.
	BuildState(ctx context.Context, namespace string,
		driverLabels map[string]string, filters ...DaemonSetFilter) (*ClusterUpgradeState, error)
	// ApplyState receives a complete cluster upgrade state and, based on upgrade policy, processes each node's state.
	// Based on the current state of the node, it is calculated if the node can be moved to the next state right now
	// or whether any actions need to be scheduled for the node to move to the next state.
	// The function is stateless and idempotent. If the error was returned before all nodes' states were processed,
	// ApplyState would be called again and complete the processing - all the decisions are based on the input data.
	ApplyState(ctx context.Context,
		currentState *ClusterUpgradeState, upgradePolicy *v1alpha1.DriverUpgradePolicySpec) (err error)
}

// ClusterUpgradeStateManagerImpl serves as a state machine for the ClusterUpgradeState
// It processes each node and based on its state schedules the required jobs to change their state to the next one
type ClusterUpgradeStateManagerImpl struct {
	*CommonUpgradeManagerImpl
	inplace   ProcessNodeStateManager
	requestor ProcessNodeStateManager
	opts      StateOptions
}

// NewClusterUpgradeStateManager creates a new instance of ClusterUpgradeStateManagerImpl
func NewClusterUpgradeStateManager(
	log logr.Logger,
	k8sConfig *rest.Config,
	eventRecorder record.EventRecorder,
	opts StateOptions) (ClusterUpgradeStateManager, error) {
	commonmanager, err := NewCommonUpgradeStateManager(log, k8sConfig, Scheme, eventRecorder)
	if err != nil {
		return nil, fmt.Errorf("failed to create commonmanager upgrade state manager. %v", err)
	}
	requestor, err := NewRequestorNodeStateManagerImpl(commonmanager, opts.Requestor)
	if err != nil && err != ErrNodeMaintenanceUpgradeDisabled {
		return nil, fmt.Errorf("failed to create requestor upgrade state manager. %v", err)
	}

	inplace, err := NewInplaceNodeStateManagerImpl(commonmanager)
	if err != nil {
		return nil, fmt.Errorf("failed to create inplace upgrade state manager. %v", err)
	}

	manager := &ClusterUpgradeStateManagerImpl{
		CommonUpgradeManagerImpl: commonmanager,
		requestor:                requestor,
		inplace:                  inplace,
		opts:                     opts,
	}

	return manager, nil
}

type StateOptions struct {
	Requestor RequestorOptions
}

// DaemonSetFilter returns whether a matching DaemonSet should be included in the upgrade state.
type DaemonSetFilter func(*appsv1.DaemonSet) bool

// BuildState builds a point-in-time snapshot of the driver upgrade state in the cluster.
func (m *ClusterUpgradeStateManagerImpl) BuildState(ctx context.Context, namespace string,
	driverLabels map[string]string, filters ...DaemonSetFilter) (*ClusterUpgradeState, error) {
	m.Log.V(consts.LogLevelInfo).Info("Building state")

	upgradeState := NewClusterUpgradeState()

	daemonSets, err := m.GetDriverDaemonSets(ctx, namespace, driverLabels)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to get driver DaemonSet list")
		return nil, err
	}

	// Unrelated DaemonSets may be scaling down or terminating. Exclude them and their pods
	// so they cannot block the caller's upgrades.
	for uid, ds := range daemonSets {
		for _, filter := range filters {
			if filter != nil && !filter(ds) {
				delete(daemonSets, uid)
				break
			}
		}
	}

	m.Log.V(consts.LogLevelDebug).Info("Got driver DaemonSets", "length", len(daemonSets))

	// Get list of driver pods
	podList := &corev1.PodList{}

	err = m.K8sClient.List(ctx, podList,
		client.InNamespace(namespace),
		client.MatchingLabels(driverLabels),
	)

	if err != nil {
		return nil, err
	}

	podsByOwner := m.GetPodsByDSOwner(daemonSets, podList.Items)
	filteredPodList := []corev1.Pod{}
	for _, ds := range daemonSets {
		filteredPodList = append(filteredPodList, podsByOwner[ds.UID]...)
	}

	// Collect also orphaned driver pods
	filteredPodList = append(filteredPodList, podsByOwner[NoOwner]...)

	upgradeStateLabel := GetUpgradeStateLabelKey()

	for _, pod := range m.driverPodPerNode(filteredPodList) {
		var ownerDaemonSet *appsv1.DaemonSet
		owner := metav1.GetControllerOfNoCopy(pod)
		if owner != nil {
			ownerDaemonSet = daemonSets[owner.UID]
		}
		nodeState, err := m.buildNodeUpgradeState(ctx, pod, ownerDaemonSet)
		if k8serrors.IsNotFound(err) {
			m.Log.V(consts.LogLevelInfo).Info("Node of driver pod does not exist, skipping pod",
				"pod", pod.Name, "node", pod.Spec.NodeName)
			continue
		}
		if err != nil {
			m.Log.V(consts.LogLevelError).Error(err, "Failed to build node upgrade state for pod", "pod", pod)
			return nil, err
		}
		nodeStateLabel := nodeState.Node.Labels[upgradeStateLabel]
		if nodeStateLabel == UpgradeStateUpgradeRequired || nodeStateLabel == UpgradeStatePodRestartRequired {
			nodeState.DriverPodBlockedReason = driverPodBlockedReason(m.Log, nodeState.Node,
				daemonSetsSelectingNode(nodeState.Node, daemonSets))
		}
		upgradeState.NodeStates[nodeStateLabel] = append(
			upgradeState.NodeStates[nodeStateLabel], nodeState)
	}

	if err := m.addNodesWithoutDriverPod(ctx, &upgradeState, daemonSets); err != nil {
		return nil, err
	}

	return &upgradeState, nil
}

// driverPodPerNode returns one driver pod for each node and skips pods that are not bound to a node.
// If more than one driver pod is bound to a node, it keeps a pod that is not terminating,
// and then a pod that has no controller over a pod that a DaemonSet controls.
func (m *ClusterUpgradeStateManagerImpl) driverPodPerNode(pods []corev1.Pod) []*corev1.Pod {
	result := make([]*corev1.Pod, 0, len(pods))
	indexByNode := make(map[string]int, len(pods))
	for i := range pods {
		pod := &pods[i]
		// Check if pod is already scheduled to a Node
		if pod.Spec.NodeName == "" && pod.Status.Phase == corev1.PodPending {
			m.Log.V(consts.LogLevelInfo).Info("Driver Pod has no NodeName, skipping", "pod", pod.Name)
			continue
		}
		index, found := indexByNode[pod.Spec.NodeName]
		if !found {
			indexByNode[pod.Spec.NodeName] = len(result)
			result = append(result, pod)
			continue
		}
		kept, skipped := result[index], pod
		if preferDriverPod(pod, result[index]) {
			kept, skipped = pod, result[index]
			result[index] = pod
		}
		m.Log.V(consts.LogLevelInfo).Info("Node has more than one driver pod, skipping one",
			"node", pod.Spec.NodeName, "kept", kept.Name, "skipped", skipped.Name)
	}
	return result
}

// preferDriverPod returns true if candidate replaces current as the driver pod of a node.
func preferDriverPod(candidate, current *corev1.Pod) bool {
	candidateTerminating := candidate.DeletionTimestamp != nil
	currentTerminating := current.DeletionTimestamp != nil
	if candidateTerminating != currentTerminating {
		return !candidateTerminating
	}
	return IsOrphanedPod(candidate) && !IsOrphanedPod(current)
}

// addNodesWithoutDriverPod adds an entry with a nil DriverPod for each node in pod-restart-required
// that has no entry in upgradeState and that a driver DaemonSet selects.
//
// The library deletes driver pods only in pod-restart-required, and only after that label is visible
// in the client. Thus a node that has no driver pod during its upgrade always has that label.
func (m *ClusterUpgradeStateManagerImpl) addNodesWithoutDriverPod(ctx context.Context,
	upgradeState *ClusterUpgradeState, daemonSets map[types.UID]*appsv1.DaemonSet) error {
	nodeList := &corev1.NodeList{}
	err := m.K8sClient.List(ctx, nodeList,
		client.MatchingLabels{GetUpgradeStateLabelKey(): UpgradeStatePodRestartRequired})
	if err != nil {
		return fmt.Errorf("failed to list nodes in state %s: %w", UpgradeStatePodRestartRequired, err)
	}

	nodesWithEntry := make(map[string]bool)
	for _, nodeStates := range upgradeState.NodeStates {
		for _, nodeState := range nodeStates {
			nodesWithEntry[nodeState.Node.Name] = true
		}
	}

	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		if nodesWithEntry[node.Name] {
			continue
		}
		selecting := daemonSetsSelectingNode(node, daemonSets)
		if len(selecting) == 0 {
			m.Log.V(consts.LogLevelDebug).Info("No driver DaemonSet selects the node, skipping", "node", node.Name)
			continue
		}
		nodeState := &NodeUpgradeState{
			Node:                   node,
			DriverPodBlockedReason: driverPodBlockedReason(m.Log, node, selecting),
		}
		if len(selecting) == 1 {
			nodeState.DriverDaemonSet = selecting[0]
		}
		m.Log.V(consts.LogLevelInfo).Info("Node has no driver pod", "node", node.Name,
			"state", UpgradeStatePodRestartRequired, "blockedReason", nodeState.DriverPodBlockedReason)
		upgradeState.NodeStates[UpgradeStatePodRestartRequired] = append(
			upgradeState.NodeStates[UpgradeStatePodRestartRequired], nodeState)
	}
	return nil
}

// daemonSetsSelectingNode returns the DaemonSets whose pod template nodeSelector matches the node labels.
// It does not evaluate node affinity.
func daemonSetsSelectingNode(node *corev1.Node,
	daemonSets map[types.UID]*appsv1.DaemonSet) []*appsv1.DaemonSet {
	selecting := make([]*appsv1.DaemonSet, 0, len(daemonSets))
	for _, ds := range daemonSets {
		if labels.SelectorFromSet(ds.Spec.Template.Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
			selecting = append(selecting, ds)
		}
	}
	return selecting
}

// daemonSetDefaultTolerations are the tolerations that the DaemonSet controller adds to every pod it creates.
// The list is a copy of AddOrUpdateDaemonPodTolerations in k8s.io/kubernetes
// pkg/controller/daemon/util/daemonset_util.go. The controller adds the network-unavailable
// toleration only to pods with hostNetwork; see daemonSetPodTolerations.
var daemonSetDefaultTolerations = []corev1.Toleration{
	{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	{Key: corev1.TaintNodeDiskPressure, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
	{Key: corev1.TaintNodeMemoryPressure, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
	{Key: corev1.TaintNodePIDPressure, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
	{Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
}

// daemonSetPodTolerations returns the tolerations of a pod that the DaemonSet controller creates for ds.
func daemonSetPodTolerations(ds *appsv1.DaemonSet) []corev1.Toleration {
	spec := &ds.Spec.Template.Spec
	tolerations := slices.Concat(spec.Tolerations, daemonSetDefaultTolerations)
	if spec.HostNetwork {
		tolerations = append(tolerations, corev1.Toleration{Key: corev1.TaintNodeNetworkUnavailable,
			Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule})
	}
	return tolerations
}

// driverPodBlockedReason returns the reason none of the given DaemonSets would create a pod on the node now.
// A DaemonSet does not create a pod on a node that has a NoSchedule or NoExecute taint that the pod does not
// tolerate. The result is empty if one of the DaemonSets would create the pod, or if daemonSets is empty.
// It checks only taints; the caller selects the DaemonSets that match the node.
func driverPodBlockedReason(log logr.Logger, node *corev1.Node, daemonSets []*appsv1.DaemonSet) string {
	reason := ""
	for _, ds := range daemonSets {
		taint := untoleratedTaint(log, node.Spec.Taints, daemonSetPodTolerations(ds))
		if taint == nil {
			return ""
		}
		if reason == "" {
			reason = fmt.Sprintf("driver DaemonSet %s does not tolerate node taint %s", ds.Name, taint.ToString())
		}
	}
	return reason
}

// untoleratedTaint returns the first NoSchedule or NoExecute taint that no toleration tolerates, or nil.
func untoleratedTaint(log logr.Logger, taints []corev1.Taint, tolerations []corev1.Toleration) *corev1.Taint {
	for i := range taints {
		taint := &taints[i]
		if taint.Effect != corev1.TaintEffectNoSchedule && taint.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		tolerated := slices.ContainsFunc(tolerations, func(toleration corev1.Toleration) bool {
			return toleration.ToleratesTaint(log, taint, false)
		})
		if !tolerated {
			return taint
		}
	}
	return nil
}

// ApplyState receives a complete cluster upgrade state and, based on upgrade policy, processes each node's state.
// Based on the current state of the node, it is calculated if the node can be moved to the next state right now
// or whether any actions need to be scheduled for the node to move to the next state.
// The function is stateless and idempotent. If the error was returned before all nodes' states were processed,
// ApplyState would be called again and complete the processing - all the decisions are based on the input data.
func (m *ClusterUpgradeStateManagerImpl) ApplyState(ctx context.Context,
	currentState *ClusterUpgradeState, upgradePolicy *v1alpha1.DriverUpgradePolicySpec) (err error) {
	m.Log.V(consts.LogLevelInfo).Info("State Manager, got state update")

	if currentState == nil {
		return fmt.Errorf("currentState should not be empty")
	}

	if upgradePolicy == nil || !upgradePolicy.AutoUpgrade {
		m.Log.V(consts.LogLevelInfo).Info("Driver auto upgrade is disabled, skipping")
		return nil
	}

	m.Log.V(consts.LogLevelInfo).Info("Node states:",
		"Unknown", len(currentState.NodeStates[UpgradeStateUnknown]),
		UpgradeStateDone, len(currentState.NodeStates[UpgradeStateDone]),
		UpgradeStateUpgradeRequired, len(currentState.NodeStates[UpgradeStateUpgradeRequired]),
		UpgradeStateCordonRequired, len(currentState.NodeStates[UpgradeStateCordonRequired]),
		UpgradeStateWaitForJobsRequired, len(currentState.NodeStates[UpgradeStateWaitForJobsRequired]),
		UpgradeStatePodDeletionRequired, len(currentState.NodeStates[UpgradeStatePodDeletionRequired]),
		UpgradeStateFailed, len(currentState.NodeStates[UpgradeStateFailed]),
		UpgradeStateDrainRequired, len(currentState.NodeStates[UpgradeStateDrainRequired]),
		UpgradeStateNodeMaintenanceRequired, len(currentState.NodeStates[UpgradeStateNodeMaintenanceRequired]),
		UpgradeStatePostMaintenanceRequired, len(currentState.NodeStates[UpgradeStatePostMaintenanceRequired]),
		UpgradeStatePodRestartRequired, len(currentState.NodeStates[UpgradeStatePodRestartRequired]),
		UpgradeStateValidationRequired, len(currentState.NodeStates[UpgradeStateValidationRequired]),
		UpgradeStateUncordonRequired, len(currentState.NodeStates[UpgradeStateUncordonRequired]))

	// Determine the object to log this event
	// m.EventRecorder.Eventf(m.Namespace, v1.EventTypeNormal, GetEventReason(),
	// "InProgress: %d, MaxParallelUpgrades: %d, UpgradeSlotsAvailable: %s", upgradesInProgress,
	// upgradePolicy.MaxParallelUpgrades, upgradesAvailable)

	// First, check if unknown or ready nodes need to be upgraded
	err = m.ProcessDoneOrUnknownNodes(ctx, currentState, UpgradeStateUnknown)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to process nodes", "state", UpgradeStateUnknown)
		return err
	}
	err = m.ProcessDoneOrUnknownNodes(ctx, currentState, UpgradeStateDone)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to process nodes", "state", UpgradeStateDone)
		return err
	}
	// Start upgrade process for upgradesAvailable number of nodes
	err = m.ProcessUpgradeRequiredNodesWrapper(ctx, currentState, upgradePolicy)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(
			err, "Failed to process nodes", "state", UpgradeStateUpgradeRequired)
		return err
	}

	err = m.ProcessCordonRequiredNodes(ctx, currentState)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to cordon nodes")
		return err
	}

	err = m.ProcessWaitForJobsRequiredNodes(ctx, currentState, upgradePolicy.WaitForCompletion)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to waiting for required jobs to complete")
		return err
	}

	drainEnabled := upgradePolicy.DrainSpec != nil && upgradePolicy.DrainSpec.Enable
	err = m.ProcessPodDeletionRequiredNodes(ctx, currentState, upgradePolicy.PodDeletion, drainEnabled)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to delete pods")
		return err
	}

	// Schedule nodes for drain
	err = m.ProcessDrainNodes(ctx, currentState, upgradePolicy.DrainSpec)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to schedule nodes drain")
		return err
	}

	// TODO: in future versions we'll remove 'pod-restart-required' and use 'post-maintenance-required' instead
	// to indicate a general post maintennace node operations (e.g. restart driver pods, node reboot etc.)
	err = m.ProcessNodeMaintenanceRequiredNodesWrapper(ctx, currentState)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed for post maintenance")
		return err
	}

	err = m.ProcessPodRestartNodes(ctx, currentState)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed for 'pod-restart-required' state")
		return err
	}

	err = m.ProcessUpgradeFailedNodes(ctx, currentState)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to process nodes in 'upgrade-failed' state")
		return err
	}
	err = m.ProcessValidationRequiredNodes(ctx, currentState)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to validate driver upgrade")
		return err
	}

	err = m.ProcessUncordonRequiredNodesWrapper(ctx, currentState)
	if err != nil {
		m.Log.V(consts.LogLevelError).Error(err, "Failed to uncordon nodes")
		return err
	}
	m.Log.V(consts.LogLevelInfo).Info("State Manager, finished processing")
	return nil
}

func (m *ClusterUpgradeStateManagerImpl) GetRequestor() ProcessNodeStateManager {
	return m.requestor
}

func (m *ClusterUpgradeStateManagerImpl) ProcessUpgradeRequiredNodesWrapper(ctx context.Context,
	currentState *ClusterUpgradeState, upgradePolicy *v1alpha1.DriverUpgradePolicySpec) error {
	var err error
	// Start upgrade process for upgradesAvailable number of nodes
	if m.opts.Requestor.UseMaintenanceOperator {
		err = m.requestor.ProcessUpgradeRequiredNodes(ctx, currentState, upgradePolicy)
	} else {
		err = m.inplace.ProcessUpgradeRequiredNodes(ctx, currentState, upgradePolicy)
	}
	return err
}

func (m *ClusterUpgradeStateManagerImpl) ProcessNodeMaintenanceRequiredNodesWrapper(ctx context.Context,
	currentState *ClusterUpgradeState) error {
	var err error
	if m.opts.Requestor.UseMaintenanceOperator {
		if err = m.requestor.ProcessNodeMaintenanceRequiredNodes(ctx, currentState); err != nil {
			return err
		}
	}

	return err
}

func (m *ClusterUpgradeStateManagerImpl) ProcessUncordonRequiredNodesWrapper(ctx context.Context,
	currentState *ClusterUpgradeState) error {
	// The idea of calling both inplace and requestor ProcessUncordonRequiredNodes is to handle a case
	// where some nodes had already undergone inplace upgrage process, and yet to complete it,
	// before enabling requestor upgrade mode. In this case, although requestor upgrade mode is enabled,
	// inplace flow will keep processing pending nodes which already started inplace upgrade process.
	err := m.inplace.ProcessUncordonRequiredNodes(ctx, currentState)
	if err != nil {
		return err
	}
	if m.opts.Requestor.UseMaintenanceOperator {
		err = m.requestor.ProcessUncordonRequiredNodes(ctx, currentState)
	}
	return err
}

// WithPodDeletionEnabled provides an option to enable the optional 'pod-deletion' state and pass a custom
// PodDeletionFilter to use
func (m *ClusterUpgradeStateManagerImpl) WithPodDeletionEnabled(filter PodDeletionFilter) ClusterUpgradeStateManager {
	if filter == nil {
		m.Log.V(consts.LogLevelWarning).Info("Cannot enable PodDeletion state as PodDeletionFilter is nil")
		return m
	}
	m.PodManager = NewPodManager(m.K8sInterface, m.NodeUpgradeStateProvider, m.Log, filter, m.EventRecorder)
	m.podDeletionStateEnabled = true
	return m
}

// WithValidationEnabled provides an option to enable the optional 'validation' state and pass a podSelector to specify
// which pods are performing the validation
func (m *ClusterUpgradeStateManagerImpl) WithValidationEnabled(podSelector string) ClusterUpgradeStateManager {
	if podSelector == "" {
		m.Log.V(consts.LogLevelWarning).Info("Cannot enable Validation state as podSelector is empty")
		return m
	}
	m.ValidationManager = NewValidationManager(m.K8sInterface, m.Log, m.EventRecorder, m.NodeUpgradeStateProvider,
		podSelector)
	m.validationStateEnabled = true
	return m
}

// WithRestartOnlyPredicate registers an optional restart-only predicate; a nil predicate
// preserves the default full upgrade flow for every out-of-sync node.
func (m *ClusterUpgradeStateManagerImpl) WithRestartOnlyPredicate(
	predicate RestartOnlyPredicate) ClusterUpgradeStateManager {
	m.restartOnlyPredicate = predicate
	return m
}

// buildNodeUpgradeState creates a mapping between a node,
// the driver POD running on them and the daemon set, controlling this pod
func (m *ClusterUpgradeStateManagerImpl) buildNodeUpgradeState(
	ctx context.Context, pod *corev1.Pod, ds *appsv1.DaemonSet) (*NodeUpgradeState, error) {
	var nm client.Object
	node, err := m.NodeUpgradeStateProvider.GetNode(ctx, pod.Spec.NodeName)
	if err != nil {
		return nil, fmt.Errorf("unable to get node %s: %w", pod.Spec.NodeName, err)
	}

	if m.opts.Requestor.UseMaintenanceOperator {
		rum, ok := m.requestor.(*RequestorNodeStateManagerImpl)
		if !ok {
			return nil, fmt.Errorf("failed to cast rquestor upgrade manager: %v", err)
		}
		nm, err = rum.GetNodeMaintenanceObj(ctx, node.Name)
		if err != nil {
			return nil, fmt.Errorf("failed while trying to fetch nodeMaintennace obj: %v", err)
		}
	}

	upgradeStateLabel := GetUpgradeStateLabelKey()
	m.Log.V(consts.LogLevelInfo).Info("Node hosting a driver pod",
		"node", node.Name, "state", node.Labels[upgradeStateLabel])

	return &NodeUpgradeState{Node: node, DriverPod: pod, DriverDaemonSet: ds, NodeMaintenance: nm}, nil
}
