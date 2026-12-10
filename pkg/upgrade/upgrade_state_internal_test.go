/*
Copyright 2026 NVIDIA CORPORATION & AFFILIATES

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
	"testing"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func daemonSetNodeAffinity(nodeName string) *corev1.Affinity {
	return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchFields: []corev1.NodeSelectorRequirement{{
					Key:      metav1.ObjectNameField,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{nodeName},
				}},
			}},
		},
	}}
}

// pendingPod returns an unbound Pending pod with the node affinity that the DaemonSet controller sets.
func pendingPod(name string, owner types.UID, nodeName string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, OwnerReferences: []metav1.OwnerReference{controllerReference(owner)}},
		Spec:       corev1.PodSpec{Affinity: daemonSetNodeAffinity(nodeName)},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
}

func boundPod(name string, owner types.UID, nodeName string) corev1.Pod {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.PodSpec{NodeName: nodeName},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if owner != NoOwner {
		pod.OwnerReferences = []metav1.OwnerReference{controllerReference(owner)}
	}
	return pod
}

func TestPendingPodNode(t *testing.T) {
	now := metav1.Now()
	nodeNameField := func(p *corev1.Pod) *corev1.NodeSelectorRequirement {
		return &p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.
			NodeSelectorTerms[0].MatchFields[0]
	}
	tests := []struct {
		name   string
		mutate func(*corev1.Pod)
		want   string
	}{
		{name: "affinity set by the DaemonSet controller", mutate: func(*corev1.Pod) {}, want: "node-a"},
		{name: "bound pod", mutate: func(p *corev1.Pod) { p.Spec.NodeName = "node-a" }, want: ""},
		{name: "running pod", mutate: func(p *corev1.Pod) { p.Status.Phase = corev1.PodRunning }, want: ""},
		{name: "terminating pod", mutate: func(p *corev1.Pod) { p.DeletionTimestamp = &now }, want: ""},
		{name: "no affinity", mutate: func(p *corev1.Pod) { p.Spec.Affinity = nil }, want: ""},
		{name: "no node affinity", mutate: func(p *corev1.Pod) { p.Spec.Affinity.NodeAffinity = nil }, want: ""},
		{name: "no required node affinity", mutate: func(p *corev1.Pod) {
			p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = nil
		}, want: ""},
		{name: "other field key", mutate: func(p *corev1.Pod) { nodeNameField(p).Key = "metadata.namespace" },
			want: ""},
		{name: "NotIn operator", mutate: func(p *corev1.Pod) { nodeNameField(p).Operator = corev1.NodeSelectorOpNotIn },
			want: ""},
		{name: "two nodes", mutate: func(p *corev1.Pod) { nodeNameField(p).Values = []string{"node-a", "node-b"} },
			want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := pendingPod("pod", "ds", "node-a")
			tt.mutate(&pod)
			if got := pendingPodNode(&pod); got != tt.want {
				t.Errorf("pendingPodNode() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCountMissingDriverPods(t *testing.T) {
	m := &ClusterUpgradeStateManagerImpl{CommonUpgradeManagerImpl: &CommonUpgradeManagerImpl{Log: logr.Discard()}}
	tests := []struct {
		name             string
		desired          int32
		misscheduled     int32
		pods             []corev1.Pod
		orphanedPodNodes map[string]bool
		want             int
	}{
		{
			name:    "every desired node has a pod",
			desired: 2,
			pods:    []corev1.Pod{boundPod("a", "ds", "node-a"), boundPod("b", "ds", "node-b")},
			want:    0,
		},
		{
			name:    "a deleted pod is missing",
			desired: 2,
			pods:    []corev1.Pod{boundPod("a", "ds", "node-a")},
			want:    1,
		},
		{
			name:    "an unbound Pending pod is missing",
			desired: 2,
			pods:    []corev1.Pod{boundPod("a", "ds", "node-a"), pendingPod("b", "ds", "node-b")},
			want:    1,
		},
		{
			name:         "a misscheduled pod does not count for a desired node",
			desired:      1,
			misscheduled: 1,
			pods:         []corev1.Pod{boundPod("a", "ds", "node-a"), boundPod("b", "ds", "node-b")},
			want:         0,
		},
		{
			name:    "two pods on one node count once",
			desired: 2,
			pods:    []corev1.Pod{boundPod("a-1", "ds", "node-a"), boundPod("a-2", "ds", "node-a")},
			want:    1,
		},
		{
			name:             "a node with an orphaned pod is missing until a Pending pod waits for it",
			desired:          1,
			orphanedPodNodes: map[string]bool{"node-a": true},
			want:             1,
		},
		{
			name:             "a node with an orphaned pod is not missing while a Pending pod waits for it",
			desired:          1,
			pods:             []corev1.Pod{pendingPod("a", "ds", "node-a")},
			orphanedPodNodes: map[string]bool{"node-a": true},
			want:             0,
		},
		{
			name:             "an orphaned pod on another node does not change the count",
			desired:          1,
			pods:             []corev1.Pod{pendingPod("a", "ds", "node-a")},
			orphanedPodNodes: map[string]bool{"node-b": true},
			want:             1,
		},
		{
			name:             "two Pending pods for one node with an orphaned pod count once",
			desired:          2,
			pods:             []corev1.Pod{pendingPod("a-1", "ds", "node-a"), pendingPod("a-2", "ds", "node-a")},
			orphanedPodNodes: map[string]bool{"node-a": true},
			want:             1,
		},
		{
			name:             "a node with an orphaned pod and a bound pod of the DaemonSet is not subtracted",
			desired:          1,
			pods:             []corev1.Pod{boundPod("a", "ds", "node-a"), pendingPod("a-new", "ds", "node-a")},
			orphanedPodNodes: map[string]bool{"node-a": true},
			want:             0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "driver"}}
			ds.Status.DesiredNumberScheduled = tt.desired
			ds.Status.NumberMisscheduled = tt.misscheduled
			if got := m.countMissingDriverPods(ds, tt.pods, tt.orphanedPodNodes); got != tt.want {
				t.Errorf("countMissingDriverPods() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestUntoleratedTaint(t *testing.T) {
	customTaint := func(effect corev1.TaintEffect) corev1.Taint {
		return corev1.Taint{Key: "example.com/remediation", Value: "true", Effect: effect}
	}
	customToleration := corev1.Toleration{
		Key: "example.com/remediation", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}
	unschedulableTaint := corev1.Taint{Key: corev1.TaintNodeUnschedulable, Effect: corev1.TaintEffectNoSchedule}
	unschedulableToleration := corev1.Toleration{
		Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}
	errorRateTaint := func(value string) corev1.Taint {
		return corev1.Taint{Key: "example.com/error-rate", Value: value, Effect: corev1.TaintEffectNoSchedule}
	}
	errorRateToleration := corev1.Toleration{Key: "example.com/error-rate", Operator: corev1.TolerationOpLt,
		Value: "10", Effect: corev1.TaintEffectNoSchedule}

	tests := []struct {
		name         string
		taints       []corev1.Taint
		tolerations  []corev1.Toleration
		wantTaint    bool
		wantTaintKey string
	}{
		{
			name:         "node without taints",
			taints:       nil,
			tolerations:  nil,
			wantTaint:    false,
			wantTaintKey: "",
		},
		{
			name:         "tolerated NoSchedule taint",
			taints:       []corev1.Taint{customTaint(corev1.TaintEffectNoSchedule)},
			tolerations:  []corev1.Toleration{customToleration},
			wantTaint:    false,
			wantTaintKey: "",
		},
		{
			name:         "untolerated NoSchedule taint",
			taints:       []corev1.Taint{customTaint(corev1.TaintEffectNoSchedule)},
			tolerations:  nil,
			wantTaint:    true,
			wantTaintKey: "example.com/remediation",
		},
		{
			name:         "a NoSchedule toleration does not tolerate a NoExecute taint",
			taints:       []corev1.Taint{customTaint(corev1.TaintEffectNoExecute)},
			tolerations:  []corev1.Toleration{customToleration},
			wantTaint:    true,
			wantTaintKey: "example.com/remediation",
		},
		{
			name:         "PreferNoSchedule taint is ignored",
			taints:       []corev1.Taint{customTaint(corev1.TaintEffectPreferNoSchedule)},
			tolerations:  nil,
			wantTaint:    false,
			wantTaintKey: "",
		},
		{
			name:         "untolerated taint after a tolerated taint",
			taints:       []corev1.Taint{unschedulableTaint, customTaint(corev1.TaintEffectNoSchedule)},
			tolerations:  []corev1.Toleration{unschedulableToleration},
			wantTaint:    true,
			wantTaintKey: "example.com/remediation",
		},
		{
			name:         "Lt toleration tolerates a smaller taint value",
			taints:       []corev1.Taint{errorRateTaint("5")},
			tolerations:  []corev1.Toleration{errorRateToleration},
			wantTaint:    false,
			wantTaintKey: "",
		},
		{
			name:         "Lt toleration does not tolerate a larger taint value",
			taints:       []corev1.Taint{errorRateTaint("20")},
			tolerations:  []corev1.Toleration{errorRateToleration},
			wantTaint:    true,
			wantTaintKey: "example.com/error-rate",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			taint := untoleratedTaint(logr.Discard(), tc.taints, tc.tolerations)

			if gotTaint := taint != nil; gotTaint != tc.wantTaint {
				t.Fatalf("untoleratedTaint() = %v, want a taint: %v", taint, tc.wantTaint)
			}
			if taint != nil && taint.Key != tc.wantTaintKey {
				t.Errorf("untoleratedTaint() key = %q, want %q", taint.Key, tc.wantTaintKey)
			}
		})
	}
}
