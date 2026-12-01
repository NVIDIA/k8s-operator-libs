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
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestDriverPodBlockedReason(t *testing.T) {
	newDaemonSet := func(name string, hostNetwork bool, tolerations ...corev1.Toleration) *appsv1.DaemonSet {
		ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: name}}
		ds.Spec.Template.Spec.HostNetwork = hostNetwork
		ds.Spec.Template.Spec.Tolerations = tolerations
		return ds
	}
	customTaint := func(effect corev1.TaintEffect) corev1.Taint {
		return corev1.Taint{Key: "example.com/remediation", Value: "true", Effect: effect}
	}
	customToleration := corev1.Toleration{
		Key: "example.com/remediation", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}

	tests := []struct {
		name        string
		taints      []corev1.Taint
		daemonSets  []*appsv1.DaemonSet
		wantBlocked bool
		wantTaint   string
	}{
		{
			name:        "node without taints",
			taints:      nil,
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false)},
			wantBlocked: false,
		},
		{
			name:        "unschedulable taint is tolerated by default",
			taints:      []corev1.Taint{{Key: corev1.TaintNodeUnschedulable, Effect: corev1.TaintEffectNoSchedule}},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false)},
			wantBlocked: false,
		},
		{
			name:        "not-ready NoExecute taint is tolerated by default",
			taints:      []corev1.Taint{{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute}},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false)},
			wantBlocked: false,
		},
		{
			name: "not-ready NoSchedule taint is not tolerated by default",
			taints: []corev1.Taint{
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
			},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false)},
			wantBlocked: true,
			wantTaint:   corev1.TaintNodeNotReady,
		},
		{
			name:        "NoSchedule taint tolerated by the template",
			taints:      []corev1.Taint{customTaint(corev1.TaintEffectNoSchedule)},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false, customToleration)},
			wantBlocked: false,
		},
		{
			name:        "untolerated NoSchedule taint",
			taints:      []corev1.Taint{customTaint(corev1.TaintEffectNoSchedule)},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false)},
			wantBlocked: true,
			wantTaint:   "example.com/remediation",
		},
		{
			name:        "untolerated NoExecute taint",
			taints:      []corev1.Taint{customTaint(corev1.TaintEffectNoExecute)},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false, customToleration)},
			wantBlocked: true,
			wantTaint:   "example.com/remediation",
		},
		{
			name:        "PreferNoSchedule taint is ignored",
			taints:      []corev1.Taint{customTaint(corev1.TaintEffectPreferNoSchedule)},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false)},
			wantBlocked: false,
		},
		{
			name:        "network-unavailable taint is tolerated with hostNetwork",
			taints:      []corev1.Taint{{Key: corev1.TaintNodeNetworkUnavailable, Effect: corev1.TaintEffectNoSchedule}},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", true)},
			wantBlocked: false,
		},
		{
			name:        "network-unavailable taint is not tolerated without hostNetwork",
			taints:      []corev1.Taint{{Key: corev1.TaintNodeNetworkUnavailable, Effect: corev1.TaintEffectNoSchedule}},
			daemonSets:  []*appsv1.DaemonSet{newDaemonSet("driver", false)},
			wantBlocked: true,
			wantTaint:   corev1.TaintNodeNetworkUnavailable,
		},
		{
			name:   "one of two DaemonSets tolerates the taint",
			taints: []corev1.Taint{customTaint(corev1.TaintEffectNoSchedule)},
			daemonSets: []*appsv1.DaemonSet{
				newDaemonSet("driver-a", false), newDaemonSet("driver-b", false, customToleration)},
			wantBlocked: false,
		},
		{
			name:        "no DaemonSet selects the node",
			taints:      []corev1.Taint{customTaint(corev1.TaintEffectNoSchedule)},
			daemonSets:  nil,
			wantBlocked: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
			node.Spec.Taints = tc.taints

			reason := driverPodBlockedReason(logr.Discard(), node, tc.daemonSets)

			if blocked := reason != ""; blocked != tc.wantBlocked {
				t.Fatalf("blocked = %v, want %v (reason %q)", blocked, tc.wantBlocked, reason)
			}
			if !strings.Contains(reason, tc.wantTaint) {
				t.Errorf("reason %q does not name taint %q", reason, tc.wantTaint)
			}
		})
	}
}

func TestDaemonSetsSelectingNode(t *testing.T) {
	newDaemonSet := func(name string, nodeSelector map[string]string) *appsv1.DaemonSet {
		ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)}}
		ds.Spec.Template.Spec.NodeSelector = nodeSelector
		return ds
	}
	all := newDaemonSet("all", nil)
	gpu := newDaemonSet("gpu", map[string]string{"example.com/gpu": "true"})
	daemonSets := map[types.UID]*appsv1.DaemonSet{all.UID: all, gpu.UID: gpu}

	tests := []struct {
		name       string
		nodeLabels map[string]string
		want       []string
	}{
		{name: "empty nodeSelector selects every node", nodeLabels: nil, want: []string{"all"}},
		{name: "matching nodeSelector", nodeLabels: map[string]string{"example.com/gpu": "true"},
			want: []string{"all", "gpu"}},
		{name: "nodeSelector with another value", nodeLabels: map[string]string{"example.com/gpu": "false"},
			want: []string{"all"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: tc.nodeLabels}}
			var got []string
			for _, ds := range daemonSetsSelectingNode(node, daemonSets) {
				got = append(got, ds.Name)
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}
