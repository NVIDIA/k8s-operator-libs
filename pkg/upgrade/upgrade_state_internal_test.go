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
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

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
