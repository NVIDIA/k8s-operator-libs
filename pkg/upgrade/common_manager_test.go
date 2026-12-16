package upgrade

import (
	"reflect"
	"testing"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/NVIDIA/k8s-operator-libs/api/upgrade/v1alpha1"
)

func TestGetPodsByDSOwner(t *testing.T) {
	ownerA := types.UID("owner-a")
	ownerB := types.UID("owner-b")
	unrelatedOwner := types.UID("unrelated-owner")
	daemonSets := map[types.UID]*appsv1.DaemonSet{
		ownerA: {ObjectMeta: metav1.ObjectMeta{UID: ownerA}},
		ownerB: {ObjectMeta: metav1.ObjectMeta{UID: ownerB}},
	}

	tests := []struct {
		name            string
		pods            []corev1.Pod
		wantPodsByOwner map[types.UID][]string
	}{
		{
			name: "group pods by known DaemonSet controller",
			pods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "pod-a-1",
						OwnerReferences: []metav1.OwnerReference{
							{UID: types.UID("non-controller")},
							controllerReference(ownerA),
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "pod-b",
						OwnerReferences: []metav1.OwnerReference{controllerReference(ownerB)},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "pod-a-2",
						OwnerReferences: []metav1.OwnerReference{controllerReference(ownerA)},
					},
				},
			},
			wantPodsByOwner: map[types.UID][]string{
				ownerA: {"pod-a-1", "pod-a-2"},
				ownerB: {"pod-b"},
			},
		},
		{
			name: "return pods without a controller as orphaned",
			pods: []corev1.Pod{
				{ObjectMeta: metav1.ObjectMeta{Name: "orphaned-pod"}},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "pod-with-non-controlling-owner",
						OwnerReferences: []metav1.OwnerReference{{UID: types.UID("non-controller")}},
					},
				},
			},
			wantPodsByOwner: map[types.UID][]string{
				NoOwner: {"orphaned-pod", "pod-with-non-controlling-owner"},
			},
		},
		{
			name: "exclude pods controlled by an unrelated owner",
			pods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "pod-with-unrelated-controller",
						OwnerReferences: []metav1.OwnerReference{controllerReference(unrelatedOwner)},
					},
				},
			},
			wantPodsByOwner: map[types.UID][]string{},
		},
	}

	manager := &CommonUpgradeManagerImpl{Log: logr.Discard()}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			podsByOwner := manager.GetPodsByDSOwner(daemonSets, tt.pods)

			if got := podNamesByOwner(podsByOwner); !reflect.DeepEqual(got, tt.wantPodsByOwner) {
				t.Errorf("GetPodsByDSOwner() pods = %v, want %v", got, tt.wantPodsByOwner)
			}

			for owner, wantPods := range tt.wantPodsByOwner {
				if owner == NoOwner {
					continue
				}
				if got := podNames(manager.GetPodsOwnedbyDs(daemonSets[owner], tt.pods)); !reflect.DeepEqual(got, wantPods) {
					t.Errorf("GetPodsOwnedbyDs() pods = %v, want %v", got, wantPods)
				}
			}
		})
	}
}

func TestDriverPodCounts(t *testing.T) {
	daemonSetA := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{UID: "driver-a"}}
	daemonSetB := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{UID: "driver-b"}}

	tests := []struct {
		name  string
		state ClusterUpgradeState
		want  [3]int
	}{
		{
			name: "owned and orphaned pods across upgrade states",
			state: ClusterUpgradeState{
				NodeStates: map[string][]*NodeUpgradeState{
					UpgradeStateDone: {
						{DriverPod: &corev1.Pod{}, DriverDaemonSet: daemonSetA},
						{DriverPod: &corev1.Pod{}, DriverDaemonSet: daemonSetB},
					},
					UpgradeStateUpgradeRequired: {
						{DriverPod: &corev1.Pod{}, DriverDaemonSet: daemonSetA.DeepCopy()},
						{DriverPod: &corev1.Pod{}},
					},
				},
			},
			want: [3]int{2, 3, 1},
		},
		{
			name:  "empty state",
			state: NewClusterUpgradeState(),
			want:  [3]int{0, 0, 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			daemonSets, ownedPods, orphanedPods := tt.state.driverPodCounts()
			got := [3]int{daemonSets, ownedPods, orphanedPods}
			if got != tt.want {
				t.Errorf("driverPodCounts() (DaemonSets, owned pods, orphaned pods) = %v, want %v", got, tt.want)
			}
		})
	}
}

func podNamesByOwner(podsByOwner map[types.UID][]corev1.Pod) map[types.UID][]string {
	namesByOwner := make(map[types.UID][]string, len(podsByOwner))
	for owner, pods := range podsByOwner {
		namesByOwner[owner] = podNames(pods)
	}
	return namesByOwner
}

func podNames(pods []corev1.Pod) []string {
	names := make([]string, 0, len(pods))
	for i := range pods {
		names = append(names, pods[i].Name)
	}
	return names
}

func controllerReference(uid types.UID) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{UID: uid, Controller: &controller}
}

func TestGetMaxParallelUpgrades(t *testing.T) {
	tests := []struct {
		name       string
		value      *intstr.IntOrString
		totalNodes int
		want       int
		wantErr    bool
	}{
		{name: "unset means unlimited", value: nil, totalNodes: 10, want: 0},
		{name: "absolute number", value: ptrTo(intstr.FromInt32(3)), totalNodes: 10, want: 3},
		{name: "zero means unlimited", value: ptrTo(intstr.FromInt32(0)), totalNodes: 10, want: 0},
		{name: "percentage of managed nodes", value: ptrTo(intstr.FromString("30%")), totalNodes: 10, want: 3},
		{name: "percentage rounds up", value: ptrTo(intstr.FromString("30%")), totalNodes: 2, want: 1},
		{name: "full percentage", value: ptrTo(intstr.FromString("100%")), totalNodes: 7, want: 7},
		{name: "zero percent means unlimited", value: ptrTo(intstr.FromString("0%")), totalNodes: 7, want: 0},
		{name: "string without percent sign", value: ptrTo(intstr.FromString("5")), totalNodes: 10, wantErr: true},
		{name: "malformed percentage", value: ptrTo(intstr.FromString("abc%")), totalNodes: 10, wantErr: true},
		{name: "negative number", value: ptrTo(intstr.FromInt32(-1)), totalNodes: 10, wantErr: true},
		{name: "negative percentage", value: ptrTo(intstr.FromString("-50%")), totalNodes: 10, wantErr: true},
		{name: "small negative percentage on a small cluster", value: ptrTo(intstr.FromString("-1%")), totalNodes: 2,
			wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := &v1alpha1.DriverUpgradePolicySpec{MaxParallelUpgrades: tt.value}
			got, err := GetMaxParallelUpgrades(policy, tt.totalNodes)
			if (err != nil) != tt.wantErr {
				t.Fatalf("GetMaxParallelUpgrades() error = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("GetMaxParallelUpgrades() = %d, want %d", got, tt.want)
			}
		})
	}
}

func ptrTo[T any](v T) *T {
	return &v
}

func TestGetTotalNodesForPercentage(t *testing.T) {
	state := NewClusterUpgradeState()
	state.NodeStates[UpgradeStateUpgradeRequired] = []*NodeUpgradeState{{}, {}}
	state.NodeStates[UpgradeStateDone] = []*NodeUpgradeState{{}}
	state.NodeStates[UpgradeStateNodeMaintenanceRequired] = []*NodeUpgradeState{{}, {}, {}}
	state.NodeStates[UpgradeStatePostMaintenanceRequired] = []*NodeUpgradeState{{}}

	m := &CommonUpgradeManagerImpl{}
	if got, want := m.GetTotalManagedNodes(&state), 3; got != want {
		t.Fatalf("GetTotalManagedNodes() = %d, want %d", got, want)
	}
	if got, want := m.GetTotalNodesForPercentage(&state), 7; got != want {
		t.Fatalf("GetTotalNodesForPercentage() = %d, want %d", got, want)
	}
}
