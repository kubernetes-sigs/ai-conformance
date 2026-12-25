package conformance

import (
	"context"
	"fmt"
	goruntime "runtime"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func TestVerifyJobCompleteNeedsGangSchedulerEvidence(t *testing.T) {
	const ns = "gang"
	workloadGVR := schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "pos-job", Namespace: ns, UID: "job-uid"},
		Status:     batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}},
	}
	object := func(apiVersion, kind, ownerUID string, status map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": apiVersion,
			"kind":       kind,
			"metadata": map[string]any{
				"name":      job.Name,
				"namespace": ns,
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": job.Name, "uid": ownerUID, "controller": true,
				}},
			},
			"status": status,
		}}
	}
	workload := func(ownerUID, admitted string) *unstructured.Unstructured {
		return object("kueue.x-k8s.io/v1beta2", "Workload", ownerUID, map[string]any{
			"conditions": []any{map[string]any{"type": "Admitted", "status": admitted}},
		})
	}
	podGroup := func(phase string) *unstructured.Unstructured {
		return object("scheduling.volcano.sh/v1beta1", "PodGroup", "job-uid", map[string]any{"phase": phase})
	}

	tests := []struct {
		name          string
		gangScheduler string
		podScheduler  string
		podOwner      string
		noKueueAPI    bool
		object        *unstructured.Unstructured
		wantFatal     string
	}{
		{name: "kueue workload admitted", gangScheduler: "kueue", object: workload("job-uid", "True")},
		{name: "kueue not installed", gangScheduler: "kueue", noKueueAPI: true, wantFatal: "does not serve the Kueue Workload API"},
		{name: "kueue did not manage the job", gangScheduler: "kueue", wantFatal: "no Kueue Workload belongs to the Job"},
		{name: "kueue workload of another job", gangScheduler: "kueue", object: workload("other-uid", "True"), wantFatal: "no Kueue Workload belongs to the Job"},
		{name: "kueue workload not admitted", gangScheduler: "kueue", object: workload("job-uid", "False"), wantFatal: "is not Admitted"},
		{name: "volcano pod group running", gangScheduler: "volcano", podScheduler: "volcano", object: podGroup("Running")},
		{name: "volcano pod group completed", gangScheduler: "volcano", podScheduler: "volcano", object: podGroup("Completed")},
		{name: "volcano pod group below minMember", gangScheduler: "volcano", podScheduler: "volcano", object: podGroup("Inqueue"), wantFatal: "does not show minMember Pods scheduled"},
		{name: "volcano pod group missing", gangScheduler: "volcano", podScheduler: "volcano", wantFatal: "get Volcano PodGroup"},
		{name: "pods left to the default scheduler", gangScheduler: "volcano", podScheduler: "default-scheduler", object: podGroup("Running"), wantFatal: `schedulerName "default-scheduler"`},
		{name: "only pods of an earlier job with this name", gangScheduler: "volcano", podScheduler: "volcano", podOwner: "earlier-uid", object: podGroup("Running"), wantFatal: "No pods found"},
		{name: "unsupported gang scheduler", gangScheduler: "other", wantFatal: "unsupported"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			original := *gangSchedulerName
			*gangSchedulerName = tt.gangScheduler
			t.Cleanup(func() { *gangSchedulerName = original })

			pod := func(name, ownerUID, scheduler string) *corev1.Pod {
				owner := job.DeepCopy()
				owner.UID = types.UID(ownerUID)
				return &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: name, Namespace: ns, Labels: map[string]string{"job-name": job.Name},
						OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(owner, batchv1.SchemeGroupVersion.WithKind("Job"))},
					},
					Spec: corev1.PodSpec{NodeName: "node-1", SchedulerName: scheduler},
				}
			}
			owner := string(job.UID)
			if tt.podOwner != "" {
				owner = tt.podOwner
			}
			// A Pod of an earlier Job with the same name can remain in a reused namespace, and it must not be judged.
			client := kubefake.NewClientset(job, pod("pos-job-a", owner, tt.podScheduler), pod("pos-job-old", "old-uid", "default-scheduler"))
			if !tt.noKueueAPI {
				client.Discovery().(*fakediscovery.FakeDiscovery).Resources = []*metav1.APIResourceList{{
					GroupVersion: workloadGVR.GroupVersion().String(),
					APIResources: []metav1.APIResource{{Name: workloadGVR.Resource, Kind: "Workload", Namespaced: true}},
				}}
			}
			var objects []runtime.Object
			if tt.object != nil {
				objects = append(objects, tt.object)
			}
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{workloadGVR: "WorkloadList"}, objects...)

			tb := &fatalRecorder{TB: t}
			done := make(chan struct{})
			go func() {
				defer close(done)
				verifyJobComplete(context.Background(), tb, client, dyn, ns, job.Name)
			}()
			<-done

			if tt.wantFatal == "" && tb.fatal != "" {
				t.Fatalf("unexpected failure: %s", tb.fatal)
			}
			if tt.wantFatal != "" && !strings.Contains(tb.fatal, tt.wantFatal) {
				t.Fatalf("failure %q does not contain %q", tb.fatal, tt.wantFatal)
			}
		})
	}
}

// fatalRecorder records a Fatalf call instead of failing the test.
type fatalRecorder struct {
	testing.TB
	fatal string
}

func (r *fatalRecorder) Fatalf(format string, args ...any) {
	r.fatal = fmt.Sprintf(format, args...)
	goruntime.Goexit()
}
