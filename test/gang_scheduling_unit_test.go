package conformance

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestApplyGangSchedulerAdapter(t *testing.T) {
	makeJob := func() *batchv1.Job {
		p := int32(2)
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "test-job", Namespace: "default"},
			Spec:       batchv1.JobSpec{Parallelism: &p},
		}
	}

	tests := []struct {
		name          string
		schedulerName string
		wantErr       bool
		errSubstring  string
	}{
		{
			name:          "kueue is a no-op",
			schedulerName: "kueue",
			wantErr:       false,
		},
		{
			name:          "empty string returns error",
			schedulerName: "",
			wantErr:       true,
			errSubstring:  "unsupported",
		},
		{
			name:          "invalid name returns error",
			schedulerName: "nonexistent-scheduler",
			wantErr:       true,
			errSubstring:  "unsupported",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Save and restore the global flag.
			original := *gangSchedulerName
			*gangSchedulerName = tt.schedulerName
			t.Cleanup(func() { *gangSchedulerName = original })

			job := makeJob()
			err := applyGangSchedulerAdapter(context.Background(), t, nil, job)

			if tt.wantErr && err == nil {
				t.Fatalf("expected error for scheduler name %q, got nil", tt.schedulerName)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("unexpected error for scheduler name %q: %v", tt.schedulerName, err)
			}
			if tt.wantErr && tt.errSubstring != "" {
				if got := err.Error(); !strings.Contains(got, tt.errSubstring) {
					t.Errorf("error %q does not contain %q", got, tt.errSubstring)
				}
			}
		})
	}
}

func TestApplyVolcanoAdapter(t *testing.T) {
	podGroupGVR := schema.GroupVersionResource{
		Group:    "scheduling.volcano.sh",
		Version:  "v1beta1",
		Resource: "podgroups",
	}

	scheme := runtime.NewScheme()
	dynamicClient := fake.NewSimpleDynamicClient(scheme)

	parallelism := int32(3)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "test-volcano-job", Namespace: "default"},
		Spec:       batchv1.JobSpec{Parallelism: &parallelism},
	}

	original := *gangSchedulerName
	*gangSchedulerName = "volcano"
	t.Cleanup(func() { *gangSchedulerName = original })

	if err := applyGangSchedulerAdapter(context.Background(), t, dynamicClient, job); err != nil {
		t.Fatalf("applyGangSchedulerAdapter returned unexpected error: %v", err)
	}

	// Verify SchedulerName is set on the pod template.
	if job.Spec.Template.Spec.SchedulerName != "volcano" {
		t.Errorf("expected SchedulerName %q, got %q", "volcano", job.Spec.Template.Spec.SchedulerName)
	}

	// Verify both group-name annotations are set.
	for _, key := range []string{"scheduling.k8s.io/group-name", "scheduling.volcano.sh/group-name"} {
		if got := job.Spec.Template.Annotations[key]; got != job.Name {
			t.Errorf("annotation %q = %q, want %q", key, got, job.Name)
		}
	}

	// Verify PodGroup was created with the correct GVR and spec.minMember.
	pg, err := dynamicClient.Resource(podGroupGVR).Namespace(job.Namespace).Get(
		context.Background(), job.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("PodGroup not found: %v", err)
	}

	minMember, found, err := unstructured.NestedInt64(pg.Object, "spec", "minMember")
	if err != nil || !found {
		t.Fatalf("spec.minMember not found in PodGroup: err=%v found=%v", err, found)
	}
	if minMember != int64(parallelism) {
		t.Errorf("spec.minMember = %d, want %d", minMember, parallelism)
	}
}

func TestObserveNegativeJob(t *testing.T) {
	const (
		ns      = "gang"
		jobName = "neg-job"
		window  = 200 * time.Millisecond
		poll    = 10 * time.Millisecond
	)
	suspend := true
	negJob := func() *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: ns},
			Spec:       batchv1.JobSpec{Suspend: &suspend},
		}
	}
	jobPod := func(nodeName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: jobName + "-a", Namespace: ns, Labels: map[string]string{"job-name": jobName}},
			Spec:       corev1.PodSpec{NodeName: nodeName},
		}
	}
	// The client rate limiter error from #84, returned when a request would
	// not finish before the poll deadline.
	rateLimited := errors.New("client rate limiter Wait returned an error: rate: Wait(n=1) would exceed context deadline")

	tests := []struct {
		name    string
		objects []runtime.Object
		setup   func(*kubefake.Clientset)
		wantErr string
	}{
		{
			name:    "pending job with no bound pod passes",
			objects: []runtime.Object{negJob(), jobPod("")},
		},
		{
			name:    "bound pod fails as partial scheduling",
			objects: []runtime.Object{negJob(), jobPod("node-1")},
			wantErr: "partial scheduling detected",
		},
		{
			name:    "every job get timing out fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				c.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewTimeoutError("request timed out", 0)
				})
			},
			wantErr: "no successful observation",
		},
		{
			name:    "every pod list hitting the deadline fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, context.DeadlineExceeded
				})
			},
			wantErr: "no successful observation",
		},
		{
			name:    "rate limiter error after successful polls passes",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) > 3 {
						return true, nil, rateLimited
					}
					return false, nil, nil
				})
			},
		},
		{
			name:    "early connection timeout followed by successful polls passes",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 1 {
						return true, nil, &url.Error{Op: "Get", URL: "https://apiserver", Err: &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}}
					}
					return false, nil, nil
				})
			},
		},
		{
			name:    "forbidden pod list after successful polls fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) > 3 {
						return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
					}
					return false, nil, nil
				})
			},
			wantErr: "forbidden",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := kubefake.NewClientset(tt.objects...)
			if tt.setup != nil {
				tt.setup(c)
			}
			observations, err := observeNegativeJob(context.Background(), c, ns, jobName, window, poll)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if observations == 0 {
					t.Fatalf("expected at least one successful observation")
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil after %d observations", tt.wantErr, observations)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error %q does not contain %q", err, tt.wantErr)
			}
		})
	}
}
