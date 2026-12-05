package conformance

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	goruntime "runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
		window  = 400 * time.Millisecond
		poll    = 10 * time.Millisecond
		maxGap  = 100 * time.Millisecond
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
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
	unavailable := apierrors.NewServiceUnavailable("apiserver is shutting down")
	var rateLimitedCalls atomic.Int32
	runningPod := func() *corev1.Pod {
		p := jobPod("")
		p.Status.Phase = corev1.PodRunning
		return p
	}
	// forbiddenOnThirdList returns a Forbidden status whose message contains
	// phrase from the third Pod List.
	forbiddenOnThirdList := func(phrase string) func(*kubefake.Clientset) {
		return func(c *kubefake.Clientset) {
			var calls atomic.Int32
			c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
				if calls.Add(1) == 3 {
					return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New(phrase))
				}
				return false, nil, nil
			})
		}
	}
	errPlain := errors.New("object has no kind")

	tests := []struct {
		name          string
		objects       []runtime.Object
		setup         func(*kubefake.Clientset)
		poll, maxGap  time.Duration
		wantErr       string
		wantForbidden bool
		wantIs        error
		verify        func(*testing.T)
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
			name:    "no observation in a window shorter than the gap limit fails",
			objects: []runtime.Object{negJob()},
			maxGap:  time.Second,
			setup: func(c *kubefake.Clientset) {
				c.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewTimeoutError("request timed out", 0)
				})
			},
			wantErr: "during the 400ms verification window",
		},
		{
			name:    "rate limiter errors between successful polls pass",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					if n := calls.Add(1); n > 3 && n <= 5 {
						rateLimitedCalls.Add(1)
						return true, nil, rateLimited
					}
					return false, nil, nil
				})
			},
			verify: func(t *testing.T) {
				if got := rateLimitedCalls.Load(); got != 2 {
					t.Fatalf("rate limiter error injected %d times, want 2", got)
				}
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
						return true, nil, forbidden
					}
					return false, nil, nil
				})
			},
			wantForbidden: true,
		},
		{
			name:    "forbidden response returned after the window deadline fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 4 {
						time.Sleep(window)
						return true, nil, forbidden
					}
					return false, nil, nil
				})
			},
			wantForbidden: true,
		},
		{
			name:    "service unavailable for the rest of the window after a success fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) > 3 {
						return true, nil, unavailable
					}
					return false, nil, nil
				})
			},
			wantErr: "more than the 100ms limit",
		},
		{
			name:    "outage longer than the gap limit fails during the outage",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				start := time.Now()
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if since := time.Since(start); since > 50*time.Millisecond && since < 250*time.Millisecond {
						return true, nil, unavailable
					}
					return false, nil, nil
				})
			},
			wantErr: "more than the 100ms limit",
		},
		{
			name:    "pod list stalling past the gap limit and then succeeding fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 2 {
						time.Sleep(150 * time.Millisecond)
					}
					return false, nil, nil
				})
			},
			wantErr: "more than the 100ms limit",
		},
		{
			// The next poll would come after the window, so only the check
			// at the end of the window can see the gap.
			name:    "window ending long after the last observation fails",
			objects: []runtime.Object{negJob()},
			poll:    500 * time.Millisecond,
			maxGap:  50 * time.Millisecond,
			wantErr: "for 400ms, more than the 50ms limit",
		},
		{
			// A cancellation that does not come from the caller is a failed
			// read, not the end of the window.
			name:    "job get cancelled while the caller is live fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 3 {
						return true, nil, context.Canceled
					}
					return false, nil, nil
				})
			},
			wantIs: context.Canceled,
		},
		{
			name:    "pod list cancelled while the caller is live fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 3 {
						return true, nil, context.Canceled
					}
					return false, nil, nil
				})
			},
			wantIs: context.Canceled,
		},
		{
			name:    "error that is neither a status nor a timeout fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 3 {
						return true, nil, errPlain
					}
					return false, nil, nil
				})
			},
			wantIs: errPlain,
		},
		{
			name:    "running pod without a node fails as partial scheduling",
			objects: []runtime.Object{negJob(), runningPod()},
			wantErr: "partial scheduling detected",
		},
		{
			name:          "forbidden error mentioning a connection reset fails",
			objects:       []runtime.Object{negJob()},
			setup:         forbiddenOnThirdList("connection reset by peer"),
			wantForbidden: true,
		},
		{
			name:          "forbidden error mentioning a lost http2 connection fails",
			objects:       []runtime.Object{negJob()},
			setup:         forbiddenOnThirdList("http2: client connection lost"),
			wantForbidden: true,
		},
		{
			name:    "forbidden error mentioning the rate limiter phrase fails",
			objects: []runtime.Object{negJob()},
			setup: func(c *kubefake.Clientset) {
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 3 {
						return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("policy: request would exceed context deadline"))
					}
					return false, nil, nil
				})
			},
			wantForbidden: true,
		},
	}

	for _, tt := range tests {
		// synctest's fake clock makes the poll timing exact, so CI load cannot
		// move a poll past the gap limit.
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := kubefake.NewClientset(tt.objects...)
				if tt.setup != nil {
					tt.setup(c)
				}
				p, g := poll, maxGap
				if tt.poll != 0 {
					p = tt.poll
				}
				if tt.maxGap != 0 {
					g = tt.maxGap
				}
				observations, err := observeNegativeJob(context.Background(), c, ns, jobName, window, p, g, t.Logf)
				if tt.verify != nil {
					tt.verify(t)
				}
				switch {
				case tt.wantIs != nil:
					if !errors.Is(err, tt.wantIs) || strings.Contains(err.Error(), "stopped before") {
						t.Fatalf("expected the read error %v itself, got %v after %d observations", tt.wantIs, err, observations)
					}
					if observations != 2 {
						t.Fatalf("observations = %d, want 2 (the check stops at the failed read)", observations)
					}
				case tt.wantForbidden:
					if !apierrors.IsForbidden(err) {
						t.Fatalf("expected the Forbidden error itself, got %v after %d observations", err, observations)
					}
				case tt.wantErr == "":
					if err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					if observations == 0 {
						t.Fatalf("expected at least one successful observation")
					}
				case err == nil:
					t.Fatalf("expected error containing %q, got nil after %d observations", tt.wantErr, observations)
				case !strings.Contains(err.Error(), tt.wantErr):
					t.Fatalf("error %q does not contain %q", err, tt.wantErr)
				}
			})
		})
	}
}

func TestObserveNegativeJobParentCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
	var calls atomic.Int32
	c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		// Cancel the caller's context once one observation has been counted.
		if calls.Add(1) == 2 {
			cancel()
		}
		return false, nil, nil
	})

	observations, err := observeNegativeJob(ctx, c, "gang", "neg-job", 30*time.Second, 10*time.Millisecond, time.Second, t.Logf)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled after %d observations, got %v", observations, err)
	}
	if observations == 0 {
		t.Fatalf("expected the cancel to come after a successful observation")
	}
}

func TestObserveNegativeJobParentCancelledDuringStalledRequest(t *testing.T) {
	// After one observation, a read stalls past maxGap while the caller
	// cancels.
	// The result is the cancellation, not a gap, unless the read returns a
	// permanent error.
	for _, tc := range []struct {
		name             string
		err              error
		wantObservations int
		wantForbidden    bool
	}{
		{name: "read returns the cancellation", err: context.Canceled, wantObservations: 1},
		{name: "read returns a retryable error", err: apierrors.NewServiceUnavailable("unavailable"), wantObservations: 1},
		{name: "read succeeds", wantObservations: 2},
		{name: "read returns a permanent error", err: apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied")), wantObservations: 1, wantForbidden: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if calls.Add(1) == 2 {
						time.Sleep(150 * time.Millisecond)
						cancel()
						if tc.err != nil {
							return true, nil, tc.err
						}
					}
					return false, nil, nil
				})

				observations, err := observeNegativeJob(ctx, c, "gang", "neg-job", 30*time.Second, 10*time.Millisecond, 100*time.Millisecond, t.Logf)
				if tc.wantForbidden {
					if !apierrors.IsForbidden(err) {
						t.Fatalf("expected the Forbidden error itself, got %v", err)
					}
				} else if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "stopped before the 30s window ended") {
					t.Fatalf("expected the cancellation after %d observations, got %v", observations, err)
				}
				if observations != tc.wantObservations {
					t.Fatalf("observations = %d, want %d", observations, tc.wantObservations)
				}
			})
		})
	}
}

func TestObserveNegativeJobRecoversAfterTwoSlowFailedPolls(t *testing.T) {
	// synctest's fake clock makes the poll timing exact, so CI load cannot
	// move a poll past the gap limit.
	synctest.Test(t, func(t *testing.T) {
		poll := 100 * time.Millisecond
		maxGap := negativeMaxGap(poll)
		c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
		unavailable := apierrors.NewServiceUnavailable("unavailable")
		var calls atomic.Int32
		c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			// The second and third reads fail, and the read that recovers
			// takes 40ms, so it ends 340ms after the first observation.
			switch calls.Add(1) {
			case 2, 3:
				return true, nil, unavailable
			case 4:
				time.Sleep(40 * time.Millisecond)
			}
			return false, nil, nil
		})

		observations, err := observeNegativeJob(context.Background(), c, "gang", "neg-job", 600*time.Millisecond, poll, maxGap, t.Logf)
		if err != nil {
			t.Fatalf("expected recovery after two failed polls to pass, got %v after %d observations", err, observations)
		}
	})
}

func TestObserveNegativeJobOutageStopsAtGapLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			poll   = 10 * time.Millisecond
			maxGap = 100 * time.Millisecond
		)
		c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
		var calls atomic.Int32
		c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			// Only the first read succeeds; the outage lasts past the window.
			if calls.Add(1) > 1 {
				return true, nil, apierrors.NewServiceUnavailable("apiserver is shutting down")
			}
			return false, nil, nil
		})
		var logs []string
		logf := func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }

		start := time.Now()
		observations, err := observeNegativeJob(context.Background(), c, "gang", "neg-job", time.Second, poll, maxGap, logf)
		elapsed := time.Since(start)

		if err == nil || !strings.Contains(err.Error(), "for 110ms, more than the 100ms limit") {
			t.Fatalf("expected the gap error at the first failed poll past the limit, got %v after %d observations", err, observations)
		}
		// The last API error is kept for diagnosis.
		if !strings.Contains(err.Error(), "apiserver is shutting down") {
			t.Fatalf("gap error %q does not include the last API error", err)
		}
		// The check stops at the first poll past the limit instead of waiting
		// for the window to end.
		if elapsed != maxGap+poll {
			t.Fatalf("check stopped after %v, want %v", elapsed, maxGap+poll)
		}
		if got := calls.Load(); got != 12 {
			t.Fatalf("pod list called %d times, want 12 (no request after the gap limit)", got)
		}
		// Every skipped poll within the limit is logged with the time since the
		// last observation.
		if len(logs) != 10 || !strings.Contains(logs[0], "poll failed 10ms after the last successful observation (limit 100ms), retrying: apiserver is shutting down") {
			t.Fatalf("got %d retry logs, want 10 starting with the 10ms failure: %q", len(logs), logs)
		}
	})
}

func TestObserveNegativeJobThreeFailedPollsExceedProductionGap(t *testing.T) {
	// negativeMaxGap tolerates two failed polls in a row, not three.
	synctest.Test(t, func(t *testing.T) {
		poll := 100 * time.Millisecond
		c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
		var calls atomic.Int32
		c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			if n := calls.Add(1); n >= 2 && n <= 4 {
				return true, nil, apierrors.NewServiceUnavailable("unavailable")
			}
			return false, nil, nil
		})

		observations, err := observeNegativeJob(context.Background(), c, "gang", "neg-job", time.Second, poll, negativeMaxGap(poll), t.Logf)
		if err == nil || !strings.Contains(err.Error(), "for 400ms, more than the 350ms limit") {
			t.Fatalf("expected three failed polls in a row to exceed the gap limit, got %v after %d observations", err, observations)
		}
	})
}

func TestObserveNegativeJobParentDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})

		observations, err := observeNegativeJob(ctx, c, "gang", "neg-job", time.Second, 100*time.Millisecond, time.Second, t.Logf)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "stopped before the 1s window ended") {
			t.Fatalf("expected the caller's deadline to stop the check, got %v after %d observations", err, observations)
		}
	})
}

// recordingTB captures Logf and Fatalf from verifyJobSuspendedOrPending.
// Fatalf ends the calling goroutine, as testing.T does.
type recordingTB struct {
	testing.TB
	logs  []string
	fatal string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Logf(format string, args ...any) {
	r.logs = append(r.logs, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.fatal = fmt.Sprintf(format, args...)
	goruntime.Goexit()
}

func TestVerifyJobSuspendedOrPending(t *testing.T) {
	suspend := true
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"},
		Spec:       batchv1.JobSpec{Suspend: &suspend},
	}
	pod := func(nodeName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "neg-job-a", Namespace: "gang", Labels: map[string]string{"job-name": "neg-job"}},
			Spec:       corev1.PodSpec{NodeName: nodeName},
		}
	}
	original := *gangNegativeWindow
	t.Cleanup(func() { *gangNegativeWindow = original })

	run := func(t *testing.T, window time.Duration, setup func(*kubefake.Clientset), objects ...runtime.Object) *recordingTB {
		*gangNegativeWindow = window
		r := &recordingTB{}
		synctest.Test(t, func(t *testing.T) {
			c := kubefake.NewClientset(objects...)
			if setup != nil {
				setup(c)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				verifyJobSuspendedOrPending(context.Background(), r, c, "gang", "neg-job")
			}()
			<-done
		})
		return r
	}

	t.Run("pending job reports the observation count", func(t *testing.T) {
		// Polls at 0s, 1s and 2s fall inside the window.
		r := run(t, 2500*time.Millisecond, nil, job.DeepCopy(), pod(""))
		if r.fatal != "" {
			t.Fatalf("unexpected failure: %s", r.fatal)
		}
		if last := r.logs[len(r.logs)-1]; !strings.Contains(last, "in 3 successful observations during the 2.5s verification window") {
			t.Fatalf("last log %q does not report 3 observations", last)
		}
	})
	t.Run("bound pod fails the test", func(t *testing.T) {
		r := run(t, 2500*time.Millisecond, nil, job.DeepCopy(), pod("node-1"))
		if !strings.Contains(r.fatal, "Failed to verify negative job") || !strings.Contains(r.fatal, "partial scheduling detected") {
			t.Fatalf("expected a fatal partial scheduling failure, got %q", r.fatal)
		}
	})
	t.Run("outage past the production gap limit fails the test", func(t *testing.T) {
		// After the first observation, every read fails, so the poll at 4s
		// is the first one past the 3.5s limit.
		failAfterFirst := func(c *kubefake.Clientset) {
			var calls atomic.Int32
			c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
				if calls.Add(1) > 1 {
					return true, nil, apierrors.NewServiceUnavailable("unavailable")
				}
				return false, nil, nil
			})
		}
		r := run(t, 30*time.Second, failAfterFirst, job.DeepCopy(), pod(""))
		if !strings.Contains(r.fatal, "for 4s, more than the 3.5s limit") {
			t.Fatalf("expected a fatal gap failure at 4s, got %q", r.fatal)
		}
	})
}

func TestObserveNegativeJobLogsStalledRead(t *testing.T) {
	for _, tc := range []struct{ verb, resource, read string }{
		{verb: "get", resource: "jobs", read: "job get"},
		{verb: "list", resource: "pods", read: "pod list"},
	} {
		t.Run(tc.read, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
				var calls atomic.Int32
				c.PrependReactor(tc.verb, tc.resource, func(k8stesting.Action) (bool, runtime.Object, error) {
					// The second read stalls for 3.5 poll intervals, within
					// the gap limit.
					if calls.Add(1) == 2 {
						time.Sleep(350 * time.Millisecond)
					}
					return false, nil, nil
				})
				var logs []string
				logf := func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }

				observations, err := observeNegativeJob(context.Background(), c, "gang", "neg-job", 600*time.Millisecond, 100*time.Millisecond, time.Second, logf)
				if err != nil {
					t.Fatalf("unexpected error after %d observations: %v", observations, err)
				}
				var want []string
				for _, after := range []string{"100ms", "200ms", "300ms"} {
					want = append(want, "Negative job neg-job: "+tc.read+" still running after "+after+" (limit 1s since the last successful observation)")
				}
				if strings.Join(logs, "\n") != strings.Join(want, "\n") {
					t.Fatalf("got logs %q, want %q", logs, want)
				}
			})
		})
	}
}

func TestObserveNegativeJobWaitsForStalledReadLog(t *testing.T) {
	// A progress log still being written when the read returns finishes
	// before polling goes on, so no log comes after the check returns.
	synctest.Test(t, func(t *testing.T) {
		c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
		var calls atomic.Int32
		c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			if calls.Add(1) == 2 {
				time.Sleep(150 * time.Millisecond)
			}
			return false, nil, nil
		})
		release := make(chan struct{})
		var progressLogs atomic.Int32
		logf := func(format string, args ...any) {
			if strings.Contains(format, "still running") && progressLogs.Add(1) == 1 {
				// Hold the first progress log until the test releases it.
				<-release
			}
		}

		finished := make(chan struct{})
		go func() {
			defer close(finished)
			if _, err := observeNegativeJob(context.Background(), c, "gang", "neg-job", 300*time.Millisecond, 100*time.Millisecond, time.Second, logf); err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		}()
		// Without the wait for the log, the check would end with the 300ms
		// window.
		time.Sleep(400 * time.Millisecond)
		synctest.Wait()
		select {
		case <-finished:
			t.Fatalf("check returned while a progress log was still being written")
		default:
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("pod list called %d times while the progress log was held, want 2", got)
		}
		close(release)
		<-finished
	})
}

func TestObserveNegativeJobSkipsRetryableStatuses(t *testing.T) {
	gr := schema.GroupResource{Resource: "pods"}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "Timeout", err: apierrors.NewTimeoutError("request timed out", 0)},
		{name: "ServerTimeout", err: apierrors.NewServerTimeout(gr, "list", 0)},
		{name: "TooManyRequests", err: apierrors.NewTooManyRequests("throttled", 0)},
		{name: "ServiceUnavailable", err: apierrors.NewServiceUnavailable("unavailable")},
		{name: "InternalError", err: apierrors.NewInternalError(errors.New("etcd leader changed"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := kubefake.NewClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "neg-job", Namespace: "gang"}})
				var calls atomic.Int32
				c.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					// The second read fails once, between successful reads.
					if calls.Add(1) == 2 {
						return true, nil, tc.err
					}
					return false, nil, nil
				})

				observations, err := observeNegativeJob(context.Background(), c, "gang", "neg-job", 450*time.Millisecond, 100*time.Millisecond, time.Second, t.Logf)
				if err != nil {
					t.Fatalf("expected %s to be skipped, got %v", tc.name, err)
				}
				if observations != 4 {
					t.Fatalf("observations = %d, want 4 (polls at 0, 200, 300 and 400ms)", observations)
				}
			})
		})
	}
}
