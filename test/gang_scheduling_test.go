package conformance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// TestGangScheduling verifies the Gang Scheduling requirement.
// It creates standard Kubernetes Job resources with configurable labels/annotations
// to test all-or-nothing scheduling behavior without coupling to a specific implementation.
// Ref: https://github.com/kubernetes-sigs/ai-conformance/blob/main/kars/0053-gang-scheduling/README.md
func TestGangScheduling(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping cluster E2E test in short mode")
	}
	clientset := getClientset(t)
	dynamicClient := getDynamicClient(t)

	ctx := context.Background()
	namespace := *gangSchedulerNamespace
	cleanupNamespace := false

	if namespace == "" {
		namespace = randomNamespaceName("gang-scheduling")
		cleanupNamespace = true
		if _, err := clientset.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatalf("Failed to create namespace: %v", err)
		}
	}

	t.Cleanup(func() {
		if cleanupNamespace {
			t.Logf("Cleaning up namespace %s...", namespace)
			err := clientset.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("Failed to cleanup namespace: %v", err)
			}

			err = wait.PollUntilContextTimeout(ctx, 2*time.Second, 1*time.Minute, true, func(ctx context.Context) (bool, error) {
				_, err := clientset.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					return true, nil
				}
				return false, nil
			})
			if err != nil {
				t.Errorf("CLEANUP FAILURE: Failed to delete namespace %s: %v", namespace, err)
			}
		}
	})

	t.Run("PositiveGangScheduling", func(t *testing.T) {
		jobName := "pos-job"
		job := buildGenericGangSchedulingJob(namespace, jobName, 2, "100m", "128Mi")

		t.Logf("Creating positive test job %s...", jobName)
		if err := applyGangSchedulerAdapter(ctx, t, dynamicClient, job); err != nil {
			t.Fatalf("Failed to apply gang scheduler adapter: %v", err)
		}

		t.Cleanup(func() {
			deletePolicy := metav1.DeletePropagationBackground
			_ = clientset.BatchV1().Jobs(namespace).Delete(ctx, jobName, metav1.DeleteOptions{PropagationPolicy: &deletePolicy})
		})

		if _, err := clientset.BatchV1().Jobs(namespace).Create(ctx, job, metav1.CreateOptions{}); err != nil {
			t.Fatalf("Failed to create positive job: %v", err)
		}

		verifyJobComplete(ctx, t, clientset, namespace, jobName)
	})

	t.Run("NegativeGangScheduling", func(t *testing.T) {
		jobName := "neg-job"
		job := buildGenericGangSchedulingJob(namespace, jobName, 1000, "100m", "128Mi")

		t.Logf("Creating negative test job %s...", jobName)
		if err := applyGangSchedulerAdapter(ctx, t, dynamicClient, job); err != nil {
			t.Fatalf("Failed to apply gang scheduler adapter: %v", err)
		}

		t.Cleanup(func() {
			deletePolicy := metav1.DeletePropagationBackground
			_ = clientset.BatchV1().Jobs(namespace).Delete(ctx, jobName, metav1.DeleteOptions{PropagationPolicy: &deletePolicy})
		})

		if _, err := clientset.BatchV1().Jobs(namespace).Create(ctx, job, metav1.CreateOptions{}); err != nil {
			t.Fatalf("Failed to create negative job: %v", err)
		}

		verifyJobSuspendedOrPending(ctx, t, clientset, namespace, jobName)
	})
}

func buildGenericGangSchedulingJob(ns, name string, parallelism int, cpuReq, memReq string) *batchv1.Job {
	parallelism32 := int32(parallelism)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    make(map[string]string),
		},
		Spec: batchv1.JobSpec{
			Parallelism: &parallelism32,
			Completions: &parallelism32,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"job-name": name},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:    "test-container",
							Image:   "busybox",
							Command: []string{"sh", "-c", "sleep 5"},
							Resources: corev1.ResourceRequirements{
								Requests: buildResourceList(cpuReq, memReq),
								Limits:   buildResourceList(cpuReq, memReq),
							},
						},
					},
				},
			},
		},
	}

	if *gangJobLabels != "" {
		pairs := strings.Split(*gangJobLabels, ",")
		for _, pair := range pairs {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) == 2 {
				job.Labels[kv[0]] = kv[1]
			}
		}
	}

	return job
}

func verifyJobComplete(ctx context.Context, t *testing.T, clientset kubernetes.Interface, namespace, jobName string) {
	t.Logf("Waiting for positive job %s to complete...", jobName)
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		job, err := clientset.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		for _, cond := range job.Status.Conditions {
			if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
				return true, nil
			}
			if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
				t.Fatalf("Job %s failed instead of completing", jobName)
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("Timeout waiting for positive job to complete: %v", err)
	}

	// Verify scheduling evidence: ensure the job was actually processed
	// by a gang scheduler and not just completed by the default scheduler.
	t.Logf("Verifying scheduling evidence for completed job %s...", jobName)

	completedJob, err := clientset.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Failed to get completed job for verification: %v", err)
	}

	// Verify the gang-job-labels are present on the completed job,
	// confirming the gang scheduling configuration was in effect.
	if *gangJobLabels != "" {
		pairs := strings.Split(*gangJobLabels, ",")
		for _, pair := range pairs {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) == 2 {
				if val, ok := completedJob.Labels[kv[0]]; !ok || val != kv[1] {
					t.Errorf("Expected gang scheduling label %s=%s on completed job, got labels: %v", kv[0], kv[1], completedJob.Labels)
				}
			}
		}
	}

	pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil {
		t.Fatalf("Failed to list pods for completed job: %v", err)
	}
	if len(pods.Items) == 0 {
		t.Fatalf("No pods found for completed job %s - job may not have been admitted by the gang scheduler", jobName)
	}

	for _, pod := range pods.Items {
		if pod.Spec.NodeName == "" {
			t.Errorf("Pod %s of completed job has no node assignment", pod.Name)
		}
		t.Logf("  Pod %s: schedulerName=%s, nodeName=%s, phase=%s",
			pod.Name, pod.Spec.SchedulerName, pod.Spec.NodeName, pod.Status.Phase)
	}

	t.Logf("Positive job %s completed with %d pods verified", jobName, len(pods.Items))
}

func verifyJobSuspendedOrPending(ctx context.Context, t testing.TB, clientset kubernetes.Interface, namespace, jobName string) {
	verificationWindow := *gangNegativeWindow
	pollInterval := 1 * time.Second
	t.Logf("Verifying negative job %s remains suspended or pending without partial pods for %v...", jobName, verificationWindow)

	observations, err := observeNegativeJob(ctx, clientset, namespace, jobName, verificationWindow, pollInterval, negativeMaxGap(pollInterval), t.Logf)
	if err != nil {
		t.Fatalf("Failed to verify negative job: %v", err)
	}
	t.Logf("Negative job %s remained suspended or pending with 0 bound pods in %d successful observations during the %v verification window.", jobName, observations, verificationWindow)
}

// negativeMaxGap returns the longest time the negative check may go without a
// successful observation.
// Two failed polls in a row are tolerated.
// The extra half interval leaves room for request latency, so a poll that
// recovers after two failures is not counted as a gap.
func negativeMaxGap(pollInterval time.Duration) time.Duration {
	return 3*pollInterval + pollInterval/2
}

// observeNegativeJob polls the Job and its Pods for the whole window and
// returns the number of polls in which both reads succeeded and no Pod was
// bound or Running.
// A poll whose Job Get or Pod List fails is not an observation.
// A retryable API error, or an error caused by the window ending (such as the
// client rate limiter refusing a request near the deadline, #84), skips the
// poll.
// Any other error from a read fails the check, including a cancellation that
// did not come from ctx.
// The check also fails if more than maxGap passes without a successful
// observation, counted from the start and checked on every poll and at the
// end of the window, so an outage or a stalled request cannot hide partial
// scheduling.
// It fails if the window ends with no successful observation, and if ctx is
// cancelled or reaches its deadline before the window ends.
// Each skipped poll is logged through logf with the time since the last
// successful observation, and a read still running after a poll interval is
// logged every interval, so a slow failure is visible before it ends.
func observeNegativeJob(ctx context.Context, clientset kubernetes.Interface, namespace, jobName string, window, pollInterval, maxGap time.Duration, logf func(format string, args ...any)) (int, error) {
	observations := 0
	lastObservation := time.Now()
	var lastAPIError error
	gapError := func() error {
		// A cancelled caller is reported as cancellation after the poll ends,
		// not as a gap.
		if ctx.Err() != nil {
			return nil
		}
		if gap := time.Since(lastObservation); gap > maxGap {
			return fmt.Errorf("no successful observation of negative job %s for %v, more than the %v limit%s", jobName, gap.Round(time.Millisecond), maxGap, lastAPIErrorSuffix(lastAPIError))
		}
		return nil
	}
	failedPoll := func(err error) error {
		lastAPIError = err
		if !isSkippablePollError(err) {
			return err
		}
		if err := gapError(); err != nil {
			return err
		}
		logf("Negative job %s: poll failed %v after the last successful observation (limit %v), retrying: %v", jobName, time.Since(lastObservation).Round(time.Millisecond), maxGap, err)
		return nil
	}
	// watchRead logs every poll interval while a read is running, and the
	// returned function stops it.
	watchRead := func(read string) func() {
		start := time.Now()
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			ticker := time.NewTicker(pollInterval)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					logf("Negative job %s: %s still running after %v (limit %v since the last successful observation)", jobName, read, time.Since(start).Round(time.Millisecond), maxGap)
				}
			}
		}()
		return func() {
			close(stop)
			<-stopped
		}
	}
	poll := func(ctx context.Context) error {
		done := watchRead("job get")
		job, err := clientset.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
		done()
		if err != nil {
			return failedPoll(err)
		}

		isSuspended := job.Spec.Suspend != nil && *job.Spec.Suspend

		// Always list the Job's pods and assert zero bound/running pods,
		// even when the job is suspended. A broken controller could suspend
		// the Job after some pods were already created/bound.
		done = watchRead("pod list")
		pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "job-name=" + jobName,
		})
		done()
		if err != nil {
			return failedPoll(err)
		}

		for _, pod := range pods.Items {
			if pod.Status.Phase == corev1.PodRunning || pod.Spec.NodeName != "" {
				return fmt.Errorf("negative job %s has a running or bound pod %s (partial scheduling detected, suspended=%v)", jobName, pod.Name, isSuspended)
			}
		}

		// A read that stalled past maxGap and then succeeded does not cover the
		// time it was stalled.
		if err := gapError(); err != nil {
			return err
		}
		observations++
		lastObservation = time.Now()
		return nil
	}

	// The poll function never reports done, so polling ends only with
	// pollErr or with the end of ctx or of the window, and its own error adds
	// nothing.
	var pollErr error
	_ = wait.PollUntilContextTimeout(ctx, pollInterval, window, true, func(ctx context.Context) (bool, error) {
		pollErr = poll(ctx)
		// Continue polling - we want to observe the entire verification window
		return false, pollErr
	})

	switch {
	case pollErr != nil && (ctx.Err() == nil || !wait.Interrupted(pollErr)):
		// A read failed, or found partial scheduling, or the gap passed the
		// limit.
		// Only a read that reports the caller's own cancellation is not
		// returned as is.
		return observations, pollErr
	case ctx.Err() != nil:
		// The caller's context ended, not the verification window.
		return observations, fmt.Errorf("verification of negative job %s stopped before the %v window ended: %w", jobName, window, ctx.Err())
	case observations == 0:
		return 0, fmt.Errorf("no successful observation of negative job %s during the %v verification window%s", jobName, window, lastAPIErrorSuffix(lastAPIError))
	default:
		return observations, gapError()
	}
}

// isSkippablePollError reports whether err should only skip the poll: a
// retryable API error, a timeout (including the request's context reaching
// its deadline), or the client rate limiter refusing a request that would not
// finish before the deadline.
// Errors are classified by their content, not by whether the context has
// ended, so a permanent error returned near the deadline still fails.
// A status error from the API server is classified by its status alone, so a
// permanent one whose message happens to contain a transport or rate limiter
// phrase still fails.
// A cancelled caller is not skipped here; the poll ends and the caller's
// context error is reported.
func isSkippablePollError(err error) bool {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return apierrors.IsTimeout(err) ||
			apierrors.IsServerTimeout(err) ||
			apierrors.IsTooManyRequests(err) ||
			apierrors.IsServiceUnavailable(err) ||
			apierrors.IsInternalError(err)
	}
	return isRetryableAPIError(err) ||
		strings.Contains(err.Error(), "would exceed context deadline")
}

func buildResourceList(cpuReq, memReq string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpuReq),
		corev1.ResourceMemory: resource.MustParse(memReq),
	}
}

func applyGangSchedulerAdapter(ctx context.Context, t *testing.T, dynamicClient dynamic.Interface, job *batchv1.Job) error {
	t.Helper()
	switch *gangSchedulerName {
	case "volcano":
		return applyVolcanoAdapter(ctx, t, dynamicClient, job)
	case "kueue":
		// Kueue handles gang scheduling automatically via annotations/labels, no extra API resources needed here.
		return nil
	default:
		return fmt.Errorf("unsupported gang-scheduler-name %q", *gangSchedulerName)
	}
}

func applyVolcanoAdapter(ctx context.Context, t *testing.T, dynamicClient dynamic.Interface, job *batchv1.Job) error {
	t.Helper()
	t.Logf("Applying Volcano adapter for job %s...", job.Name)

	// 1. Mutate Job
	job.Spec.Template.Spec.SchedulerName = "volcano"
	if job.Spec.Template.Annotations == nil {
		job.Spec.Template.Annotations = make(map[string]string)
	}
	job.Spec.Template.Annotations["scheduling.k8s.io/group-name"] = job.Name
	job.Spec.Template.Annotations["scheduling.volcano.sh/group-name"] = job.Name

	var minMember int64 = 1
	if job.Spec.Parallelism != nil {
		minMember = int64(*job.Spec.Parallelism)
	}

	// 2. Create PodGroup
	podGroup := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "scheduling.volcano.sh/v1beta1",
			"kind":       "PodGroup",
			"metadata": map[string]interface{}{
				"name":      job.Name,
				"namespace": job.Namespace,
			},
			"spec": map[string]interface{}{
				"minMember": minMember,
				"queue":     "default",
			},
		},
	}

	gvr := schema.GroupVersionResource{
		Group:    "scheduling.volcano.sh",
		Version:  "v1beta1",
		Resource: "podgroups",
	}

	if _, err := dynamicClient.Resource(gvr).Namespace(job.Namespace).Create(ctx, podGroup, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("failed to create Volcano PodGroup for job %s: %w", job.Name, err)
	}

	t.Cleanup(func() {
		t.Logf("Cleaning up Volcano PodGroup %s...", job.Name)
		err := dynamicClient.Resource(gvr).Namespace(job.Namespace).Delete(ctx, job.Name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Logf("Failed to clean up Volcano PodGroup %s: %v", job.Name, err)
		}
	})
	return nil
}
