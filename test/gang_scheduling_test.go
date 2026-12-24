package conformance

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	"k8s.io/client-go/restmapper"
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

		verifyJobComplete(ctx, t, clientset, dynamicClient, namespace, jobName)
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

func verifyJobComplete(ctx context.Context, t testing.TB, clientset kubernetes.Interface, dynamicClient dynamic.Interface, namespace, jobName string) {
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

	pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil {
		t.Fatalf("Failed to list pods for completed job: %v", err)
	}
	// In a reused namespace, Pods of an earlier Job with the same name can still be there.
	pods.Items = slices.DeleteFunc(pods.Items, func(pod corev1.Pod) bool { return !metav1.IsControlledBy(&pod, completedJob) })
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

	evidence, err := gangSchedulerEvidence(ctx, clientset, dynamicClient, completedJob, pods.Items)
	if err != nil {
		t.Fatalf("Job %s completed, but nothing shows that gang scheduler %q handled it: %v", jobName, *gangSchedulerName, err)
	}
	t.Logf("  %s", evidence)

	t.Logf("Positive job %s completed with %d pods verified", jobName, len(pods.Items))
}

func verifyJobSuspendedOrPending(ctx context.Context, t *testing.T, clientset kubernetes.Interface, namespace, jobName string) {
	verificationWindow := *gangNegativeWindow
	pollInterval := 1 * time.Second
	t.Logf("Verifying negative job %s remains suspended or pending without partial pods for %v...", jobName, verificationWindow)

	err := wait.PollUntilContextTimeout(ctx, pollInterval, verificationWindow, true, func(ctx context.Context) (bool, error) {
		job, err := clientset.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}

		isSuspended := job.Spec.Suspend != nil && *job.Spec.Suspend

		// Always list the Job's pods and assert zero bound/running pods,
		// even when the job is suspended. A broken controller could suspend
		// the Job after some pods were already created/bound.
		pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "job-name=" + jobName,
		})
		if err != nil {
			return false, err
		}

		for _, pod := range pods.Items {
			if pod.Status.Phase == corev1.PodRunning || pod.Spec.NodeName != "" {
				return false, fmt.Errorf("negative job %s has a running or bound pod %s (partial scheduling detected, suspended=%v)", jobName, pod.Name, isSuspended)
			}
		}

		// Continue polling - we want to observe the entire verification window
		return false, nil
	})

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "timed out") || strings.Contains(err.Error(), "context deadline") {
			t.Logf("Negative job %s successfully remained suspended or pending with 0 bound pods throughout the %v verification window.", jobName, verificationWindow)
		} else {
			t.Fatalf("Failed to verify negative job: %v", err)
		}
	} else {
		t.Fatalf("Unexpected success from polling loop")
	}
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

var volcanoPodGroupGVR = schema.GroupVersionResource{
	Group:    "scheduling.volcano.sh",
	Version:  "v1beta1",
	Resource: "podgroups",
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

	if _, err := dynamicClient.Resource(volcanoPodGroupGVR).Namespace(job.Namespace).Create(ctx, podGroup, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("failed to create Volcano PodGroup for job %s: %w", job.Name, err)
	}

	t.Cleanup(func() {
		t.Logf("Cleaning up Volcano PodGroup %s...", job.Name)
		err := dynamicClient.Resource(volcanoPodGroupGVR).Namespace(job.Namespace).Delete(ctx, job.Name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Logf("Failed to clean up Volcano PodGroup %s: %v", job.Name, err)
		}
	})
	return nil
}

// gangSchedulerEvidence returns what shows that the scheduler named by
// -gang-scheduler-name handled the completed Job, or an error if nothing does.
// A Job that completed is not evidence, because the default scheduler can also
// complete it.
// The evidence does not show that the Pods ran at the same time.
func gangSchedulerEvidence(ctx context.Context, clientset kubernetes.Interface, dynamicClient dynamic.Interface, job *batchv1.Job, pods []corev1.Pod) (string, error) {
	switch *gangSchedulerName {
	case "kueue":
		return kueueEvidence(ctx, clientset, dynamicClient, job)
	case "volcano":
		return volcanoEvidence(ctx, dynamicClient, job, pods)
	default:
		return "", fmt.Errorf("unsupported gang-scheduler-name %q", *gangSchedulerName)
	}
}

// kueueEvidence requires an Admitted Workload that is controlled by the Job.
// Kueue admits a Workload as a whole and unsuspends its Job only after that.
func kueueEvidence(ctx context.Context, clientset kubernetes.Interface, dynamicClient dynamic.Interface, job *batchv1.Job) (string, error) {
	resources, err := restmapper.GetAPIGroupResources(clientset.Discovery())
	if err != nil {
		return "", fmt.Errorf("discover API resources: %w", err)
	}
	// Kueue releases serve different versions, so use the one the cluster prefers.
	mapping, err := restmapper.NewDiscoveryRESTMapper(resources).RESTMapping(schema.GroupKind{Group: "kueue.x-k8s.io", Kind: "Workload"})
	if err != nil {
		return "", fmt.Errorf("the cluster does not serve the Kueue Workload API; install Kueue, or set -gang-scheduler-name to the gang scheduler that is installed: %w", err)
	}

	workloads, err := dynamicClient.Resource(mapping.Resource).Namespace(job.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", fmt.Errorf("list Kueue Workloads: %w", err)
	}
	for i := range workloads.Items {
		wl := &workloads.Items[i]
		if !metav1.IsControlledBy(wl, job) {
			continue
		}
		if !conditionTrue(wl.Object, "Admitted", "status", "conditions") {
			return "", fmt.Errorf("Kueue Workload %s is not Admitted: status %s", wl.GetName(), statusJSON(wl))
		}
		return fmt.Sprintf("Kueue Workload %s (%s) is Admitted", wl.GetName(), mapping.Resource.Version), nil
	}
	return "", fmt.Errorf("no Kueue Workload belongs to the Job, so Kueue did not manage it; set -gang-scheduler-namespace and -gang-job-labels so that the Job uses a LocalQueue")
}

// volcanoEvidence requires that every Pod was left to Volcano and that Volcano
// scheduled at least minMember Pods of the PodGroup.
func volcanoEvidence(ctx context.Context, dynamicClient dynamic.Interface, job *batchv1.Job, pods []corev1.Pod) (string, error) {
	for _, pod := range pods {
		if pod.Spec.SchedulerName != "volcano" {
			return "", fmt.Errorf("Pod %s has schedulerName %q, want \"volcano\"", pod.Name, pod.Spec.SchedulerName)
		}
	}
	podGroup, err := dynamicClient.Resource(volcanoPodGroupGVR).Namespace(job.Namespace).Get(ctx, job.Name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get Volcano PodGroup: %w", err)
	}
	// Volcano sets these two phases only when at least minMember Pods are scheduled.
	phase, _, _ := unstructured.NestedString(podGroup.Object, "status", "phase")
	if phase != "Running" && phase != "Completed" {
		return "", fmt.Errorf("Volcano PodGroup %s does not show minMember Pods scheduled: status %s", podGroup.GetName(), statusJSON(podGroup))
	}
	return fmt.Sprintf("Volcano PodGroup %s is %s", podGroup.GetName(), phase), nil
}
