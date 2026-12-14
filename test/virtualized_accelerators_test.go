package conformance

import (
	"context"
	"flag"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	vgpuClaimTemplateName = "vgpu-claim-template"
	vgpuRequestName       = "single-vgpu"
)

var (
	vgpuDeviceClass     *string
	vgpuDRADriver       *string
	vgpuResource        *string
	vgpuDevicePattern   *string
	vgpuScheduleTimeout *time.Duration
)

func init() {
	registerFlagGroup("vgpu", "Virtualized Accelerator Flags (TestVirtualizedAccelerators)")
	vgpuDeviceClass = flag.String("vgpu-device-class", "",
		"DRA DeviceClass name for virtualized accelerators (e.g. vgpu.nvidia.com). "+
			"When set, the test requests a vGPU via DRA.")
	vgpuDRADriver = flag.String("vgpu-dra-driver", "",
		"DRA driver name for the vGPU ResourceSlices. "+
			"Defaults to the value of -vgpu-device-class when unset; set explicitly when the driver name differs from the DeviceClass.")
	vgpuResource = flag.String("vgpu-resource", "",
		"Extended resource name for virtualized accelerators "+
			"(e.g. nvidia.com/vgpu-1g.5gb). Used when DRA is unavailable or unset.")
	vgpuDevicePattern = flag.String("vgpu-device-pattern", "",
		"Shell glob matching vGPU device nodes inside a container "+
			"(e.g. /dev/nvidia-caps/nvidia-cap*). "+
			"When set, VirtualizedAcceleratorAccessible verifies the device is visible inside the pod.")
	vgpuScheduleTimeout = flag.Duration("vgpu-schedule-timeout", 2*time.Minute,
		"How long to wait for the vGPU pod to reach Running before reporting an environment error.")
}

// vgpuAllocationSpec holds the allocation mode and resource identifiers for
// the vGPU test.
type vgpuAllocationSpec struct {
	mode             string
	deviceClass      string
	extendedResource string
}

// resolveVGPUSpec returns the allocation spec derived from flags, or ok=false
// when neither -vgpu-device-class nor -vgpu-resource is set, indicating the
// test should skip (the platform may not support virtualized accelerators).
func resolveVGPUSpec() (vgpuAllocationSpec, bool) {
	dc, er := *vgpuDeviceClass, *vgpuResource
	switch {
	case dc != "" && er != "":
		return vgpuAllocationSpec{mode: allocationModeAuto, deviceClass: dc, extendedResource: er}, true
	case dc != "":
		return vgpuAllocationSpec{mode: allocationModeDRA, deviceClass: dc}, true
	case er != "":
		return vgpuAllocationSpec{mode: allocationModeDevicePlugin, extendedResource: er}, true
	default:
		return vgpuAllocationSpec{}, false
	}
}

// effectiveVGPUDRADriver returns the DRA driver name to use for ResourceSlice
// lookups: -vgpu-dra-driver when set, otherwise the DeviceClass name.
func effectiveVGPUDRADriver(deviceClass string) string {
	if d := *vgpuDRADriver; d != "" {
		return d
	}
	return deviceClass
}

// TestVirtualizedAccelerators verifies KAR-0004 (Virtualized Accelerators):
// the platform exposes virtualized accelerators (e.g. vGPU) through the same
// well-defined Kubernetes mechanisms (DRA or device plugin) used for physical
// fractional GPUs, so workloads can consume them portably.
//
// The test requires at least one of -vgpu-device-class or -vgpu-resource.
// When neither flag is set, the test skips with an N/A message — the platform
// may not support virtualized accelerators.
//
// Ref: https://github.com/kubernetes-sigs/ai-conformance/tree/main/kars/0004-virtualized-accelerators
func TestVirtualizedAccelerators(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping cluster E2E test in short mode")
	}
	if !flag.Parsed() {
		flag.Parse()
	}

	spec, ok := resolveVGPUSpec()
	if !ok {
		t.Skip("Skipping KAR-0004: set -vgpu-device-class or -vgpu-resource to test virtualized accelerator support (N/A when the platform has none).")
	}

	clientset := getClientset(t)
	ctx := context.Background()

	namespace := randomNamespaceName("ai-conformance-vgpu")
	t.Cleanup(func() {
		if err := deleteNamespaceAndWait(ctx, t, clientset, namespace); err != nil {
			t.Errorf("CLEANUP FAILURE: %v. Please ensure namespace %s is terminated manually to avoid resource leaks.", err, namespace)
		}
	})

	mode, vgpuNode, err := detectVGPUAllocationMode(ctx, clientset, spec, t.Logf)
	if err != nil {
		t.Fatalf("ENVIRONMENT ERROR: %v", err)
	}
	t.Logf("Virtualized accelerator test running with allocation mode: %s (node: %s)", mode, vgpuNode)
	spec.mode = mode

	setupVGPUNamespace(ctx, t, clientset, namespace, spec)

	var scheduledPod *corev1.Pod

	t.Run("VirtualizedAcceleratorScheduled", func(t *testing.T) {
		podName := "vgpu-probe-pod"
		var pod *corev1.Pod
		t.Cleanup(func() {
			if err := deletePodAndWait(ctx, clientset, namespace, podName, pod); err != nil {
				t.Errorf("Cleanup of Pod %s incomplete: %v", podName, err)
			}
		})

		containers := []corev1.Container{vgpuProbingContainer("prober", *vgpuDevicePattern)}
		pod, err = buildVGPUTestPod(namespace, podName, containers, spec)
		if err != nil {
			t.Fatalf("Failed to build vGPU test pod: %v", err)
		}
		createTestPod(ctx, t, clientset, pod)

		t.Logf("Waiting up to %s for vGPU pod %s to reach Running...", *vgpuScheduleTimeout, podName)
		running, err := waitForPodsRunning(ctx, clientset, namespace, []string{podName}, *vgpuScheduleTimeout)
		if err != nil {
			phase := "unknown"
			if p, gerr := clientset.CoreV1().Pods(namespace).Get(ctx, podName, metav1.GetOptions{}); gerr == nil {
				phase = string(p.Status.Phase)
				if unschedulable, msg := podUnschedulable(p); unschedulable {
					t.Fatalf("ENVIRONMENT ERROR: vGPU pod %s is unschedulable — verify the cluster has a node with %q available: %s",
						podName, formatVGPUResource(spec), msg)
				}
			}
			t.Fatalf("ENVIRONMENT ERROR: vGPU pod did not reach Running within %s (phase: %s): %v",
				*vgpuScheduleTimeout, phase, err)
		}
		scheduledPod = running[podName]
		t.Logf("PASS: virtualized accelerator pod scheduled and running on node %s via %s", scheduledPod.Spec.NodeName, mode)
	})

	t.Run("VirtualizedAcceleratorAccessible", func(t *testing.T) {
		if scheduledPod == nil {
			t.Skip("VirtualizedAcceleratorScheduled did not complete; cannot verify device visibility.")
		}
		if *vgpuDevicePattern == "" {
			t.Skip("No -vgpu-device-pattern set; skipping in-container device visibility check " +
				"(set -vgpu-device-pattern to fully verify KAR-0004 device accessibility).")
		}
		// The prober emits "RESULT: ACCELERATOR_COUNT=<n>" using
		// acceleratorProbeCommand. verifyAcceleratorCountInLogs polls the pod
		// logs until the result line appears or the poll timeout elapses.
		verifyAcceleratorCountInLogs(ctx, t, clientset, namespace, scheduledPod.Name, "prober", 1)
	})

	t.Run("APIConsistencyWithPhysicalAccelerators", func(t *testing.T) {
		// KAR-0004 asks that vGPUs are exposed through the same mechanism as
		// physical fractional GPUs. A mismatch is logged as a warning rather
		// than a hard failure because the KAR is SHOULD.
		physCfg, err := lookupAcceleratorConfig(*acceleratorType)
		if err != nil {
			t.Skipf("Physical accelerator type %q not recognized; skipping consistency check.", *acceleratorType)
		}
		physMode, _, err := detectAllocationMode(ctx, clientset, *allocationMode, physCfg, t.Logf)
		if err != nil {
			t.Skipf("Physical accelerator not available on this cluster; skipping consistency check: %v", err)
		}
		if physMode != mode {
			t.Logf("WARNING: physical accelerator uses %q allocation but virtualized accelerator uses %q; "+
				"KAR-0004 recommends consistency so workloads remain portable across accelerator types", physMode, mode)
		} else {
			t.Logf("PASS: virtualized and physical accelerators both use %q allocation", mode)
		}
	})
}

// detectVGPUAllocationMode resolves the requested allocation mode against the
// cluster, returning the effective mode and a concrete node. In auto mode DRA
// is tried first (when -vgpu-device-class is set), with device plugin as
// fallback (when -vgpu-resource is set).
func detectVGPUAllocationMode(
	ctx context.Context,
	c kubernetes.Interface,
	spec vgpuAllocationSpec,
	logf func(string, ...any),
) (string, string, error) {
	tryDRA := func() (string, error) {
		if spec.deviceClass == "" {
			return "", fmt.Errorf("-vgpu-device-class not set")
		}
		cfg := AcceleratorConfig{
			DeviceClass: spec.deviceClass,
			DRADriver:   effectiveVGPUDRADriver(spec.deviceClass),
		}
		node, err := checkDRAUsable(ctx, c, cfg, logf)
		if err != nil {
			return "", fmt.Errorf("DRA DeviceClass %q: %w", spec.deviceClass, err)
		}
		return node, nil
	}
	tryDP := func() (string, error) {
		if spec.extendedResource == "" {
			return "", fmt.Errorf("-vgpu-resource not set")
		}
		cfg := AcceleratorConfig{ExtendedResource: spec.extendedResource}
		node, err := checkDevicePluginUsable(ctx, c, cfg, logf)
		if err != nil {
			return "", fmt.Errorf("extended resource %q: %w", spec.extendedResource, err)
		}
		return node, nil
	}

	switch spec.mode {
	case allocationModeDRA:
		node, err := tryDRA()
		if err != nil {
			return "", "", err
		}
		return allocationModeDRA, node, nil
	case allocationModeDevicePlugin:
		node, err := tryDP()
		if err != nil {
			return "", "", err
		}
		return allocationModeDevicePlugin, node, nil
	case allocationModeAuto:
		node, err := tryDRA()
		if err == nil {
			logf("Auto-detected vGPU allocation mode: dra")
			return allocationModeDRA, node, nil
		}
		logf("vGPU DRA not usable (%v); trying device plugin...", err)
		node, err = tryDP()
		if err == nil {
			logf("Auto-detected vGPU allocation mode: device-plugin")
			return allocationModeDevicePlugin, node, nil
		}
		return "", "", fmt.Errorf("no usable vGPU allocation mechanism found "+
			"(DRA device class %q unavailable and device plugin resource %q not found)",
			spec.deviceClass, spec.extendedResource)
	default:
		return "", "", fmt.Errorf("unknown allocation mode %q", spec.mode)
	}
}

// setupVGPUNamespace creates the test namespace and, in DRA mode, the
// ResourceClaimTemplate the vGPU pod references.
func setupVGPUNamespace(ctx context.Context, t *testing.T, c kubernetes.Interface, ns string, spec vgpuAllocationSpec) {
	t.Helper()
	if _, err := c.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("Failed to create namespace %s: %v", ns, err)
	}
	if spec.mode != allocationModeDRA {
		return
	}
	tmpl := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: vgpuClaimTemplateName, Namespace: ns},
		Spec: resourcev1.ResourceClaimTemplateSpec{
			Spec: resourcev1.ResourceClaimSpec{
				Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{{
						Name: vgpuRequestName,
						Exactly: &resourcev1.ExactDeviceRequest{
							DeviceClassName: spec.deviceClass,
							Count:           1,
						},
					}},
				},
			},
		},
	}
	if _, err := c.ResourceV1().ResourceClaimTemplates(ns).Create(ctx, tmpl, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("Failed to create vGPU ResourceClaimTemplate: %v", err)
	}
}

// buildVGPUTestPod constructs (without creating) a pod that requests one
// virtualized accelerator via the specified allocation mode. Pure function so
// that pod construction is unit-testable without a cluster.
func buildVGPUTestPod(ns, name string, containers []corev1.Container, spec vgpuAllocationSpec) (*corev1.Pod, error) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.PodSpec{
			Containers: containers,
		},
	}
	switch spec.mode {
	case allocationModeDRA:
		claimRef := "vgpu-claim"
		tmplName := vgpuClaimTemplateName
		pod.Spec.ResourceClaims = []corev1.PodResourceClaim{{
			Name:                      claimRef,
			ResourceClaimTemplateName: &tmplName,
		}}
		pod.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: claimRef}}
	case allocationModeDevicePlugin:
		if spec.extendedResource == "" {
			return nil, fmt.Errorf("device-plugin allocation mode requires -vgpu-resource to be set")
		}
		rn := corev1.ResourceName(spec.extendedResource)
		if pod.Spec.Containers[0].Resources.Limits == nil {
			pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{}
		}
		pod.Spec.Containers[0].Resources.Limits[rn] = *resource.NewQuantity(1, resource.DecimalSI)
	default:
		return nil, fmt.Errorf("cannot build pod: unknown allocation mode %q (must be %q or %q)",
			spec.mode, allocationModeDRA, allocationModeDevicePlugin)
	}
	return pod, nil
}

// vgpuProbingContainer returns a container that counts matching vGPU device
// nodes (when devicePattern is non-empty) and then sleeps, keeping the pod
// alive for the VirtualizedAcceleratorAccessible subtest. The device count is
// emitted as "RESULT: ACCELERATOR_COUNT=<n>", which verifyAcceleratorCountInLogs
// parses.
func vgpuProbingContainer(name, devicePattern string) corev1.Container {
	var args string
	if devicePattern != "" {
		args = acceleratorProbeCommand(devicePattern) + "\nsleep 3600"
	} else {
		args = "echo 'vGPU pod running'; sleep 3600"
	}
	return corev1.Container{
		Name:    name,
		Image:   "ubuntu:22.04",
		Command: []string{"/bin/sh", "-c"},
		Args:    []string{args},
	}
}

// formatVGPUResource returns a human-readable description of the vGPU resource
// being tested (for error messages).
func formatVGPUResource(spec vgpuAllocationSpec) string {
	switch spec.mode {
	case allocationModeDRA:
		return "DeviceClass " + spec.deviceClass
	case allocationModeDevicePlugin:
		return spec.extendedResource
	default:
		if spec.deviceClass != "" {
			return "DeviceClass " + spec.deviceClass
		}
		return spec.extendedResource
	}
}
