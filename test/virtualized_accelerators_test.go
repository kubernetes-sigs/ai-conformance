package conformance

import (
	"context"
	"flag"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
		"DRA DeviceClass name for virtualized accelerators (e.g. mig.nvidia.com). "+
			"When set, the test requests a vGPU via DRA.")
	vgpuDRADriver = flag.String("vgpu-dra-driver", "",
		"DRA driver name for the vGPU ResourceSlices. "+
			"Defaults to the DRA driver of -accelerator-type when unset; set explicitly when the driver name differs from the -accelerator-type driver.")
	vgpuResource = flag.String("vgpu-resource", "",
		"Extended resource name for virtualized accelerators "+
			"(e.g. nvidia.com/vgpu-1g.5gb). Used when DRA is unavailable or unset.")
	vgpuDevicePattern = flag.String("vgpu-device-pattern", "",
		"Shell glob matching vGPU device nodes inside a container. "+
			"Defaults to the DevicePattern of -accelerator-type when unset. "+
			"When resolved, VirtualizedAcceleratorAccessible verifies the device is visible inside the pod.")
	vgpuScheduleTimeout = flag.Duration("vgpu-schedule-timeout", 2*time.Minute,
		"How long to wait for the vGPU pod to reach Running before reporting an environment error.")
}

// resolveVGPUConfig builds an AcceleratorConfig from the vgpu flags, inheriting
// the DRA driver, device pattern, and taint key from -accelerator-type defaults
// when their vgpu-specific flags are unset. Returns ok=false when neither
// -vgpu-device-class nor -vgpu-resource is set.
func resolveVGPUConfig() (AcceleratorConfig, string, bool) {
	dc, er := *vgpuDeviceClass, *vgpuResource
	var requestedMode string
	switch {
	case dc != "" && er != "":
		requestedMode = allocationModeAuto
	case dc != "":
		requestedMode = allocationModeDRA
	case er != "":
		requestedMode = allocationModeDevicePlugin
	default:
		return AcceleratorConfig{}, "", false
	}

	var physCfg AcceleratorConfig
	if cfg, err := lookupAcceleratorConfig(*acceleratorType); err == nil {
		physCfg = cfg
	}

	draDriver := *vgpuDRADriver
	if draDriver == "" {
		draDriver = physCfg.DRADriver
	}

	devicePattern := *vgpuDevicePattern
	if devicePattern == "" {
		devicePattern = physCfg.DevicePattern
	}

	return AcceleratorConfig{
		DeviceClass:      dc,
		DRADriver:        draDriver,
		ExtendedResource: er,
		DevicePattern:    devicePattern,
		TaintKey:         physCfg.TaintKey,
	}, requestedMode, true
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

	vgpuCfg, requestedMode, ok := resolveVGPUConfig()
	if !ok {
		t.Skip("Skipping KAR-0004: set -vgpu-device-class or -vgpu-resource to test virtualized accelerator support (N/A when the platform has none).")
	}

	clientset := getClientset(t)
	ctx := context.Background()

	mode, _, err := detectAllocationMode(ctx, clientset, requestedMode, vgpuCfg, t.Logf)
	if err != nil {
		t.Fatalf("ENVIRONMENT ERROR: %v", err)
	}
	t.Logf("Virtualized accelerator test running with allocation mode: %s", mode)

	namespace := randomNamespaceName("ai-conformance-vgpu")
	t.Cleanup(func() {
		if err := deleteNamespaceAndWait(ctx, t, clientset, namespace); err != nil {
			t.Errorf("CLEANUP FAILURE: %v. Please ensure namespace %s is terminated manually to avoid resource leaks.", err, namespace)
		}
	})
	setupTestEnvironment(ctx, t, clientset, namespace, mode, vgpuCfg)

	var scheduledPod *corev1.Pod

	t.Run("VirtualizedAcceleratorScheduled", func(t *testing.T) {
		podName := "vgpu-probe-pod"
		var pod *corev1.Pod
		t.Cleanup(func() {
			if err := deletePodAndWait(ctx, clientset, namespace, podName, pod); err != nil {
				t.Errorf("Cleanup of Pod %s incomplete: %v", podName, err)
			}
		})

		containers := []corev1.Container{acceleratorProbingContainer("prober", vgpuCfg)}
		pod, err = buildTestPod(namespace, podName, containers, testPodConfig{grantAccelerator: true, mode: mode, cfg: vgpuCfg})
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
						podName, formatVGPUResource(mode, vgpuCfg), msg)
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
		if vgpuCfg.DevicePattern == "" {
			t.Skip("No device pattern resolved for the vGPU; set -vgpu-device-pattern or a recognized -accelerator-type to verify device visibility.")
		}
		verifyAcceleratorCountInLogs(ctx, t, clientset, namespace, scheduledPod.Name, "prober", 1)
	})

	t.Run("APIConsistencyWithPhysicalAccelerators", func(t *testing.T) {
		physCfg, err := lookupAcceleratorConfig(*acceleratorType)
		if err != nil {
			t.Skipf("Physical accelerator type %q not recognized; skipping consistency check.", *acceleratorType)
		}
		if vgpuSameResourceAsPhysical(mode, vgpuCfg, physCfg) {
			t.Skip("vGPU flags reference the same resource as -accelerator-type; consistency check is N/A.")
		}
		physMode, _, err := detectAllocationMode(ctx, clientset, *allocationMode, physCfg, t.Logf)
		if err != nil {
			t.Skipf("Physical accelerator not available on this cluster; skipping consistency check: %v", err)
		}
		if physMode != mode {
			t.Fatalf("FAIL: physical accelerator uses %q allocation but virtualized accelerator uses %q; "+
				"KAR-0004 requires consistency so workloads remain portable across accelerator types", physMode, mode)
		}
		t.Logf("PASS: virtualized and physical accelerators both use %q allocation", mode)
	})
}

// formatVGPUResource returns a human-readable description of the vGPU resource
// being tested (for error messages).
func formatVGPUResource(mode string, cfg AcceleratorConfig) string {
	switch mode {
	case allocationModeDRA:
		return "DeviceClass " + cfg.DeviceClass
	case allocationModeDevicePlugin:
		return cfg.ExtendedResource
	default:
		if cfg.DeviceClass != "" {
			return "DeviceClass " + cfg.DeviceClass
		}
		return cfg.ExtendedResource
	}
}

// vgpuSameResourceAsPhysical reports whether the vGPU config references the
// same Kubernetes resource as the physical accelerator, in which case the
// APIConsistencyWithPhysicalAccelerators subtest is not meaningful.
func vgpuSameResourceAsPhysical(mode string, vgpuCfg, physCfg AcceleratorConfig) bool {
	switch mode {
	case allocationModeDRA:
		return vgpuCfg.DeviceClass != "" && vgpuCfg.DeviceClass == physCfg.DeviceClass
	case allocationModeDevicePlugin:
		return vgpuCfg.ExtendedResource != "" && vgpuCfg.ExtendedResource == physCfg.ExtendedResource
	}
	return false
}
