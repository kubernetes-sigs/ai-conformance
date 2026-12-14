package conformance

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestBuildVGPUTestPod(t *testing.T) {
	baseContainers := func() []corev1.Container {
		return []corev1.Container{
			{Name: "prober", Image: "ubuntu:22.04", Command: []string{"/bin/sh", "-c"}, Args: []string{"sleep 3600"}},
		}
	}

	t.Run("DRA", func(t *testing.T) {
		spec := vgpuAllocationSpec{
			mode:        allocationModeDRA,
			deviceClass: "vgpu.nvidia.com",
		}
		pod, err := buildVGPUTestPod("test-ns", "vgpu-pod", baseContainers(), spec)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(pod.Spec.ResourceClaims) != 1 {
			t.Errorf("expected 1 ResourceClaim, got %d", len(pod.Spec.ResourceClaims))
		}
		if pod.Spec.ResourceClaims[0].ResourceClaimTemplateName == nil ||
			*pod.Spec.ResourceClaims[0].ResourceClaimTemplateName != vgpuClaimTemplateName {
			t.Errorf("expected ResourceClaimTemplateName %q, got %v",
				vgpuClaimTemplateName, pod.Spec.ResourceClaims[0].ResourceClaimTemplateName)
		}
		if len(pod.Spec.Containers[0].Resources.Claims) != 1 {
			t.Errorf("expected container to reference 1 claim, got %d", len(pod.Spec.Containers[0].Resources.Claims))
		}
		if len(pod.Spec.Containers[0].Resources.Limits) != 0 {
			t.Errorf("DRA mode should not set resource limits, got %v", pod.Spec.Containers[0].Resources.Limits)
		}
	})

	t.Run("DevicePlugin", func(t *testing.T) {
		spec := vgpuAllocationSpec{
			mode:             allocationModeDevicePlugin,
			extendedResource: "nvidia.com/vgpu-1g.5gb",
		}
		pod, err := buildVGPUTestPod("test-ns", "vgpu-pod", baseContainers(), spec)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(pod.Spec.ResourceClaims) != 0 {
			t.Errorf("device-plugin mode should not set ResourceClaims, got %v", pod.Spec.ResourceClaims)
		}
		rn := corev1.ResourceName("nvidia.com/vgpu-1g.5gb")
		qty, ok := pod.Spec.Containers[0].Resources.Limits[rn]
		if !ok {
			t.Fatalf("extended resource %q not in container Limits", rn)
		}
		if qty.Value() != 1 {
			t.Errorf("expected limit of 1, got %s", qty.String())
		}
	})

	t.Run("DevicePluginWithoutResource", func(t *testing.T) {
		spec := vgpuAllocationSpec{
			mode:             allocationModeDevicePlugin,
			extendedResource: "",
		}
		_, err := buildVGPUTestPod("test-ns", "vgpu-pod", baseContainers(), spec)
		if err == nil {
			t.Fatal("expected error for device-plugin mode without -vgpu-resource, got nil")
		}
	})

	t.Run("UnknownMode", func(t *testing.T) {
		spec := vgpuAllocationSpec{mode: "unknown"}
		_, err := buildVGPUTestPod("test-ns", "vgpu-pod", baseContainers(), spec)
		if err == nil {
			t.Fatal("expected error for unknown allocation mode, got nil")
		}
	})
}

func TestVGPUProbingContainer(t *testing.T) {
	t.Run("WithDevicePattern", func(t *testing.T) {
		c := vgpuProbingContainer("prober", "/dev/nvidia-caps/nvidia-cap*")
		if len(c.Args) == 0 {
			t.Fatal("container has no args")
		}
		if !strings.Contains(c.Args[0], "/dev/nvidia-caps/nvidia-cap*") {
			t.Errorf("args should contain the device pattern, got: %s", c.Args[0])
		}
		if !strings.Contains(c.Args[0], acceleratorCountResultPrefix) {
			t.Errorf("args should contain the probe result prefix %q, got: %s", acceleratorCountResultPrefix, c.Args[0])
		}
	})

	t.Run("WithoutDevicePattern", func(t *testing.T) {
		c := vgpuProbingContainer("prober", "")
		if len(c.Args) == 0 {
			t.Fatal("container has no args")
		}
		if strings.Contains(c.Args[0], acceleratorCountResultPrefix) {
			t.Errorf("args should not contain the probe prefix when no device pattern is set, got: %s", c.Args[0])
		}
	})
}

func TestResolveVGPUSpec(t *testing.T) {
	// Save and restore global flag values so individual subtests are isolated.
	origDC := *vgpuDeviceClass
	origER := *vgpuResource
	t.Cleanup(func() {
		*vgpuDeviceClass = origDC
		*vgpuResource = origER
	})

	t.Run("NeitherSet", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "", ""
		_, ok := resolveVGPUSpec()
		if ok {
			t.Error("expected ok=false when neither flag is set")
		}
	})

	t.Run("OnlyDeviceClass", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "vgpu.nvidia.com", ""
		spec, ok := resolveVGPUSpec()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if spec.mode != allocationModeDRA {
			t.Errorf("expected mode %q, got %q", allocationModeDRA, spec.mode)
		}
		if spec.deviceClass != "vgpu.nvidia.com" {
			t.Errorf("expected deviceClass %q, got %q", "vgpu.nvidia.com", spec.deviceClass)
		}
	})

	t.Run("OnlyResource", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "", "nvidia.com/vgpu-1g.5gb"
		spec, ok := resolveVGPUSpec()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if spec.mode != allocationModeDevicePlugin {
			t.Errorf("expected mode %q, got %q", allocationModeDevicePlugin, spec.mode)
		}
		if spec.extendedResource != "nvidia.com/vgpu-1g.5gb" {
			t.Errorf("expected extendedResource %q, got %q", "nvidia.com/vgpu-1g.5gb", spec.extendedResource)
		}
	})

	t.Run("BothSet", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "vgpu.nvidia.com", "nvidia.com/vgpu-1g.5gb"
		spec, ok := resolveVGPUSpec()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if spec.mode != allocationModeAuto {
			t.Errorf("expected mode %q, got %q", allocationModeAuto, spec.mode)
		}
	})
}

func TestFormatVGPUResource(t *testing.T) {
	cases := []struct {
		spec vgpuAllocationSpec
		want string
	}{
		{vgpuAllocationSpec{mode: allocationModeDRA, deviceClass: "vgpu.nvidia.com"}, "DeviceClass vgpu.nvidia.com"},
		{vgpuAllocationSpec{mode: allocationModeDevicePlugin, extendedResource: "nvidia.com/vgpu"}, "nvidia.com/vgpu"},
		{vgpuAllocationSpec{mode: "unknown", deviceClass: "vgpu.nvidia.com"}, "DeviceClass vgpu.nvidia.com"},
		{vgpuAllocationSpec{mode: "unknown", extendedResource: "nvidia.com/vgpu"}, "nvidia.com/vgpu"},
	}
	for _, tc := range cases {
		got := formatVGPUResource(tc.spec)
		if got != tc.want {
			t.Errorf("formatVGPUResource(%+v) = %q, want %q", tc.spec, got, tc.want)
		}
	}
}
