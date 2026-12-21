package conformance

import (
	"testing"
)

func TestResolveVGPUConfig(t *testing.T) {
	origDC := *vgpuDeviceClass
	origER := *vgpuResource
	origDriver := *vgpuDRADriver
	origPattern := *vgpuDevicePattern
	t.Cleanup(func() {
		*vgpuDeviceClass = origDC
		*vgpuResource = origER
		*vgpuDRADriver = origDriver
		*vgpuDevicePattern = origPattern
	})

	t.Run("NeitherSet", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "", ""
		_, _, ok := resolveVGPUConfig()
		if ok {
			t.Error("expected ok=false when neither flag is set")
		}
	})

	t.Run("OnlyDeviceClass", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "vgpu.nvidia.com", ""
		_, mode, ok := resolveVGPUConfig()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if mode != allocationModeDRA {
			t.Errorf("expected mode %q, got %q", allocationModeDRA, mode)
		}
	})

	t.Run("OnlyResource", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "", "nvidia.com/vgpu-1g.5gb"
		_, mode, ok := resolveVGPUConfig()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if mode != allocationModeDevicePlugin {
			t.Errorf("expected mode %q, got %q", allocationModeDevicePlugin, mode)
		}
	})

	t.Run("BothSet", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "vgpu.nvidia.com", "nvidia.com/vgpu-1g.5gb"
		_, mode, ok := resolveVGPUConfig()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if mode != allocationModeAuto {
			t.Errorf("expected mode %q, got %q", allocationModeAuto, mode)
		}
	})

	t.Run("DRADriverInheritedFromAcceleratorType", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "mig.nvidia.com", ""
		*vgpuDRADriver = ""
		cfg, _, ok := resolveVGPUConfig()
		if !ok {
			t.Fatal("expected ok=true")
		}
		// -accelerator-type defaults to "nvidia" whose DRADriver is "gpu.nvidia.com",
		// proving that the driver is not silently derived from the DeviceClass name.
		if cfg.DRADriver != "gpu.nvidia.com" {
			t.Errorf("expected DRADriver %q from -accelerator-type config, got %q", "gpu.nvidia.com", cfg.DRADriver)
		}
	})

	t.Run("DRADriverExplicitOverride", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "mig.nvidia.com", ""
		*vgpuDRADriver = "custom-driver.example.com"
		cfg, _, ok := resolveVGPUConfig()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if cfg.DRADriver != "custom-driver.example.com" {
			t.Errorf("expected explicit DRADriver %q, got %q", "custom-driver.example.com", cfg.DRADriver)
		}
	})

	t.Run("DevicePatternInheritedFromAcceleratorType", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "mig.nvidia.com", ""
		*vgpuDevicePattern = ""
		cfg, _, ok := resolveVGPUConfig()
		if !ok {
			t.Fatal("expected ok=true")
		}
		// -accelerator-type defaults to "nvidia" whose DevicePattern is "/dev/nvidia[0-9]*".
		if cfg.DevicePattern != "/dev/nvidia[0-9]*" {
			t.Errorf("expected DevicePattern %q from -accelerator-type config, got %q", "/dev/nvidia[0-9]*", cfg.DevicePattern)
		}
	})

	t.Run("DevicePatternExplicitOverride", func(t *testing.T) {
		*vgpuDeviceClass, *vgpuResource = "mig.nvidia.com", ""
		*vgpuDevicePattern = "/dev/mygpu[0-9]*"
		cfg, _, ok := resolveVGPUConfig()
		if !ok {
			t.Fatal("expected ok=true")
		}
		if cfg.DevicePattern != "/dev/mygpu[0-9]*" {
			t.Errorf("expected explicit DevicePattern %q, got %q", "/dev/mygpu[0-9]*", cfg.DevicePattern)
		}
	})
}

func TestFormatVGPUResource(t *testing.T) {
	cases := []struct {
		mode string
		cfg  AcceleratorConfig
		want string
	}{
		{allocationModeDRA, AcceleratorConfig{DeviceClass: "vgpu.nvidia.com"}, "DeviceClass vgpu.nvidia.com"},
		{allocationModeDevicePlugin, AcceleratorConfig{ExtendedResource: "nvidia.com/vgpu"}, "nvidia.com/vgpu"},
		{"unknown", AcceleratorConfig{DeviceClass: "vgpu.nvidia.com"}, "DeviceClass vgpu.nvidia.com"},
		{"unknown", AcceleratorConfig{ExtendedResource: "nvidia.com/vgpu"}, "nvidia.com/vgpu"},
	}
	for _, tc := range cases {
		got := formatVGPUResource(tc.mode, tc.cfg)
		if got != tc.want {
			t.Errorf("formatVGPUResource(%q, %+v) = %q, want %q", tc.mode, tc.cfg, got, tc.want)
		}
	}
}

func TestVGPUSameResourceAsPhysical(t *testing.T) {
	nvidiaPhys := AcceleratorConfig{
		DeviceClass:      "gpu.nvidia.com",
		ExtendedResource: "nvidia.com/gpu",
	}
	cases := []struct {
		mode    string
		vgpuCfg AcceleratorConfig
		want    bool
	}{
		{allocationModeDRA, AcceleratorConfig{DeviceClass: "gpu.nvidia.com"}, true},
		{allocationModeDRA, AcceleratorConfig{DeviceClass: "mig.nvidia.com"}, false},
		{allocationModeDevicePlugin, AcceleratorConfig{ExtendedResource: "nvidia.com/gpu"}, true},
		{allocationModeDevicePlugin, AcceleratorConfig{ExtendedResource: "nvidia.com/vgpu-1g.5gb"}, false},
		{allocationModeAuto, AcceleratorConfig{DeviceClass: "gpu.nvidia.com"}, false},
	}
	for _, tc := range cases {
		got := vgpuSameResourceAsPhysical(tc.mode, tc.vgpuCfg, nvidiaPhys)
		if got != tc.want {
			t.Errorf("vgpuSameResourceAsPhysical(%q, %+v, nvidiaPhys) = %v, want %v", tc.mode, tc.vgpuCfg, got, tc.want)
		}
	}
}
