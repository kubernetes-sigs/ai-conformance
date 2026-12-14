# KAR-0004: Virtualized Accelerators

## Description

For accelerators that support virtualized accelerator technologies (e.g. vGPU), provide well-defined mechanisms for these to be exposed and managed, maintaining consistency with physical fractional GPUs. 

Forward-looking: Once the accelerator supports virtualized accelerator technologies as part of DRA, then the platform should use the DRA mechanism.

## Motivation

AI/ML workloads on Kubernetes need virtualized accelerators because they allow GPU capacity to be flexibly carved out and delivered even in virtualized or multi-tenant environments where physical devices aren’t directly assignable. Maintaining consistency with the API and request mechanisms of physical fractional GPUs ensures that workloads, scheduling, policies, and user expectations remain the same across both physical and virtual backends, enabling portability and avoiding fragmented, vendor-specific resource models.

## Graduation Criteria

**SHOULD**
- [x] Describe how users can test it for self-attestation with scripts, documentation, etc
- [x] Starting v1.37, new SHOULDs must include proposed automated tests in the automated tests section below

**MUST**
- [ ] Starting v1.37, new MUSTs must include automated tests that have been added to the AI conformance test suite
- [ ] Demonstrate at least two real-world usage of SHOULD before graduating to MUST
- [ ] Kubernetes core APIs must be GA

## Test Plan

### How We Might Test It

We can test this capability by deploying workloads that request physical fractional GPUs and vGPUs through the same DRA mechanism, verifying that the scheduler consistently allocates, isolates, and accounts for them using identical semantics.

### Automated Tests

The automated conformance test `TestVirtualizedAccelerators` was added in [#TBD](https://github.com/kubernetes-sigs/ai-conformance/pull/TBD). It is skipped when neither `-vgpu-device-class` nor `-vgpu-resource` is set, so platforms without virtualized accelerator support can opt out cleanly.

**Flags:**
- `-vgpu-device-class`: DRA DeviceClass for the virtualized accelerator (e.g. `vgpu.nvidia.com`). When set, the test requests a vGPU via DRA.
- `-vgpu-dra-driver`: DRA driver name for ResourceSlice lookups; defaults to `-vgpu-device-class` when unset.
- `-vgpu-resource`: Extended resource name for the virtualized accelerator (e.g. `nvidia.com/vgpu-1g.5gb`). Used when DRA is unavailable or unset.
- `-vgpu-device-pattern`: Shell glob matching vGPU device nodes inside a container (e.g. `/dev/nvidia-caps/nvidia-cap*`). When set, enables in-container device visibility verification.
- `-vgpu-schedule-timeout`: How long to wait for the vGPU pod to reach Running (default 2m).

**Subtests:**
1. `VirtualizedAcceleratorScheduled`: Schedules a pod requesting one virtualized accelerator via DRA or device plugin and verifies it reaches `Running`. An unschedulable pod fails with an `ENVIRONMENT ERROR` explaining which resource was unavailable.
2. `VirtualizedAcceleratorAccessible`: When `-vgpu-device-pattern` is set, polls the pod's logs to confirm at least one vGPU device node is visible inside the container. Skipped otherwise.
3. `APIConsistencyWithPhysicalAccelerators`: Checks that the vGPU uses the same allocation mechanism (DRA or device plugin) as physical accelerators on the cluster. A mismatch is logged as a `WARNING` rather than a failure because the KAR is SHOULD.

## Implementation History

2025-11-30: KAR created
2026-12-14: Automated conformance test `TestVirtualizedAccelerators` added

## Related KARs

<!--
List KARS that are related. This is in case of additional requirements that come up after a KAR has already graduated to “implemented”
-->