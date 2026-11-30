/*
SPDX-License-Identifier: Apache-2.0
Copyright 2026 Gluesys Co., Ltd.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package driver

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

// fakeCRs plays the operator: containers become Ready on the next Get.
type fakeCRs struct {
	mu         sync.Mutex
	pools      map[string]*PoolStatus
	containers map[string]ContainerSpec
	ready      map[string]bool
	destroyed  map[string]bool
	autoReady  bool
	failReason string
	snapshots  map[string]*SnapshotStatus
	// snapVolumes are the PV names VolumesOfSnapshot reports
	snapVolumes []string
	// autoSnap makes a snapshot taken on the first Get (the operator answering at once)
	autoSnap bool
	snapSeq  int
	// snapRefs: read-only volume -> snapshot key (RefSnapshotVolume)
	snapRefs map[string]string
	// limitReason, when set, is the SpaceLimit condition the operator reports
	// and holds the limit unapplied ("" = applied at once)
	limitReason string
	// pvcAnnotations: ns/name -> annotations (PVCAnnotations)
	pvcAnnotations map[string]map[string]string
}

func newFakeCRs() *fakeCRs {
	return &fakeCRs{pools: map[string]*PoolStatus{"kv": {Exists: true, UUID: "pool-uuid-1", Label: "kv", SystemRef: "daos", FreeBytes: 100 << 30}},
		containers: map[string]ContainerSpec{}, ready: map[string]bool{}, destroyed: map[string]bool{}, autoReady: true,
		snapshots: map[string]*SnapshotStatus{}, snapRefs: map[string]string{}, pvcAnnotations: map[string]map[string]string{}}
}

func key(ns, name string) string { return ns + "/" + name }

func (f *fakeCRs) CreateContainer(_ context.Context, s ContainerSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.containers[key(s.Namespace, s.Name)]; !ok {
		f.containers[key(s.Namespace, s.Name)] = s
	}
	return nil
}

func (f *fakeCRs) GetContainer(_ context.Context, ns, name string) (*ContainerStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.containers[key(ns, name)]; !ok {
		return &ContainerStatus{}, nil
	}
	if f.failReason != "" {
		return &ContainerStatus{Exists: true, Reason: f.failReason, Message: "simulated"}, nil
	}
	if f.autoReady {
		f.ready[key(ns, name)] = true
	}
	if !f.ready[key(ns, name)] {
		return &ContainerStatus{Exists: true, Reason: "CreateInProgress", Message: "daos cont create is running", CapacityBytes: f.containers[key(ns, name)].CapacityBytes}, nil
	}
	s := f.containers[key(ns, name)]
	applied := s.SpaceLimitBytes
	if f.limitReason != "" {
		applied = -1
	}
	return &ContainerStatus{Exists: true, Ready: true, UUID: "cont-uuid-" + name, PoolUUID: "pool-uuid-1", Reason: "Ready", CapacityBytes: s.CapacityBytes,
		PoolRef: s.PoolRef, Label: s.Label, SpaceLimitBytes: s.SpaceLimitBytes, AppliedSpaceLimit: applied, SpaceLimitReason: f.limitReason, SpaceLimitMessage: "simulated"}, nil
}

// CreateSnapshot records the CR; the operator side (taking it) is simulated by
// takeSnapshot.
func (f *fakeCRs) CreateSnapshot(_ context.Context, ns, name, containerRef string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.snapshots[key(ns, name)]; !ok {
		f.snapshots[key(ns, name)] = &SnapshotStatus{Exists: true, ContainerRef: containerRef, Reason: "Creating", CreationTime: time.Unix(1700000000, 0)}
	}
	return nil
}

func (f *fakeCRs) takeSnapshot(ns, name, epoch string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.snapshots[key(ns, name)]
	s.Ready, s.Epoch, s.Reason = true, epoch, "Ready"
	s.ContainerUUID, s.PoolUUID = "cont-uuid-"+s.ContainerRef, "pool-uuid-1"
}

func (f *fakeCRs) GetSnapshot(_ context.Context, ns, name string) (*SnapshotStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.snapshots[key(ns, name)]; ok {
		if f.autoSnap && !s.Ready {
			f.snapSeq++
			s.Ready, s.Epoch, s.Reason = true, fmt.Sprint(1000+f.snapSeq), "Ready"
			s.ContainerUUID, s.PoolUUID = "cont-uuid-"+s.ContainerRef, "pool-uuid-1"
		}
		c := *s
		c.Volumes = nil
		for vol, k := range f.snapRefs {
			if k == key(ns, name) {
				c.Volumes = append(c.Volumes, vol)
			}
		}
		return &c, nil
	}
	return &SnapshotStatus{}, nil
}

func (f *fakeCRs) DeleteSnapshot(_ context.Context, ns, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range f.snapRefs {
		if k == key(ns, name) {
			return ErrSnapshotInUse
		}
	}
	delete(f.snapshots, key(ns, name))
	return nil
}

func (f *fakeCRs) VolumesOfSnapshot(_ context.Context, _, _, _ string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapVolumes, nil
}

func (f *fakeCRs) ExpandContainer(_ context.Context, ns, name string, bytes int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.containers[key(ns, name)]
	if !ok {
		return false, nil
	}
	s.CapacityBytes = max(s.CapacityBytes, bytes)
	if s.SpaceLimitBytes > 0 {
		s.SpaceLimitBytes = max(s.SpaceLimitBytes, bytes)
	}
	f.containers[key(ns, name)] = s
	return true, nil
}

func (f *fakeCRs) RefSnapshotVolume(_ context.Context, ns, name, vol string, add bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !add {
		if f.snapRefs[vol] == key(ns, name) {
			delete(f.snapRefs, vol)
		}
		return nil
	}
	if _, ok := f.snapshots[key(ns, name)]; !ok {
		return fmt.Errorf("snapshot %s/%s not found", ns, name)
	}
	f.snapRefs[vol] = key(ns, name)
	return nil
}

func (f *fakeCRs) SnapshotOfVolume(_ context.Context, vol string) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k, ok := f.snapRefs[vol]
	if !ok {
		return "", "", nil
	}
	i := strings.IndexByte(k, '/')
	return k[:i], k[i+1:], nil
}

func (f *fakeCRs) PVCAnnotations(_ context.Context, ns, name string) (map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.pvcAnnotations[key(ns, name)]
	if !ok {
		return nil, fmt.Errorf("persistentvolumeclaims %q not found", name)
	}
	return a, nil
}

func (f *fakeCRs) DeleteContainer(_ context.Context, ns, name string, destroy bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.containers, key(ns, name))
	f.destroyed[key(ns, name)] = destroy
	return nil
}

func (f *fakeCRs) GetPool(_ context.Context, name string) (*PoolStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p, ok := f.pools[name]; ok {
		return p, nil
	}
	return &PoolStatus{}, nil
}

// fakeMounts records bind mounts; fakeFuse records dfuse processes.
type fakeMounts struct {
	mu     sync.Mutex
	mounts map[string]string   // target -> source
	opts   map[string][]string // target -> mount options
	calls  []string            // "source -> target opts", in order
}

func newFakeMounts() *fakeMounts {
	return &fakeMounts{mounts: map[string]string{}, opts: map[string][]string{}}
}

func (m *fakeMounts) Mount(source, target, _ string, options []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mounts[target] = source
	m.opts[target] = options
	m.calls = append(m.calls, source+" -> "+target+" "+strings.Join(options, ","))
	return nil
}

func (m *fakeMounts) Unmount(target string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.mounts[target]; !ok {
		return fmt.Errorf("%s not mounted", target)
	}
	delete(m.mounts, target)
	return nil
}

func (m *fakeMounts) IsLikelyNotMountPoint(file string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.mounts[file]
	return !ok, nil
}

type fakeFuse struct {
	mu      sync.Mutex
	running map[string]FuseSource // mountpoint -> source
	starts  int
	fail    bool
	// failTimes makes the next N Start calls fail (an agent that is not answering yet)
	failTimes int
}

func newFakeFuse() *fakeFuse { return &fakeFuse{running: map[string]FuseSource{}} }

func (f *fakeFuse) Start(_ context.Context, src FuseSource, mountpoint string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail {
		return fmt.Errorf("dfuse: DER_NONEXIST")
	}
	if f.failTimes > 0 {
		f.failTimes--
		return fmt.Errorf("dfuse did not mount %s within 30s", mountpoint)
	}
	if _, ok := f.running[mountpoint]; ok {
		return nil // Start is idempotent: a live mount is left alone
	}
	f.starts++
	f.running[mountpoint] = src
	return nil
}

func (f *fakeFuse) Stop(_ context.Context, mountpoint string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.running, mountpoint)
	return nil
}

func (f *fakeFuse) Running(mountpoint string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.running[mountpoint]
	return ok
}
