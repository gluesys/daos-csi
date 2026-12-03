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
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"k8s.io/klog/v2"
	"k8s.io/mount-utils"
)

// Mounter is the subset of k8s.io/mount-utils the node plugin uses.
type Mounter interface {
	Mount(source, target, fstype string, options []string) error
	Unmount(target string) error
	IsLikelyNotMountPoint(file string) (bool, error)
}

// FuseSource is what one dfuse mounts: a container, or one snapshot of it.
type FuseSource struct {
	Pool, Container string
	// SnapEpoch, when set, mounts that snapshot of the container instead of the
	// container itself (dfuse --snap-epoch). dfuse mounts snapshots read-only.
	SnapEpoch string
}

func (s FuseSource) String() string {
	if s.SnapEpoch != "" {
		return s.Pool + "/" + s.Container + "@" + s.SnapEpoch
	}
	return s.Pool + "/" + s.Container
}

// FuseRunner starts and stops dfuse for one volume.
type FuseRunner interface {
	// Start runs dfuse for src at mountpoint and returns once the mount is
	// visible (or fails).
	Start(ctx context.Context, src FuseSource, mountpoint string) error
	// Stop unmounts mountpoint and ends the dfuse process.
	Stop(ctx context.Context, mountpoint string) error
	// Running reports whether this process owns a dfuse for mountpoint.
	Running(mountpoint string) bool
}

// DfuseRunner runs the real dfuse binary in the foreground, one process per
// volume, as children of the node plugin. The mount lives as long as the
// process; recoverMounts re-creates them after a plugin restart.
type DfuseRunner struct {
	Bin    string   // dfuse
	Umount string   // fusermount3
	Args   []string // extra dfuse flags (e.g. --disable-caching)
	// Env is added to dfuse's environment (FabricAddr.Env: the pinned client address).
	Env     []string
	Mounter Mounter
	Timeout time.Duration // how long to wait for the mount; 0 means 30s

	mu    sync.Mutex
	procs map[string]*exec.Cmd
	// one Start/Stop at a time per mountpoint: startup recovery and a
	// NodeStage for the same volume must not both spawn a dfuse
	locks map[string]*sync.Mutex
}

func (r *DfuseRunner) lockFor(mountpoint string) *sync.Mutex {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.locks == nil {
		r.locks = map[string]*sync.Mutex{}
	}
	l, ok := r.locks[mountpoint]
	if !ok {
		l = &sync.Mutex{}
		r.locks[mountpoint] = l
	}
	return l
}

func NewDfuseRunner(m Mounter, extra ...string) *DfuseRunner {
	return &DfuseRunner{Bin: "dfuse", Umount: "fusermount3", Args: extra, Mounter: m, procs: map[string]*exec.Cmd{}}
}

func (r *DfuseRunner) Start(ctx context.Context, src FuseSource, mountpoint string) error {
	l := r.lockFor(mountpoint)
	l.Lock()
	defer l.Unlock()
	// A tracked process is not proof of a mount: a previous Start may have timed
	// out and killed dfuse, and its entry lives until the reaper goroutine runs.
	// Only a process *and* a live mount means there is nothing to do.
	r.mu.Lock()
	_, tracked := r.procs[mountpoint]
	r.mu.Unlock()
	if tracked {
		if notMnt, err := r.Mounter.IsLikelyNotMountPoint(mountpoint); err == nil && !notMnt {
			return nil
		}
	}
	// A stale FUSE mount from a previous plugin instance answers ENOTCONN, and
	// MkdirAll on such a path fails with "file exists", so clear it first.
	if notMnt, err := r.Mounter.IsLikelyNotMountPoint(mountpoint); err != nil || !notMnt {
		_ = exec.Command(r.Umount, "-uz", mountpoint).Run()
	}
	if err := os.MkdirAll(mountpoint, 0o755); err != nil {
		return err
	}
	args := []string{"--pool", src.Pool, "--container", src.Container, "--mountpoint", mountpoint, "--foreground"}
	if src.SnapEpoch != "" {
		args = append(args, "--snap-epoch", src.SnapEpoch)
	}
	args = append(args, r.Args...)
	cmd := exec.Command(r.Bin, args...)
	if len(r.Env) > 0 {
		cmd.Env = append(os.Environ(), r.Env...)
	}
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start dfuse: %w", err)
	}
	r.mu.Lock()
	r.procs[mountpoint] = cmd
	r.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		r.mu.Lock()
		delete(r.procs, mountpoint)
		r.mu.Unlock()
		klog.InfoS("dfuse exited", "mountpoint", mountpoint, "err", err)
		done <- err
	}()
	// wait until the kernel shows a mount there
	wait := r.Timeout
	if wait <= 0 {
		wait = 30 * time.Second
	}
	deadline := time.Now().Add(wait)
	for {
		notMnt, err := r.Mounter.IsLikelyNotMountPoint(mountpoint)
		if err == nil && !notMnt {
			return nil
		}
		select {
		case err := <-done:
			return fmt.Errorf("dfuse exited before mounting %s: %v", mountpoint, err)
		case <-ctx.Done():
			r.kill(mountpoint, cmd)
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			r.kill(mountpoint, cmd)
			return fmt.Errorf("dfuse did not mount %s within %s", mountpoint, wait)
		}
	}
}

// kill ends a dfuse that never mounted and drops it from procs immediately: the
// reaper goroutine does that too, but a retry arriving before it runs would find
// the entry and take the mount for granted.
func (r *DfuseRunner) kill(mountpoint string, cmd *exec.Cmd) {
	_ = cmd.Process.Kill()
	r.mu.Lock()
	if r.procs[mountpoint] == cmd {
		delete(r.procs, mountpoint)
	}
	r.mu.Unlock()
}

func (r *DfuseRunner) Stop(_ context.Context, mountpoint string) error {
	l := r.lockFor(mountpoint)
	l.Lock()
	defer l.Unlock()
	// the path can be gone already (a previous unstage, or somebody cleaned up by
	// hand); then there is nothing to unmount and reporting failure would make
	// kubelet retry forever
	if _, err := os.Stat(mountpoint); os.IsNotExist(err) {
		r.mu.Lock()
		delete(r.procs, mountpoint)
		r.mu.Unlock()
		return nil
	}
	out, err := exec.Command(r.Umount, "-u", mountpoint).CombinedOutput()
	if err != nil {
		notMnt, e := r.Mounter.IsLikelyNotMountPoint(mountpoint)
		switch {
		case e == nil && notMnt, os.IsNotExist(e):
			// already unmounted, or the directory went away under us
		default:
			return fmt.Errorf("%s -u %s: %v: %s", r.Umount, mountpoint, err, strings.TrimSpace(string(out)))
		}
	}
	r.mu.Lock()
	cmd := r.procs[mountpoint]
	r.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		// dfuse exits by itself after the unmount; give it a moment, then insist
		for i := 0; i < 50 && r.Running(mountpoint); i++ {
			time.Sleep(100 * time.Millisecond)
		}
		if r.Running(mountpoint) {
			_ = cmd.Process.Kill()
		}
	}
	return nil
}

func (r *DfuseRunner) Running(mountpoint string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.procs[mountpoint]
	return ok
}

// SystemMounter adapts mount-utils.
type SystemMounter struct{ mount.Interface }

func NewSystemMounter() *SystemMounter { return &SystemMounter{Interface: mount.New("")} }

func (m *SystemMounter) Mount(source, target, fstype string, options []string) error {
	return m.Interface.Mount(source, target, fstype, options)
}

// Unmount tries a normal unmount and falls back to a lazy one: a dead FUSE
// mount (daemon gone) can refuse a plain umount while something still holds
// it, and lazy detach is what an operator would do by hand.
func (m *SystemMounter) Unmount(target string) error {
	err := m.Interface.Unmount(target)
	if err == nil {
		return nil
	}
	if out, lerr := exec.Command("umount", "-l", target).CombinedOutput(); lerr == nil {
		klog.InfoS("lazy unmount", "target", target)
		return nil
	} else {
		return fmt.Errorf("%v; umount -l: %v: %s", err, lerr, strings.TrimSpace(string(out)))
	}
}
