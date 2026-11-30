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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

// Volume health and repair when a volume's dfuse dies (ADR-csi-002 §4).
//
// A pod's target path is a bind of the staged dfuse mount. When that dfuse
// dies, the bind is a dead FUSE mount (ENOTCONN) even after a new dfuse is
// mounted at the staging path: binds do not follow. The plugin then
//   - reports the volume INACCESSIBLE from NodeGetVolumeHealth (CSI 1.13, alpha),
//   - leaves an Event on the mount pod, and
//   - with StorageClass remountOnRecover "true", binds the new mount into every
//     target again. A container whose volumeMount has mountPropagation
//     HostToContainer sees the path come back; files it held open do not.
//
// It never deletes application pods: whether to kill the workload is the
// user's or the scheduler's call.

const (
	// ParamRemountOnRecover "true" makes the node plugin bind a recovered dfuse
	// mount again into the pods using the volume.
	ParamRemountOnRecover = "remountOnRecover"
	ctxRemount            = "remountOnRecover"
	// default time between repair passes
	defaultRepairInterval = 10 * time.Second
)

// volumeEventer is the part of PodRunner that leaves Events about a volume.
type volumeEventer interface {
	VolumeEvent(ctx context.Context, mountpoint, reason, message string, warning bool)
}

func (d *Driver) lockVolume(id string) {
	d.volMu.Lock()
	if d.volLocks == nil {
		d.volLocks = map[string]*sync.Mutex{}
	}
	l, ok := d.volLocks[id]
	if !ok {
		l = &sync.Mutex{}
		d.volLocks[id] = l
	}
	d.volMu.Unlock()
	l.Lock()
}

func (d *Driver) unlockVolume(id string) {
	d.volMu.Lock()
	l := d.volLocks[id]
	d.volMu.Unlock()
	l.Unlock()
}

// recordTarget adds (publish) or removes (unpublish) a target in the volume's
// state. The caller holds the volume lock. A volume without state is not staged
// here (an unpublish after unstage): nothing to record.
func (d *Driver) recordTarget(id, target string, readonly, add bool) error {
	s, err := d.loadState(id)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if add {
		if ro, ok := s.Targets[target]; ok && ro == readonly {
			return nil
		}
		if s.Targets == nil {
			s.Targets = map[string]bool{}
		}
		s.Targets[target] = readonly
	} else {
		if _, ok := s.Targets[target]; !ok {
			return nil
		}
		delete(s.Targets, target)
	}
	return d.saveState(*s)
}

// NodeGetVolumeHealth reports a volume INACCESSIBLE on this node when its
// dfuse is gone: at the publish path asked about, or, without one, at the
// staged mount or any target it is published to.
func (d *Driver) NodeGetVolumeHealth(_ context.Context, req *csi.NodeGetVolumeHealthRequest) (*csi.NodeGetVolumeHealthResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is required")
	}
	s, serr := d.loadState(id)
	var paths []string
	if p := req.GetVolumePublishPath(); p != "" {
		if _, err := d.stat(p); os.IsNotExist(err) {
			return nil, status.Errorf(codes.NotFound, "volume path %s does not exist on node %s", p, d.cfg.NodeID)
		}
		paths = append(paths, p)
	} else {
		if serr != nil {
			return nil, status.Errorf(codes.NotFound, "volume %s is not staged on node %s", id, d.cfg.NodeID)
		}
		paths = append(paths, s.Mount)
		for t := range s.Targets {
			paths = append(paths, t)
		}
	}
	vh := &csi.VolumeHealth{VolumeId: id}
	for _, p := range paths {
		_, err := d.stat(p)
		if err == nil || os.IsNotExist(err) {
			continue
		}
		msg := fmt.Sprintf("%s does not answer (%v): its dfuse ended. ", p, err)
		if serr == nil && s.Remount {
			msg += "remountOnRecover is on: the plugin binds the mount again once dfuse is back; files held open stay lost"
		} else {
			msg += "Recreate the pod to use the volume again (or set StorageClass remountOnRecover)"
		}
		vh.HealthStatuses = append(vh.HealthStatuses, &csi.VolumeHealth_VolumeHealthEntry{
			Status: csi.VolumeHealthErrorType_INACCESSIBLE, Reason: "MountLost", Message: msg})
		break // one entry per (status, reason)
	}
	return &csi.NodeGetVolumeHealthResponse{VolumeHealth: vh}, nil
}

func (d *Driver) event(ctx context.Context, mountpoint, reason, message string, warning bool) {
	if warning {
		klog.InfoS("volume problem", "reason", reason, "mountpoint", mountpoint, "message", message)
	} else {
		klog.InfoS("volume event", "reason", reason, "mountpoint", mountpoint, "message", message)
	}
	if ev, ok := d.cfg.Fuse.(volumeEventer); ok {
		ev.VolumeEvent(ctx, mountpoint, reason, message, warning)
	}
}

// repairLoop checks the published targets until ctx ends.
func (d *Driver) repairLoop(ctx context.Context) {
	interval := d.repairInterval
	if interval <= 0 {
		interval = defaultRepairInterval
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
		d.repairOnce(ctx)
	}
}

func (d *Driver) repairOnce(ctx context.Context) {
	entries, err := os.ReadDir(filepath.Join(d.cfg.StagingDir, "state"))
	if err != nil {
		return
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		// the file name is the path form of the id; the id itself is in the state
		s, err := d.loadState(strings.TrimSuffix(e.Name(), ".json"))
		if err != nil || len(s.Targets) == 0 {
			continue
		}
		d.repairVolume(ctx, s.VolumeID)
	}
}

// repairVolume looks at one volume's targets under its lock, so it never races
// a publish, unpublish or unstage of the same volume.
func (d *Driver) repairVolume(ctx context.Context, id string) {
	d.lockVolume(id)
	defer d.unlockVolume(id)
	s, err := d.loadState(id)
	if err != nil {
		return // unstaged meanwhile
	}
	var dead []string
	gone := false
	for t := range s.Targets {
		_, err := d.stat(t)
		switch {
		case err == nil:
			d.setReported(t, false)
		case os.IsNotExist(err):
			// the pod went away and its unpublish did not reach us: forget it,
			// and never make the directory again
			delete(s.Targets, t)
			d.setReported(t, false)
			gone = true
		case errors.Is(err, syscall.ENOTCONN):
			dead = append(dead, t)
		default:
			klog.InfoS("cannot check volume target", "volume", id, "target", t, "err", err)
		}
	}
	if gone {
		if err := d.saveState(*s); err != nil {
			klog.ErrorS(err, "save volume state", "volume", id)
		}
	}
	if len(dead) == 0 {
		return
	}
	if !s.Remount {
		for _, t := range dead {
			if d.setReported(t, true) {
				d.event(ctx, s.Mount, "MountLost", fmt.Sprintf("volume %s: dfuse ended under %s. remountOnRecover is off: recreate the pod to use the volume again", id, t), true)
			}
		}
		return
	}
	// the staged mount first: in pod mode the mount pod restarts dfuse by itself
	// and Start waits for it; in process mode Start runs a new one
	if !d.cfg.Fuse.Running(s.Mount) {
		if err := d.cfg.Fuse.Start(ctx, s.source(), s.Mount); err != nil {
			if d.setReported(s.Mount, true) {
				d.event(ctx, s.Mount, "MountLost", fmt.Sprintf("volume %s: dfuse ended and has not come back yet: %v", id, err), true)
			}
			return
		}
		d.setReported(s.Mount, false)
	}
	for _, t := range dead {
		if err := d.bindOver(s.Mount, t, s.Targets[t]); err != nil {
			if d.setReported(t, true) {
				d.event(ctx, s.Mount, "RemountFailed", fmt.Sprintf("volume %s: cannot bind the recovered mount into %s: %v", id, t, err), true)
			}
			continue
		}
		d.setReported(t, false)
		d.event(ctx, s.Mount, "Remounted", fmt.Sprintf("volume %s: dfuse is back and bound again into %s; containers see it with mountPropagation HostToContainer, files held open before stay lost", id, t), false)
	}
}

// bindOver binds src on top of the dead mount at dst instead of replacing it.
// A container sees its volume through a slave copy of the target mount
// (mountPropagation HostToContainer): a mount made on top of the target
// propagates into that copy, but unmounting the target and binding a new one
// does not -- the container keeps the dead mount (lane B, 2026-11-30). The
// dead layer stays under the new one; unbind takes all layers off.
func (d *Driver) bindOver(src, dst string, readonly bool) error {
	opts := []string{"bind"}
	if readonly {
		opts = append(opts, "ro")
	}
	return d.cfg.Mounter.Mount(src, dst, "", opts)
}

// setReported records whether a problem at path was reported, and returns true
// when that changed: one Event per problem, not one per pass.
func (d *Driver) setReported(path string, on bool) bool {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	if d.reported == nil {
		d.reported = map[string]bool{}
	}
	if d.reported[path] == on {
		return false
	}
	if on {
		d.reported[path] = true
	} else {
		delete(d.reported, path)
	}
	return true
}
