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
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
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

// statTimeout bounds one stat of a mount. A dfuse that is alive but stuck -- its
// pool lost the quorum of its pool service, or its fabric connection broke while
// the link was down -- does not end, so its mount never answers ENOTCONN: a stat
// of it blocks until dfuse answers, which may be never (a GPU test bed, 2026-12-17: every
// dfuse on the cluster stuck for 6 h). Unbounded, that stat held the volume lock
// and the repair pass that waits for every volume, so one stuck mount stopped
// the repair of all of them.
var statTimeout = 10 * time.Second

// errMountHung is what a bounded stat returns when the mount did not answer in time.
var errMountHung = errors.New("the mount does not answer: its dfuse is stuck")

// boundedStat returns stat bounded by timeout. A stat that ran out cannot be
// cancelled (it waits in the kernel for dfuse), so one path has at most one stat
// in flight: callers that come while it runs share its answer, waiting for it no
// longer than timeout from when it started, and once it is older than that they
// fail at once. The node plugin and the mount pod runner share one (sharedStat),
// so a publish and the repair do not each start their own.
func boundedStat(stat func(string) (os.FileInfo, error), timeout time.Duration) func(string) (os.FileInfo, error) {
	type flight struct {
		start time.Time
		done  chan struct{}
		fi    os.FileInfo
		err   error
	}
	var mu sync.Mutex
	inflight := map[string]*flight{}
	return func(path string) (os.FileInfo, error) {
		mu.Lock()
		f := inflight[path]
		if f == nil {
			f = &flight{start: time.Now(), done: make(chan struct{})}
			inflight[path] = f
			go func() {
				f.fi, f.err = stat(path)
				mu.Lock()
				delete(inflight, path)
				mu.Unlock()
				close(f.done)
			}()
		}
		mu.Unlock()
		left := timeout - time.Since(f.start)
		if left > 0 {
			select {
			case <-f.done:
				return f.fi, f.err
			case <-time.After(left):
			}
		} else {
			select {
			case <-f.done:
				return f.fi, f.err
			default:
			}
		}
		return nil, &os.PathError{Op: "stat", Path: path, Err: errMountHung}
	}
}

// sharedStat is os.Stat bounded by statTimeout, shared by the Driver and PodRunner.
var sharedStat = boundedStat(os.Stat, statTimeout)

// volumeEventer is the part of PodRunner that leaves Events about a volume.
type volumeEventer interface {
	VolumeEvent(ctx context.Context, mountpoint, reason, message string, warning bool) error
}

// hungRestarter is the part of PodRunner that says whether a mount pod restarts a
// stuck dfuse by itself.
type hungRestarter interface {
	HungRestartOf(ctx context.Context, mountpoint string) (time.Duration, error)
}

// hungAdvice says what happens to a stuck dfuse at mnt: the mount pod restarts it,
// or a human has to.
func (d *Driver) hungAdvice(ctx context.Context, mnt string) string {
	hr, ok := d.cfg.Fuse.(hungRestarter)
	if !ok {
		return "Restart the node plugin to start a new dfuse"
	}
	after, err := hr.HungRestartOf(ctx, mnt)
	switch {
	case err != nil:
		return fmt.Sprintf("Could not read the mount pod (%v); if it has no hung restart, end its dfuse (kubectl exec <mount pod> -- pkill -KILL dfuse) and the pod starts a new one", err)
	case after > 0:
		return fmt.Sprintf("The mount pod kills a dfuse stuck for %s and starts a new one", after)
	default:
		return "This mount pod does not restart a stuck dfuse (made before --mount-hung-restart, or it is 0): end its dfuse " +
			"(kubectl exec <mount pod> -- pkill -KILL dfuse) and the pod starts a new one"
	}
}

// mountRecoverer is the part of PodRunner the repair uses instead of Start: it
// waits for the mount pod to bring dfuse back, but never creates or replaces a
// mount pod. One that is gone was deleted on purpose (a drain, an operator),
// and making it again would put a mount back on a node being emptied.
type mountRecoverer interface {
	Recover(ctx context.Context, src FuseSource, mountpoint string) error
}

// hungKey marks the reported-once key of a stuck mount apart from a dead one.
const hungKey = "#hung"

// maxRepairs bounds how many volumes are repaired at once: one volume waiting
// for its dfuse must not hold up the others.
const maxRepairs = 4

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
	if isAgentSocketVolume(id) {
		return d.agentSocketHealth(id), nil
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
		if errors.Is(err, errMountHung) {
			vh.HealthStatuses = append(vh.HealthStatuses, &csi.VolumeHealth_VolumeHealthEntry{
				Status: csi.VolumeHealthErrorType_INACCESSIBLE, Reason: "MountHung",
				Message: fmt.Sprintf("%s does not answer within %s: its dfuse is running but stuck (DAOS unreachable, or its fabric connection broke). "+
					"A mount pod made with --mount-hung-restart kills such a dfuse after that time and starts a new one", p, statTimeout)})
			break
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

// event logs and records a volume event; false when the Event could not be
// written, so the caller reports the problem again on the next pass.
func (d *Driver) event(ctx context.Context, mountpoint, reason, message string, warning bool) bool {
	if warning {
		klog.InfoS("volume problem", "reason", reason, "mountpoint", mountpoint, "message", message)
	} else {
		klog.InfoS("volume event", "reason", reason, "mountpoint", mountpoint, "message", message)
	}
	if ev, ok := d.cfg.Fuse.(volumeEventer); ok {
		if err := ev.VolumeEvent(ctx, mountpoint, reason, message, warning); err != nil {
			klog.InfoS("cannot record event; trying again on the next pass", "reason", reason, "mountpoint", mountpoint, "err", err)
			return false
		}
	}
	return true
}

// report sends a problem's event once: again only after it was cleared, or
// when sending it failed.
func (d *Driver) report(ctx context.Context, key, mountpoint, reason, message string) {
	if d.setReported(key, true) && !d.event(ctx, mountpoint, reason, message, true) {
		d.setReported(key, false)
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
	var wg sync.WaitGroup
	sem := make(chan struct{}, maxRepairs)
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		// the file name is the path form of the id; the id itself is in the state
		s, err := d.loadState(strings.TrimSuffix(e.Name(), ".json"))
		if err != nil || len(s.Targets) == 0 || !d.startRepair(s.VolumeID) {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(id string) {
			defer func() { <-sem; d.endRepair(id); wg.Done() }()
			d.repairVolume(ctx, id)
		}(s.VolumeID)
	}
	wg.Wait()
}

// startRepair marks a volume as being repaired; false when it already is.
func (d *Driver) startRepair(id string) bool {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	if d.repairing == nil {
		d.repairing = map[string]bool{}
	}
	if d.repairing[id] {
		return false
	}
	d.repairing[id] = true
	return true
}

func (d *Driver) endRepair(id string) {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	delete(d.repairing, id)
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
	// what happens to a stuck dfuse is a property of the volume's mount pod: ask once
	// per pass (an API call, under the volume lock), and only when a report is due
	advice := ""
	hungAdvice := func() string {
		if advice == "" {
			advice = d.hungAdvice(ctx, s.Mount)
		}
		return advice
	}
	for t := range s.Targets {
		_, err := d.stat(t)
		switch {
		case err == nil:
			d.setReported(t, false)
			d.setReported(t+hungKey, false)
		case os.IsNotExist(err):
			// the pod went away and its unpublish did not reach us: forget it,
			// and never make the directory again
			delete(s.Targets, t)
			d.setReported(t, false)
			gone = true
		case errors.Is(err, syscall.ENOTCONN):
			d.setReported(t+hungKey, false)
			dead = append(dead, t)
		case errors.Is(err, errMountHung):
			if d.setReported(t+hungKey, true) {
				msg := fmt.Sprintf("volume %s: %s does not answer within %s; its dfuse is running but stuck "+
					"(DAOS unreachable, or its fabric connection broke). %s; with remountOnRecover the new mount is then bound again here",
					id, t, statTimeout, hungAdvice())
				if !d.event(ctx, s.Mount, "MountHung", msg, true) {
					d.setReported(t+hungKey, false)
				}
			}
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
			d.report(ctx, t, s.Mount, "MountLost", fmt.Sprintf("volume %s: dfuse ended under %s. remountOnRecover is off: recreate the pod to use the volume again", id, t))
		}
		return
	}
	// A mount made on top of a target propagates onto every member of the
	// target's peer group, into the slave groups below it, and into their
	// containers, live members included (dfuse may die between our stats).
	// So a remount at a group is refused when anything it reaches holds a
	// target of the other mode: a writable layer would reach read-only pods.
	// Propagation unknown: the whole volume is one group.
	prop := d.propagation(s.Targets)
	type group struct {
		node string
		dead []string
	}
	byNode := map[string]*group{}
	var todo []*group
	for _, t := range dead {
		n := prop.node[t]
		g := byNode[n]
		if g == nil {
			g = &group{node: n}
			byNode[n] = g
			todo = append(todo, g)
		}
		g.dead = append(g.dead, t)
	}
	type plan struct {
		dead  []string
		ro    bool
		reach int
	}
	var ok []plan
	for _, g := range todo {
		ro := s.Targets[g.dead[0]]
		reach := prop.reach(g.node)
		mixed := false
		for t, tro := range s.Targets {
			if reach[prop.node[t]] && tro != ro {
				mixed = true
				break
			}
		}
		if !mixed {
			ok = append(ok, plan{g.dead, ro, len(reach)})
			continue
		}
		for _, t := range g.dead {
			d.report(ctx, t, s.Mount, "RemountRefused", fmt.Sprintf("volume %s: dfuse ended under %s. Read-only and writable pods share this mount on the node, and one remount reaches them all: recreate the pods", id, t))
		}
	}
	if len(ok) == 0 {
		return
	}
	// a master reaches more than any slave below it: masters first, so one
	// bind there brings its slaves back and they need none of their own
	sort.SliceStable(ok, func(i, j int) bool { return ok[i].reach > ok[j].reach })
	// the staged mount first: in pod mode the mount pod restarts dfuse by itself
	// and Recover waits for it; in process mode Start runs a new one
	if !d.cfg.Fuse.Running(s.Mount) {
		start := d.cfg.Fuse.Start
		if r, ok := d.cfg.Fuse.(mountRecoverer); ok {
			start = r.Recover
		}
		if err := start(ctx, s.source(), s.Mount); err != nil {
			d.report(ctx, s.Mount, s.Mount, "MountLost", fmt.Sprintf("volume %s: dfuse ended and has not come back: %v", id, err))
			return
		}
		d.setReported(s.Mount, false)
	}
	for _, p := range ok {
		// a group above may have brought these back already
		var still []string
		for _, t := range p.dead {
			if _, err := d.stat(t); err != nil {
				still = append(still, t)
				continue
			}
			d.setReported(t, false)
			d.event(ctx, s.Mount, "Remounted", fmt.Sprintf("volume %s: dfuse is back and bound again into %s; containers see it with mountPropagation HostToContainer, files held open before stay lost", id, t), false)
		}
		d.remountGroup(ctx, id, s.Mount, still, p.ro)
	}
}

// remountGroup mounts on one dead target of a peer group; propagation brings
// it to the others. A target still dead after that gets its own mount.
func (d *Driver) remountGroup(ctx context.Context, id, mnt string, dead []string, ro bool) {
	for len(dead) > 0 {
		t := dead[0]
		if err := d.bindOver(mnt, t, ro); err != nil {
			for _, t := range dead {
				d.report(ctx, t, mnt, "RemountFailed", fmt.Sprintf("volume %s: cannot bind the recovered mount into %s: %v", id, t, err))
			}
			return
		}
		var still []string
		for _, t := range dead {
			if _, err := d.stat(t); err != nil {
				still = append(still, t)
				continue
			}
			d.setReported(t, false)
			d.event(ctx, mnt, "Remounted", fmt.Sprintf("volume %s: dfuse is back and bound again into %s; containers see it with mountPropagation HostToContainer, files held open before stay lost", id, t), false)
		}
		if len(still) == len(dead) {
			// the mount did not take where it was made: do not stack more
			for _, t := range still {
				d.report(ctx, t, mnt, "RemountFailed", fmt.Sprintf("volume %s: bound the recovered mount into %s but it still does not answer", id, t))
			}
			return
		}
		dead = still
	}
}

// mountPropagation is what mountinfo(5) tells about where a mount made on a
// target goes: node names each target's peer group ("shared:N"; a target that
// is only a slave is a node of its own), and down links a peer group to the
// groups and slave-only mounts that receive from it ("master:N").
type mountPropagation struct {
	node map[string]string
	down map[string][]string
}

// reach is every node a mount made at n arrives at: n and, transitively,
// everything below it. Propagation never goes from a slave up to its master.
func (p mountPropagation) reach(n string) map[string]bool {
	seen := map[string]bool{n: true}
	stack := []string{n}
	for len(stack) > 0 {
		x := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, y := range p.down[x] {
			if !seen[y] {
				seen[y] = true
				stack = append(stack, y)
			}
		}
	}
	return seen
}

// propagation reads mountinfo for the topmost mount at each target and every
// master/slave link, through any mount. When mountinfo cannot be read, a
// target is not in it or has neither field (this namespace may not see its
// propagation), every target is put in one node: nothing is known, so
// anything may reach anything.
func (d *Driver) propagation(targets map[string]bool) mountPropagation {
	all := func() mountPropagation {
		p := mountPropagation{node: map[string]string{}}
		for t := range targets {
			p.node[t] = "volume"
		}
		return p
	}
	f, err := os.Open(d.mountinfo)
	if err != nil {
		return all()
	}
	defer f.Close()
	p := mountPropagation{node: map[string]string{}, down: map[string][]string{}}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 7 {
			continue
		}
		mp := strings.ReplaceAll(fields[4], `\040`, " ")
		shared, master := "", ""
		for _, o := range fields[6:] {
			if o == "-" {
				break
			}
			if n, ok := strings.CutPrefix(o, "shared:"); ok {
				shared = "shared:" + n
			} else if n, ok := strings.CutPrefix(o, "master:"); ok {
				master = "shared:" + n
			}
		}
		self := shared
		if self == "" && master != "" {
			self = "slave:" + mp
		}
		if master != "" {
			p.down[master] = append(p.down[master], self)
		}
		if _, ok := targets[mp]; ok {
			p.node[mp] = self // later lines are mounted on top of earlier ones
		}
	}
	if sc.Err() != nil || len(p.node) != len(targets) {
		return all()
	}
	for _, n := range p.node {
		if n == "" {
			return all()
		}
	}
	return p
}

// bindOver binds src on top of the dead mount at dst instead of replacing it.
// A container sees its volume through a slave copy of the target mount
// (mountPropagation HostToContainer): a mount made on top of the target
// propagates into that copy, but unmounting the target and binding a new one
// does not -- the container keeps the dead mount (lane B, 2026-11-30). The
// dead layer stays under the new one; unbind takes all layers off.
//
// A read-only target must get a mount that is read-only from the start: a bind
// followed by a read-only remount (what "bind,ro" does) propagates the bind
// while it is still writable, and the remount's flag does not follow it into
// the containers' copies. So the read-only bind is made first at a private
// path in this container's own mount namespace, and that mount -- read-only
// already -- is bound onto the target; a bind copies the read-only flag.
func (d *Driver) bindOver(src, dst string, readonly bool) error {
	if !readonly {
		return d.cfg.Mounter.Mount(src, dst, "", []string{"bind"})
	}
	h := sha256.Sum256([]byte(dst))
	tmp := filepath.Join(d.roDir, hex.EncodeToString(h[:8]))
	if err := os.MkdirAll(tmp, 0o700); err != nil {
		return err
	}
	defer func() {
		if err := d.cfg.Mounter.Unmount(tmp); err != nil && !notMountedErr(err) {
			klog.InfoS("cannot unmount read-only source", "path", tmp, "err", err)
		}
		_ = os.Remove(tmp)
	}()
	if err := d.cfg.Mounter.Mount(src, tmp, "", []string{"bind", "ro"}); err != nil {
		return fmt.Errorf("read-only bind of %s: %w", src, err)
	}
	return d.cfg.Mounter.Mount(tmp, dst, "", []string{"bind"})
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
