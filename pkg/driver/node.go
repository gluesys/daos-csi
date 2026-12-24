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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

// Node plugin (ADR-csi-001): NodeStageVolume runs one dfuse per volume on a
// staging path under StagingDir (not kubelet's staging path, so it survives
// kubelet's cleanup and can be recovered), NodePublishVolume bind-mounts it
// into the pod's target path. kubelet's own staging path is left a plain directory:
// binding there stops kubelet from ever calling NodeUnstage. Volume state is written to
// StagingDir/state/<volume>.json so a restarted plugin re-creates the dfuse
// mounts (FUSE mounts die with their daemon).

type volumeState struct {
	VolumeID  string `json:"volumeId"`
	Pool      string `json:"pool"`
	Container string `json:"container"`
	// SnapEpoch is set for a volume that is a read-only snapshot of Container.
	SnapEpoch string `json:"snapEpoch,omitempty"`
	Mount     string `json:"mount"`
	// StagingTarget is kubelet's staging path (the "globalmount"). Versions before
	// 2026-10-03 bound Mount there; after a restart such a bind is a dead FUSE mount
	// that kubelet trips over (MountDevice cannot mkdir it), so recovery still clears it.
	StagingTarget string `json:"stagingTarget,omitempty"`
	// Remount is StorageClass remountOnRecover: when this volume's dfuse comes back
	// after dying, bind it again into every target (ADR-csi-002 §4).
	Remount bool `json:"remountOnRecover,omitempty"`
	// Targets are the pod target paths this volume is published to, each with
	// whether it is bound read-only: what a remount has to bind again.
	Targets map[string]bool `json:"targets,omitempty"`
}

// pathID keeps a volume id one path element: ids of volumes outside the
// driver's namespace are "ns/name" (neither part can contain '~').
func pathID(id string) string { return strings.ReplaceAll(id, "/", "~") }

func (d *Driver) stagePath(id string) string {
	return filepath.Join(d.cfg.StagingDir, "mounts", pathID(id))
}
func (d *Driver) statePath(id string) string {
	return filepath.Join(d.cfg.StagingDir, "state", pathID(id)+".json")
}

func (d *Driver) saveState(s volumeState) error {
	if err := os.MkdirAll(filepath.Dir(d.statePath(s.VolumeID)), 0o755); err != nil {
		return err
	}
	b, _ := json.Marshal(s)
	// a new file renamed over the old one: a failed write must not leave a
	// truncated record, which recovery would skip
	f, err := os.CreateTemp(filepath.Dir(d.statePath(s.VolumeID)), ".state-*")
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(f.Name(), 0o600)
	}
	if err == nil {
		err = os.Rename(f.Name(), d.statePath(s.VolumeID))
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

func (d *Driver) loadState(id string) (*volumeState, error) {
	b, err := os.ReadFile(d.statePath(id))
	if err != nil {
		return nil, err
	}
	var s volumeState
	return &s, json.Unmarshal(b, &s)
}

// recoverMounts re-creates dfuse mounts recorded before a restart.
//
// A restart kills every dfuse (they are children of the plugin), and each
// kubelet staging bind of those mounts becomes a dead FUSE mount. kubelet then
// fails MountDevice on "mkdir globalmount: transport endpoint is not
// connected" and never reaches NodeStage, so nothing on the CSI side can help
// (a CI VM, 2026-09-26). Clearing those dead binds is therefore done first
// and unconditionally: even when dfuse cannot be brought back here, kubelet
// can then call NodeStage, which starts it.
func (d *Driver) recoverMounts(ctx context.Context) error {
	entries, err := os.ReadDir(filepath.Join(d.cfg.StagingDir, "state"))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	// no state directory means nothing was ever staged by this plugin -- but a
	// previous version may still have left binds behind, so the sweep runs anyway
	var states []*volumeState
	var errs []string
	// mountpoints whose volume is staged, including those whose state file cannot
	// be read: an unreadable record is unknown ownership, not no ownership
	owned := map[string]bool{}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		s, err := d.loadState(strings.TrimSuffix(e.Name(), ".json"))
		if err != nil {
			errs = append(errs, e.Name()+": "+err.Error())
			owned[filepath.Join(d.cfg.StagingDir, "mounts", strings.TrimSuffix(e.Name(), ".json"))] = true
			continue
		}
		owned[s.Mount] = true
		states = append(states, s)
		if s.StagingTarget != "" {
			if err := d.clearDeadMount(s.StagingTarget); err != nil {
				errs = append(errs, s.VolumeID+": staging bind: "+err.Error())
			}
		}
	}
	// State files written before StagingTarget existed do not say where the
	// bind is; kubelet's layout does. Sweep this driver's directory as well.
	if err := d.sweepDeadGlobalMounts(); err != nil {
		errs = append(errs, "sweep: "+err.Error())
	}
	if pl, ok := d.cfg.Fuse.(mountPodLister); ok {
		if err := d.removeOrphanMountPods(ctx, pl, owned); err != nil {
			errs = append(errs, "mount pods: "+err.Error())
		}
	}
	if len(states) > 0 {
		// the agent is a native sidecar: started before us, not necessarily
		// listening yet. The dmg/daos Jobs wait for the socket the same way.
		waitForAgentSocket(ctx, 60*time.Second)
	}
	var pending, back []*volumeState
	for _, s := range states {
		if err := d.recoverOne(ctx, s); err != nil {
			errs = append(errs, s.VolumeID+": "+err.Error())
			pending = append(pending, s)
		} else {
			back = append(back, s)
		}
	}
	if len(back) > 0 {
		// off the startup path: gRPC is not served until this function returns
		go d.markAutoscaler(ctx, back)
	}
	if len(pending) > 0 {
		// Not fatal: the dead binds are cleared, so kubelet can call NodeStage
		// and start dfuse itself. Meanwhile keep trying, in case nothing asks.
		go d.retryRecovery(ctx, pending)
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

func (d *Driver) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{NodeId: d.cfg.NodeID, MaxVolumesPerNode: d.cfg.MaxVolumesPerNode}, nil
}

func (d *Driver) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	rpc := []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
		// a dead dfuse is reported as an inaccessible volume (ADR-csi-002 §4). CSI 1.13
		// removed the VolumeCondition field this used to go in.
		csi.NodeServiceCapability_RPC_GET_VOLUME_HEALTH,
	}
	caps := make([]*csi.NodeServiceCapability, 0, len(rpc))
	for _, t := range rpc {
		caps = append(caps, &csi.NodeServiceCapability{Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: t}}})
	}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: caps}, nil
}

// NodeGetVolumeStats answers what kubelet shows as PVC usage. DAOS has no
// per-container quota, so statfs on the dfuse mount reports the pool's numbers:
// that is what the application actually has left, which is the useful answer.
// A dead dfuse answers ENOTCONN here, and saying so is the point;
// NodeGetVolumeHealth says the same in the form the CSI spec gives it.
func (d *Driver) NodeGetVolumeStats(_ context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is required")
	}
	path := req.GetVolumePath()
	if path == "" {
		return nil, status.Error(codes.InvalidArgument, "volume path is required")
	}
	if _, err := d.stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil, status.Errorf(codes.NotFound, "volume path %s does not exist on node %s", path, d.cfg.NodeID)
		}
		return nil, status.Errorf(codes.Internal, "cannot stat %s: %v (is dfuse still running?)", path, err)
	}
	usage, err := statfsUsage(path)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "statfs %s: %v (is dfuse still running?)", path, err)
	}
	return &csi.NodeGetVolumeStatsResponse{Usage: usage}, nil
}

func statfsUsage(path string) ([]*csi.VolumeUsage, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return nil, err
	}
	bs := int64(st.Bsize)
	total, free, avail := int64(st.Blocks)*bs, int64(st.Bfree)*bs, int64(st.Bavail)*bs
	usage := []*csi.VolumeUsage{{Unit: csi.VolumeUsage_BYTES, Total: total, Available: avail, Used: total - free}}
	if st.Files > 0 {
		usage = append(usage, &csi.VolumeUsage{Unit: csi.VolumeUsage_INODES, Total: int64(st.Files),
			Available: int64(st.Ffree), Used: int64(st.Files) - int64(st.Ffree)})
	}
	return usage, nil
}

// NodeStageVolume starts dfuse on the driver's own staging path for the volume.
func (d *Driver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is required")
	}
	if req.GetStagingTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path is required")
	}
	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}
	if req.GetVolumeCapability().GetBlock() != nil {
		return nil, status.Error(codes.InvalidArgument, "block volumes are not supported")
	}
	if isAgentSocketVolume(id) {
		// nothing to start: publish binds the node's socket directory
		return &csi.NodeStageVolumeResponse{}, nil
	}
	vc := req.GetVolumeContext()
	pool, cont := vc[ctxPool], vc[ctxContainer]
	if vc[ctxPoolUUID] != "" && vc[ctxContUUID] != "" {
		pool, cont = vc[ctxPoolUUID], vc[ctxContUUID] // UUIDs survive label changes
	}
	if pool == "" || cont == "" {
		return nil, status.Errorf(codes.InvalidArgument, "volume context needs %s and %s", ctxPool, ctxContainer)
	}
	d.lockVolume(id)
	defer d.unlockVolume(id)
	mnt := d.stagePath(id)
	// Start is idempotent and is the only thing that knows whether the mount is
	// really there; a Running() check here would publish a directory that dfuse
	// failed to mount.
	src := FuseSource{Pool: pool, Container: cont, SnapEpoch: vc[ctxSnapEpoch]}
	if src.SnapEpoch != "" && !readOnlyCapability(req.GetVolumeCapability()) {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s is snapshot %s of a container and can only be used read-only", id, src.SnapEpoch)
	}
	owner, err := rootOwnerOf(vc)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := d.cfg.Fuse.Start(ctx, src, mnt); err != nil {
		return nil, status.Errorf(codes.Internal, "dfuse %s at %s: %v", src, mnt, err)
	}
	// a read-only stage cannot write the owner, and a snapshot view has the one it was taken with
	if src.SnapEpoch == "" && !readOnlyCapability(req.GetVolumeCapability()) {
		if err := d.applyRootOwner(id, mnt, owner); err != nil {
			return nil, err
		}
	}
	st := volumeState{VolumeID: id, Pool: pool, Container: cont, SnapEpoch: src.SnapEpoch, Mount: mnt,
		StagingTarget: req.GetStagingTargetPath(), Remount: vc[ctxRemount] == "true"}
	// a repeated stage (kubelet after a plugin restart) keeps the targets already published
	if old, err := d.loadState(id); err == nil && old.Mount == mnt {
		st.Targets = old.Targets
	}
	if err := d.saveState(st); err != nil {
		return nil, status.Errorf(codes.Internal, "record state: %v", err)
	}
	// Do not bind the mount into kubelet's staging path. kubelet's UnmountDevice refuses to
	// proceed while that path has a mount reference outside its plugin directory
	// (HasMountRefs), so a bind of our dfuse mount meant NodeUnstage was never called and
	// every deleted PVC leaked dfuse and kept the container open (CI cluster, 2026-10-03).
	// Publish binds from our path; the staging path stays a plain directory.
	klog.InfoS("staged", "volume", id, "pool", pool, "container", cont, "snapEpoch", src.SnapEpoch, "mount", mnt)
	return &csi.NodeStageVolumeResponse{}, nil
}

func (d *Driver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" || req.GetStagingTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id and staging target path are required")
	}
	if isAgentSocketVolume(id) {
		return &csi.NodeUnstageVolumeResponse{}, nil
	}
	d.lockVolume(id)
	defer d.unlockVolume(id)
	// Only versions before the fix bound the staging path; unbind tolerates "not mounted".
	if err := d.unbind(req.GetStagingTargetPath()); err != nil {
		return nil, status.Errorf(codes.Internal, "unmount %s: %v", req.GetStagingTargetPath(), err)
	}
	mnt := d.stagePath(id)
	if err := d.cfg.Fuse.Stop(ctx, mnt); err != nil {
		return nil, status.Errorf(codes.Internal, "stop dfuse %s: %v", mnt, err)
	}
	_ = os.Remove(d.statePath(id))
	_ = os.Remove(mnt)
	klog.InfoS("unstaged", "volume", id)
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// NodePublishVolume bind-mounts the staged dfuse mount into the pod.
func (d *Driver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is required")
	}
	if req.GetTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "target path is required")
	}
	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}
	if req.GetStagingTargetPath() == "" {
		return nil, status.Error(codes.FailedPrecondition, "volume must be staged first")
	}
	d.lockVolume(id)
	defer d.unlockVolume(id)
	if isAgentSocketVolume(id) {
		resp, err := d.publishAgentSocket(req)
		if err == nil {
			klog.InfoS("published agent socket", "volume", id, "target", req.GetTargetPath(), "source", d.cfg.AgentSocketDir)
		}
		return resp, err
	}
	mnt := d.stagePath(id)
	if !d.cfg.Fuse.Running(mnt) {
		// plugin restarted and recovery did not bring it back: try once more from state
		s, err := d.loadState(id)
		if err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s is not staged on this node", id)
		}
		if err := d.cfg.Fuse.Start(ctx, s.source(), mnt); err != nil {
			return nil, status.Errorf(codes.Internal, "dfuse: %v", err)
		}
	}
	// a snapshot is read-only whatever the pod asks: dfuse already refuses writes,
	// the read-only bind makes it EROFS instead of a FUSE error
	readonly := req.GetReadonly() || req.GetVolumeContext()[ctxSnapEpoch] != ""
	if err := d.bind(mnt, req.GetTargetPath(), readonly); err != nil {
		return nil, status.Errorf(codes.Internal, "bind %s -> %s: %v", mnt, req.GetTargetPath(), err)
	}
	if err := d.recordTarget(id, req.GetTargetPath(), readonly, true); err != nil {
		return nil, status.Errorf(codes.Internal, "record target: %v", err)
	}
	klog.InfoS("published", "volume", id, "target", req.GetTargetPath(), "readonly", readonly)
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *Driver) NodeUnpublishVolume(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if req.GetVolumeId() == "" || req.GetTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id and target path are required")
	}
	d.lockVolume(req.GetVolumeId())
	defer d.unlockVolume(req.GetVolumeId())
	if err := d.unbind(req.GetTargetPath()); err != nil {
		return nil, status.Errorf(codes.Internal, "unmount %s: %v", req.GetTargetPath(), err)
	}
	if err := d.recordTarget(req.GetVolumeId(), req.GetTargetPath(), false, false); err != nil {
		return nil, status.Errorf(codes.Internal, "record target: %v", err)
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// bind mounts src at dst (idempotent).
// notMountedErr reports whether umount(8) failed only because nothing was
// mounted there.
func notMountedErr(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not mounted") || strings.Contains(msg, "not currently mounted") ||
		strings.Contains(msg, "no mount point specified")
}

func (s *volumeState) source() FuseSource {
	return FuseSource{Pool: s.Pool, Container: s.Container, SnapEpoch: s.SnapEpoch}
}

// readOnlyCapability reports whether the capability only reads: a snapshot volume
// cannot be staged for a writer.
func readOnlyCapability(c *csi.VolumeCapability) bool {
	switch c.GetAccessMode().GetMode() {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY, csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
		return true
	}
	return false
}

// recoverOne brings one recorded mount back. The staging path is not rebound (see
// NodeStageVolume); dead binds an older version left there are cleared before this runs.
//
// In pod mode a mount pod that is gone stays gone: a drain or an operator
// removed it, and making it again would bring the mount back onto the node
// being emptied. A pod scheduled here makes one when it asks (NodeStage, NodePublish).
func (d *Driver) recoverOne(ctx context.Context, s *volumeState) error {
	start := d.cfg.Fuse.Start
	if r, ok := d.cfg.Fuse.(mountRecoverer); ok {
		start = r.Recover
	}
	if err := start(ctx, s.source(), s.Mount); err != nil {
		return err
	}
	klog.InfoS("recovered dfuse mount", "volume", s.VolumeID, "pool", s.Pool, "container", s.Container)
	return nil
}

// autoscalerMarker is the part of PodRunner that keeps the mount pod's
// cluster-autoscaler annotation in line with the setting (ADR-csi-002 appendix D).
type autoscalerMarker interface {
	SyncAutoscalerMark(ctx context.Context, mountpoint string) error
}

// markAutoscaler makes sure the recovered mounts' pods carry the annotation the
// setting asks for. Recover already tried once and only logged a failure, so this
// checks again and retries, in the background: an API server that does not answer
// must not hold up NodeStage for every other volume.
func (d *Driver) markAutoscaler(ctx context.Context, mounts []*volumeState) {
	m, ok := d.cfg.Fuse.(autoscalerMarker)
	if !ok {
		return
	}
	for attempt := 0; len(mounts) > 0; attempt++ {
		if attempt > 0 {
			if attempt > d.recoveryRetries {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(d.recoveryInterval):
			}
		}
		var still []*volumeState
		for _, s := range mounts {
			if err := m.SyncAutoscalerMark(ctx, s.Mount); err != nil {
				klog.InfoS("mount pod autoscaler annotation not set yet", "volume", s.VolumeID, "attempt", attempt, "err", err)
				still = append(still, s)
			}
		}
		mounts = still
	}
	for _, s := range mounts {
		klog.ErrorS(nil, "gave up on the mount pod autoscaler annotation; the next plugin start tries again", "volume", s.VolumeID)
	}
}

// retryRecovery keeps trying the mounts that did not come back at startup.
func (d *Driver) retryRecovery(ctx context.Context, pending []*volumeState) {
	for attempt := 1; attempt <= d.recoveryRetries && len(pending) > 0; attempt++ {
		select {
		case <-ctx.Done():
			return
		case <-time.After(d.recoveryInterval):
		}
		var still, back []*volumeState
		for _, s := range pending {
			if err := d.recoverOne(ctx, s); err != nil {
				klog.InfoS("mount recovery retry failed", "volume", s.VolumeID, "attempt", attempt, "err", err)
				still = append(still, s)
			} else {
				back = append(back, s)
			}
		}
		if len(back) > 0 {
			go d.markAutoscaler(ctx, back)
		}
		pending = still
	}
	for _, s := range pending {
		klog.ErrorS(nil, "mount recovery gave up; NodeStage will start dfuse when a pod asks", "volume", s.VolumeID)
	}
}

// sweepDeadGlobalMounts finds this driver's staging binds in kubelet's plugin
// directory (<kubeletDir>/plugins/kubernetes.io/csi/<driver>/<hash>/globalmount)
// and clears the ones whose dfuse is gone.
func (d *Driver) sweepDeadGlobalMounts() error {
	prefix := filepath.Join(d.cfg.KubeletDir, "plugins", "kubernetes.io", "csi", d.cfg.Name) + string(filepath.Separator)
	f, err := os.Open(d.mountinfo)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()
	var errs []string
	for _, mp := range fuseMountsUnder(f, prefix) {
		if err := d.clearDeadMount(mp); err != nil {
			errs = append(errs, mp+": "+err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// fuseMountsUnder returns the mount points of fuse.daos mounts below prefix,
// read from a mountinfo(5) stream: "id parent maj:min root mountpoint opts ... - fstype source ...".
func fuseMountsUnder(r io.Reader, prefix string) []string {
	var out []string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		sep := -1
		for i, f := range fields {
			if f == "-" {
				sep = i
				break
			}
		}
		if sep < 5 || sep+1 >= len(fields) {
			continue
		}
		mp := strings.ReplaceAll(fields[4], `\040`, " ")
		if strings.HasPrefix(fields[sep+1], "fuse") && strings.HasPrefix(mp, prefix) {
			out = append(out, mp)
		}
	}
	return out
}

// clearDeadMount unmounts path if it is a FUSE mount whose daemon is gone
// (every stat answers ENOTCONN). A missing or healthy path is left alone.
func (d *Driver) clearDeadMount(path string) error {
	_, err := d.stat(path)
	if err == nil || os.IsNotExist(err) {
		return nil
	}
	if !errors.Is(err, syscall.ENOTCONN) {
		return err
	}
	klog.InfoS("clearing dead FUSE mount", "path", path)
	if err := d.cfg.Mounter.Unmount(path); err != nil && !notMountedErr(err) {
		return err
	}
	return nil
}

// waitForAgentSocket blocks until the daos_agent socket exists or the wait
// runs out; without DAOS_AGENT_DRPC_DIR there is nothing to wait for.
func waitForAgentSocket(ctx context.Context, wait time.Duration) {
	dir := os.Getenv("DAOS_AGENT_DRPC_DIR")
	if dir == "" {
		return
	}
	sock := filepath.Join(dir, "daos_agent.sock")
	deadline := time.Now().Add(wait)
	for {
		if _, err := os.Stat(sock); err == nil {
			return
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			klog.InfoS("daos_agent socket not seen; recovering anyway", "socket", sock, "waited", wait)
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (d *Driver) bind(src, dst string, readonly bool) error {
	// a dead FUSE mount at dst makes MkdirAll fail with "file exists": clear it first
	if err := d.clearDeadMount(dst); err != nil {
		return err
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	notMnt, err := d.cfg.Mounter.IsLikelyNotMountPoint(dst)
	if err != nil {
		return err
	}
	if !notMnt {
		return nil
	}
	opts := []string{"bind"}
	if readonly {
		opts = append(opts, "ro")
	}
	return d.cfg.Mounter.Mount(src, dst, "", opts)
}

// unbind unmounts dst if mounted and removes the directory (idempotent).
func (d *Driver) unbind(dst string) error {
	if _, err := d.stat(dst); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		// ENOTCONN is a dfuse that died under the mount (the node plugin was
		// restarted, say), errMountHung one that is stuck. The mount is still there
		// and is exactly what has to go, so this is a reason to unmount, not to give up.
		if !errors.Is(err, syscall.ENOTCONN) && !errors.Is(err, errMountHung) {
			return err
		}
	}
	// IsLikelyNotMountPoint compares st_dev with the parent, so it cannot see a
	// bind mount that stays on the same filesystem -- which is what dst is when
	// the staged path is not a dfuse mount. Unmount unconditionally and accept
	// "not mounted". A remount (bindOver) leaves the dead mount under the live
	// one, so unmount until nothing is left.
	for i := 0; i < maxMountLayers; i++ {
		if err := d.cfg.Mounter.Unmount(dst); err != nil {
			if notMountedErr(err) {
				break
			}
			return err
		}
	}
	if err := os.Remove(dst); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// maxMountLayers bounds unbind's unmount loop: one bind plus one layer per
// remount after a dfuse death.
const maxMountLayers = 16

// mountPodLister is the part of PodRunner orphan cleanup needs.
type mountPodLister interface {
	MountPods(ctx context.Context) (map[string]string, error)
	RemoveOrphan(ctx context.Context, name, mountpoint string) error
}

// removeOrphanMountPods deletes this node's mount pods that no staged volume
// owns: a NodeStage that failed after creating one, or a NodeUnstage cut short.
// A volume is staged exactly when its state file exists. A pod whose mount is
// still bound into a pod under kubelet's directory is in use whatever the state
// says, and is left alone.
func (d *Driver) removeOrphanMountPods(ctx context.Context, pl mountPodLister, owned map[string]bool) error {
	pods, err := pl.MountPods(ctx)
	if err != nil {
		return err
	}
	var errs []string
	for mp, name := range pods {
		if owned[mp] {
			continue
		}
		if d.boundIntoPods(mp) {
			errs = append(errs, fmt.Sprintf("%s: no state for %s but its mount is bound into pods; left in place", name, mp))
			continue
		}
		klog.InfoS("removing orphan mount pod", "pod", name, "mountpoint", mp)
		if err := pl.RemoveOrphan(ctx, name, mp); err != nil {
			errs = append(errs, name+": "+err.Error())
		}
	}
	d.removeStrayMountDirs(owned, pods)
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// removeStrayMountDirs removes the empty directories under <staging>/mounts
// that no staged volume and no mount pod has: an orphan's directory whose
// cleanup a plugin restart cut short (RemoveOrphan cleans up in the
// background). A pod still terminating is in pods, and the orphan loop above
// started its cleanup again. Recovery runs before the node service is
// registered, so no NodeStage makes a directory meanwhile.
func (d *Driver) removeStrayMountDirs(owned map[string]bool, pods map[string]string) {
	dir := filepath.Join(d.cfg.StagingDir, "mounts")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		mp := filepath.Join(dir, e.Name())
		if !e.IsDir() || owned[mp] || pods[mp] != "" {
			continue
		}
		if notMnt, err := d.cfg.Mounter.IsLikelyNotMountPoint(mp); err != nil || !notMnt {
			continue
		}
		// Remove, not RemoveAll: only an empty directory goes
		if err := os.Remove(mp); err == nil {
			klog.InfoS("removed stray mountpoint directory", "mountpoint", mp)
		}
	}
}

// boundIntoPods reports whether the mount at mp is also mounted somewhere under
// kubelet's directory (a pod's volume bind): same device in mountinfo(5). An
// unreadable mountinfo counts as bound, so nothing is deleted on a guess.
func (d *Driver) boundIntoPods(mp string) bool {
	f, err := os.Open(d.mountinfo)
	if err != nil {
		return !os.IsNotExist(err)
	}
	defer f.Close()
	type ent struct{ dev, at string }
	var all []ent
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 5 {
			continue
		}
		all = append(all, ent{fields[2], strings.ReplaceAll(fields[4], `\040`, " ")})
	}
	dev := ""
	for _, e := range all {
		if e.at == mp {
			dev = e.dev
		}
	}
	if dev == "" {
		return false
	}
	prefix := strings.TrimSuffix(d.cfg.KubeletDir, "/") + "/"
	for _, e := range all {
		if e.dev == dev && strings.HasPrefix(e.at, prefix) {
			return true
		}
	}
	return false
}
