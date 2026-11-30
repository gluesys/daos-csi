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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// eventFuse is a fakeFuse that also takes volume events, as PodRunner does.
type eventFuse struct {
	*fakeFuse
	mu     sync.Mutex
	events []string // "reason mountpoint"
}

func (f *eventFuse) VolumeEvent(_ context.Context, mountpoint, reason, _ string, _ bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, reason+" "+mountpoint)
}

// healthSetup stages pvc-1 (remountOnRecover as given) and publishes it to two
// targets, one of them read-only. The stat of the driver goes through dead.
func healthSetup(t *testing.T, remount bool) (*Driver, *eventFuse, *deadMounts, []string) {
	t.Helper()
	ctx := context.Background()
	fuse := &eventFuse{fakeFuse: newFakeFuse()}
	dead := &deadMounts{fakeMounts: newFakeMounts(), dead: map[string]bool{}}
	d, err := New(Config{Endpoint: "unix://" + filepath.Join(t.TempDir(), "csi.sock"), NodeID: "node-a", Containers: newFakeCRs(), Namespace: "daos-csi",
		Mounter: dead, Fuse: fuse, StagingDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	d.stat = dead.stat
	vc := map[string]string{ctxPool: "kv", ctxContainer: "pvc-1"}
	if remount {
		vc[ctxRemount] = "true"
	}
	staging := filepath.Join(t.TempDir(), "staging")
	if _, err := d.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: staging, VolumeCapability: rwx(), VolumeContext: vc}); err != nil {
		t.Fatal(err)
	}
	targets := []string{filepath.Join(t.TempDir(), "rw"), filepath.Join(t.TempDir(), "ro")}
	for i, tp := range targets {
		if _, err := d.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: staging, TargetPath: tp,
			VolumeCapability: rwx(), Readonly: i == 1}); err != nil {
			t.Fatal(err)
		}
	}
	return d, fuse, dead, targets
}

// killDfuse is what a dead dfuse looks like from the plugin: the staged mount
// is gone and every bind of it answers ENOTCONN.
func killDfuse(d *Driver, fuse *eventFuse, dead *deadMounts, targets []string) {
	_ = fuse.Stop(context.Background(), d.stagePath("pvc-1"))
	for _, tp := range targets {
		dead.dead[tp] = true
	}
}

func TestPublishedTargetsAreRecorded(t *testing.T) {
	ctx := context.Background()
	d, _, _, targets := healthSetup(t, true)
	s, err := d.loadState("pvc-1")
	if err != nil {
		t.Fatal(err)
	}
	if !s.Remount || len(s.Targets) != 2 || s.Targets[targets[0]] || !s.Targets[targets[1]] {
		t.Fatalf("state must hold remountOnRecover and each target with its read-only flag: %+v", s)
	}
	// kubelet stages again after a plugin restart: the targets stay
	if _, err := d.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: s.StagingTarget, VolumeCapability: rwx(),
		VolumeContext: map[string]string{ctxPool: "kv", ctxContainer: "pvc-1", ctxRemount: "true"}}); err != nil {
		t.Fatal(err)
	}
	if s, _ := d.loadState("pvc-1"); len(s.Targets) != 2 {
		t.Fatalf("a repeated stage must keep the published targets: %+v", s.Targets)
	}
	if _, err := d.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: "pvc-1", TargetPath: targets[0]}); err != nil {
		t.Fatal(err)
	}
	if s, _ := d.loadState("pvc-1"); len(s.Targets) != 1 || !s.Targets[targets[1]] {
		t.Fatalf("unpublish must forget its target: %+v", s.Targets)
	}
}

func TestRepairBindsTheRecoveredMountAgain(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true)
	mnt := d.stagePath("pvc-1")
	killDfuse(d, fuse, dead, targets)
	starts := fuse.starts
	d.repairOnce(ctx)
	if !fuse.Running(mnt) || fuse.starts != starts+1 {
		t.Fatalf("the staged mount must be brought back first: running=%v starts=%d", fuse.Running(mnt), fuse.starts)
	}
	for _, tp := range targets {
		if dead.dead[tp] || dead.mounts[tp] != mnt {
			t.Fatalf("%s must be bound to the recovered mount: dead=%v mounts=%v", tp, dead.dead, dead.mounts)
		}
	}
	if ro := strings.Join(dead.opts[targets[1]], ","); !strings.Contains(ro, "ro") {
		t.Fatalf("a read-only target must stay read-only: %s", ro)
	}
	if strings.Contains(strings.Join(dead.opts[targets[0]], ","), "ro") {
		t.Fatalf("a writable target must stay writable: %v", dead.opts[targets[0]])
	}
	if n := strings.Count(strings.Join(fuse.events, "\n"), "Remounted"); n != 2 {
		t.Fatalf("one Remounted event per target: %v", fuse.events)
	}
	// the new mount goes on top of the dead one: replacing it would not reach
	// the containers' copies of the target
	for _, tp := range targets {
		if dead.buried[tp] != 1 || dead.unmounted[tp] {
			t.Fatalf("%s: the recovered mount must be stacked on the dead one, not replace it: buried=%v unmounted=%v", tp, dead.buried, dead.unmounted)
		}
	}
	// nothing left to do on the next pass
	d.repairOnce(ctx)
	if n := len(fuse.events); n != 2 {
		t.Fatalf("a healthy volume must not produce events: %v", fuse.events)
	}
	// unpublish takes both layers off
	if _, err := d.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: "pvc-1", TargetPath: targets[0]}); err != nil {
		t.Fatal(err)
	}
	if _, ok := dead.mounts[targets[0]]; ok || dead.dead[targets[0]] || dead.buried[targets[0]] != 0 {
		t.Fatalf("unpublish must remove the live and the dead layer: mounts=%v dead=%v buried=%v", dead.mounts, dead.dead, dead.buried)
	}
	if _, err := os.Stat(targets[0]); !os.IsNotExist(err) {
		t.Fatalf("the target directory must be gone: %v", err)
	}
}

func TestRepairOnlyReportsWithoutRemountOnRecover(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, false)
	killDfuse(d, fuse, dead, targets)
	starts := fuse.starts
	d.repairOnce(ctx)
	d.repairOnce(ctx)
	if fuse.starts != starts {
		t.Fatal("without remountOnRecover the plugin must not touch the volume")
	}
	for _, tp := range targets {
		if !dead.dead[tp] {
			t.Fatalf("%s must be left as it is", tp)
		}
	}
	if n := strings.Count(strings.Join(fuse.events, "\n"), "MountLost"); n != 2 {
		t.Fatalf("one MountLost event per target, not one per pass: %v", fuse.events)
	}
}

func TestRepairWaitsForDfuseAndReportsOnce(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true)
	killDfuse(d, fuse, dead, targets)
	fuse.fail = true // dfuse does not come back (the agent is down, say)
	d.repairOnce(ctx)
	d.repairOnce(ctx)
	for _, tp := range targets {
		if !dead.dead[tp] {
			t.Fatal("nothing may be bound while the staged mount is down")
		}
	}
	if len(fuse.events) != 1 || !strings.HasPrefix(fuse.events[0], "MountLost ") {
		t.Fatalf("one MountLost event while dfuse stays down: %v", fuse.events)
	}
	fuse.fail = false
	d.repairOnce(ctx)
	for _, tp := range targets {
		if dead.dead[tp] {
			t.Fatal("once dfuse is back the targets must be bound again")
		}
	}
}

func TestRepairForgetsTargetsThatAreGone(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true)
	killDfuse(d, fuse, dead, targets)
	// the first pod went away and its unpublish never reached the plugin
	delete(dead.dead, targets[0])
	delete(dead.mounts, targets[0])
	if err := os.RemoveAll(targets[0]); err != nil {
		t.Fatal(err)
	}
	d.repairOnce(ctx)
	if _, err := os.Stat(targets[0]); !os.IsNotExist(err) {
		t.Fatal("a target that is gone must not be made again")
	}
	if s, _ := d.loadState("pvc-1"); len(s.Targets) != 1 {
		t.Fatalf("a target that is gone must be forgotten: %+v", s.Targets)
	}
	if dead.mounts[targets[1]] != d.stagePath("pvc-1") {
		t.Fatal("the other target must still be repaired")
	}
}

func TestRepairLeavesAnUnstagedVolumeAlone(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true)
	killDfuse(d, fuse, dead, targets)
	for _, tp := range targets {
		if _, err := d.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: "pvc-1", TargetPath: tp}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: "/x"}); err != nil {
		t.Fatal(err)
	}
	starts := fuse.starts
	d.repairOnce(ctx)
	if fuse.starts != starts || fuse.Running(d.stagePath("pvc-1")) {
		t.Fatal("repair must not bring back a volume that was unstaged")
	}
}

func TestNodeGetVolumeHealth(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, false)
	caps, _ := d.NodeGetCapabilities(ctx, &csi.NodeGetCapabilitiesRequest{})
	var has bool
	for _, c := range caps.Capabilities {
		has = has || c.GetRpc().GetType() == csi.NodeServiceCapability_RPC_GET_VOLUME_HEALTH
	}
	if !has {
		t.Fatal("GET_VOLUME_HEALTH must be advertised")
	}
	if err := os.MkdirAll(d.stagePath("pvc-1"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", targets[0]} {
		r, err := d.NodeGetVolumeHealth(ctx, &csi.NodeGetVolumeHealthRequest{VolumeId: "pvc-1", VolumePublishPath: path})
		if err != nil || len(r.GetVolumeHealth().GetHealthStatuses()) != 0 || r.GetVolumeHealth().GetVolumeId() != "pvc-1" {
			t.Fatalf("healthy volume (path %q): %v %v", path, r, err)
		}
	}
	killDfuse(d, fuse, dead, targets)
	for _, path := range []string{"", targets[1]} {
		r, err := d.NodeGetVolumeHealth(ctx, &csi.NodeGetVolumeHealthRequest{VolumeId: "pvc-1", VolumePublishPath: path})
		if err != nil {
			t.Fatal(err)
		}
		hs := r.GetVolumeHealth().GetHealthStatuses()
		if len(hs) != 1 || hs[0].Status != csi.VolumeHealthErrorType_INACCESSIBLE || hs[0].Reason != "MountLost" || !strings.Contains(hs[0].Message, "Recreate the pod") {
			t.Fatalf("dead dfuse (path %q) must be INACCESSIBLE: %v", path, hs)
		}
	}
	if _, err := d.NodeGetVolumeHealth(ctx, &csi.NodeGetVolumeHealthRequest{VolumeId: "pvc-9"}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown volume: %v", err)
	}
	if _, err := d.NodeGetVolumeHealth(ctx, &csi.NodeGetVolumeHealthRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("no volume id: %v", err)
	}
}

func TestCreateVolumeCarriesRemountOnRecover(t *testing.T) {
	ctx := context.Background()
	d := newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	for v, want := range map[string]string{"true": "true", "false": "", "": ""} {
		resp, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-r" + v, VolumeCapabilities: []*csi.VolumeCapability{rwx()},
			Parameters: map[string]string{ParamPool: "kv", ParamRemountOnRecover: v}})
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.Volume.VolumeContext[ctxRemount]; got != want {
			t.Errorf("remountOnRecover %q: context has %q", v, got)
		}
	}
	if _, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-bad", VolumeCapabilities: []*csi.VolumeCapability{rwx()},
		Parameters: map[string]string{ParamPool: "kv", ParamRemountOnRecover: "yes"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a bad remountOnRecover must be refused: %v", err)
	}
}

func TestMountPodWaitsForPodsBeforeStopping(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	r.KubeletDir = "/var/lib/k"
	r.DrainWait = 2 * time.Minute
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	p, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c := p.Spec.Containers[0]
	if c.Lifecycle == nil || c.Lifecycle.PreStop == nil || c.Lifecycle.PreStop.Exec == nil {
		t.Fatal("the mount pod needs a preStop hook")
	}
	cmd := c.Lifecycle.PreStop.Exec.Command
	if n := len(cmd); n < 3 || cmd[n-3] != mp || cmd[n-2] != "/var/lib/k/pods/" || cmd[n-1] != "120" {
		t.Fatalf("preStop arguments: %v", cmd[3:])
	}
	if g := *p.Spec.TerminationGracePeriodSeconds; g != 150 {
		t.Fatalf("grace must cover the drain wait and the stop: %d", g)
	}
	var vm *corev1.VolumeMount
	for i := range c.VolumeMounts {
		if c.VolumeMounts[i].Name == "kubelet" {
			vm = &c.VolumeMounts[i]
		}
	}
	if vm == nil || vm.MountPath != "/var/lib/k" || !vm.ReadOnly || vm.MountPropagation == nil || *vm.MountPropagation != corev1.MountPropagationHostToContainer {
		t.Fatalf("kubelet's directory must be seen read-only with HostToContainer: %+v", vm)
	}
}

func TestVolumeEventGoesOnTheMountPod(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	r.VolumeEvent(ctx, mp, "MountLost", "gone", true)
	l, err := cs.CoreV1().Events("daos-system").List(ctx, metav1.ListOptions{})
	if err != nil || len(l.Items) != 1 {
		t.Fatalf("one event: %v %v", l, err)
	}
	e := l.Items[0]
	if e.InvolvedObject.Name != r.PodName(mp) || e.InvolvedObject.Kind != "Pod" || e.Type != corev1.EventTypeWarning || e.Reason != "MountLost" {
		t.Fatalf("event: %+v", e)
	}
}

// runDrainScript runs drainScript against a mountinfo file; done reports when it exits.
func runDrainScript(t *testing.T, mountinfo, wait string) (done chan error) {
	t.Helper()
	cmd := exec.Command("/bin/sh", "-c", drainScript, "dfuse-drain", "/var/lib/daos-csi/mounts/pvc-1", "/var/lib/kubelet/pods/", wait)
	cmd.Env = append(os.Environ(), "MOUNTINFO="+mountinfo)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done = make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	return done
}

const (
	miStaged = "40 30 0:77 / /var/lib/daos-csi/mounts/pvc-1 rw - fuse.daos dfuse rw\n"
	miBound  = "41 30 0:77 / /var/lib/kubelet/pods/u1/volumes/kubernetes.io~csi/pv/mount rw - fuse.daos dfuse rw\n"
	// a pod still holding the bind of a dfuse that died before: another device
	miOther = "42 30 0:66 / /var/lib/kubelet/pods/u2/volumes/kubernetes.io~csi/pv/mount rw - fuse.daos dfuse rw\n"
)

func TestDrainScriptWaitsWhilePodsBindTheMount(t *testing.T) {
	mi := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(mi, []byte(miStaged+miBound+miOther), 0o644); err != nil {
		t.Fatal(err)
	}
	done := runDrainScript(t, mi, "30")
	select {
	case err := <-done:
		t.Fatalf("the hook must wait while a pod binds the mount: %v", err)
	case <-time.After(1500 * time.Millisecond):
	}
	if err := os.WriteFile(mi, []byte(miStaged+miOther), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the hook must return once the last bind is gone")
	}
}

func TestDrainScriptReturnsAtOnceWithoutBinds(t *testing.T) {
	mi := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(mi, []byte(miStaged+miOther), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-runDrainScript(t, mi, "30"):
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a normal unstage must not wait")
	}
}

func TestDrainScriptGivesUpAfterTheWait(t *testing.T) {
	mi := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(mi, []byte(miStaged+miBound), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-runDrainScript(t, mi, "1"):
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the hook must stop waiting after its limit")
	}
}
