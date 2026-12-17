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
	failEv int      // the next N events fail (API server away)
}

func (f *eventFuse) VolumeEvent(_ context.Context, mountpoint, reason, _ string, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failEv > 0 {
		f.failEv--
		return fmt.Errorf("events is forbidden")
	}
	f.events = append(f.events, reason+" "+mountpoint)
	return nil
}

// healthSetup stages pvc-1 (remountOnRecover as given) and publishes it to two
// targets, one of them read-only. The stat of the driver goes through dead.
// ro gives each of the two targets its read-only flag (default: both writable).
func healthSetup(t *testing.T, remount bool, ro ...bool) (*Driver, *eventFuse, *deadMounts, []string) {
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
			VolumeCapability: rwx(), Readonly: i < len(ro) && ro[i]}); err != nil {
			t.Fatal(err)
		}
	}
	return d, fuse, dead, targets
}

// killDfuse is what a dead dfuse looks like from the plugin: the staged mount
// is gone and every bind of it answers ENOTCONN.
func killDfuse(d *Driver, fuse *eventFuse, dead *deadMounts, targets []string) {
	_ = fuse.Stop(context.Background(), d.stagePath("pvc-1"))
	if dead.group == nil {
		dead.group = map[string]string{}
	}
	for _, tp := range targets {
		dead.dead[tp] = true
		dead.group[tp] = "1" // binds of one mount: one peer group
	}
}

func TestPublishedTargetsAreRecorded(t *testing.T) {
	ctx := context.Background()
	d, _, _, targets := healthSetup(t, true, false, true)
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
		if _, ok := dead.mounts[tp]; dead.dead[tp] || !ok {
			t.Fatalf("%s must be bound to the recovered mount: dead=%v mounts=%v", tp, dead.dead, dead.mounts)
		}
	}
	// one mount for the volume: propagation brings it onto the other target
	if n := strings.Count(strings.Join(dead.calls, "\n"), mnt+" -> "); n != 3 { // 2 publishes + 1 remount
		t.Fatalf("the recovered mount must be bound once per volume: %v", dead.calls)
	}
	for _, tp := range targets {
		if dead.mounts[tp] != mnt || strings.Join(dead.opts[tp], ",") != "bind" {
			t.Fatalf("a writable target must get a writable bind of the recovered mount: %s %v", dead.mounts[tp], dead.opts[tp])
		}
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
	if dead.dead[targets[1]] || dead.mounts[targets[1]] != d.stagePath("pvc-1") {
		t.Fatalf("the other target must still be repaired: %v", dead.mounts)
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

func TestRepairSendsAFailedEventAgain(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, false)
	killDfuse(d, fuse, dead, targets[:1])
	fuse.failEv = 1
	d.repairOnce(ctx)
	if len(fuse.events) != 0 {
		t.Fatalf("the first event failed: %v", fuse.events)
	}
	d.repairOnce(ctx)
	d.repairOnce(ctx)
	if len(fuse.events) != 1 || !strings.HasPrefix(fuse.events[0], "MountLost ") {
		t.Fatalf("an event that could not be written must be sent once on a later pass: %v", fuse.events)
	}
}

// blockFuse is a fakeFuse whose Start for one mountpoint waits until released.
type blockFuse struct {
	*eventFuse
	block   string
	release chan struct{}
}

func (f *blockFuse) Start(ctx context.Context, src FuseSource, mp string) error {
	if mp == f.block {
		<-f.release
	}
	return f.eventFuse.Start(ctx, src, mp)
}

func TestOneSlowVolumeDoesNotHoldUpTheOthers(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true)
	// a second volume, without remount, published to its own target
	vc := map[string]string{ctxPool: "kv", ctxContainer: "pvc-2"}
	if _, err := d.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{VolumeId: "pvc-2", StagingTargetPath: "/s2", VolumeCapability: rwx(), VolumeContext: vc}); err != nil {
		t.Fatal(err)
	}
	t2 := filepath.Join(t.TempDir(), "t2")
	if _, err := d.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: "pvc-2", StagingTargetPath: "/s2", TargetPath: t2, VolumeCapability: rwx()}); err != nil {
		t.Fatal(err)
	}
	killDfuse(d, fuse, dead, targets)
	dead.dead[t2] = true
	bf := &blockFuse{eventFuse: fuse, block: d.stagePath("pvc-1"), release: make(chan struct{})}
	d.cfg.Fuse = bf
	done := make(chan struct{})
	go func() { d.repairOnce(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		fuse.mu.Lock()
		got := strings.Join(fuse.events, "\n")
		fuse.mu.Unlock()
		if strings.Contains(got, "MountLost "+d.stagePath("pvc-2")) {
			break
		}
		if time.Now().After(deadline) {
			close(bf.release)
			t.Fatalf("pvc-2 must be reported while pvc-1 waits for its dfuse: %v", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// a second pass meanwhile does not start pvc-1 twice
	if d.startRepair("pvc-1") {
		t.Fatal("pvc-1 is being repaired; a second repair must not start")
	}
	close(bf.release)
	<-done
	for _, tp := range targets {
		if dead.dead[tp] {
			t.Fatal("pvc-1 must be repaired once its dfuse is back")
		}
	}
}

func TestPodRunnerRecoverNeverCreatesAMountPod(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	if err := r.Recover(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err == nil || !strings.Contains(err.Error(), "gone") {
		t.Fatalf("a drained (deleted) mount pod must not come back through the repair: %v", err)
	}
	if n := countActions(cs, "create"); n != 0 {
		t.Fatalf("Recover created %d pods", n)
	}
	// a live one whose dfuse is back is fine
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	if err := r.Recover(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	// one being deleted is not replaced
	p, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	now := metav1.Now()
	p.DeletionTimestamp = &now
	if _, err := cs.CoreV1().Pods("daos-system").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	delete(mounts.mounts, mp)
	creates := countActions(cs, "create")
	if err := r.Recover(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err == nil {
		t.Fatal("a stopping mount pod must not be waited on or replaced")
	}
	if countActions(cs, "create") != creates || countActions(cs, "delete") != 0 {
		t.Fatal("Recover must neither create nor delete pods")
	}
}

func TestCreateVolumeFromSnapshotCarriesRemountOnRecover(t *testing.T) {
	ctx := context.Background()
	crs := newFakeCRs()
	d := newTestDriver(t, crs, newFakeFuse(), newFakeMounts())
	if _, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-src", VolumeCapabilities: []*csi.VolumeCapability{rwx()}, Parameters: map[string]string{ParamPool: "kv"}}); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	_, _ = d.CreateSnapshot(short, &csi.CreateSnapshotRequest{SourceVolumeId: "pvc-src", Name: "snap-1"})
	cancel()
	crs.takeSnapshot("daos-csi", "snap-1", "123")
	src := &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "snap-1"}}}
	resp, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-view", VolumeCapabilities: []*csi.VolumeCapability{rox()}, VolumeContentSource: src,
		Parameters: map[string]string{ParamPool: "kv", ParamRemountOnRecover: "true"}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Volume.VolumeContext[ctxRemount] != "true" {
		t.Fatalf("a read-only snapshot volume must carry remountOnRecover: %v", resp.Volume.VolumeContext)
	}
	if _, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-view2", VolumeCapabilities: []*csi.VolumeCapability{rox()}, VolumeContentSource: src,
		Parameters: map[string]string{ParamPool: "kv", ParamRemountOnRecover: "yes"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a bad value must be refused before anything is recorded: %v", err)
	}
}

func TestStateSaveFailureKeepsTheOldRecord(t *testing.T) {
	ctx := context.Background()
	d, _, _, targets := healthSetup(t, true)
	dir := filepath.Dir(d.statePath("pvc-1"))
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o755)
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	_, err := d.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: "pvc-1", TargetPath: targets[0]})
	if status.Code(err) != codes.Internal {
		t.Fatalf("a state that cannot be written must fail the call: %v", err)
	}
	s, err := d.loadState("pvc-1")
	if err != nil || s.Pool != "kv" || len(s.Targets) != 2 {
		t.Fatalf("the old record must be intact: %+v %v", s, err)
	}
}

func TestDrainScriptReadsEscapedPaths(t *testing.T) {
	mi := filepath.Join(t.TempDir(), "mountinfo")
	staged := "40 30 0:77 / /var/lib/daos\\040csi/mounts/pvc-1 rw - fuse.daos dfuse rw\n"
	bound := "41 30 0:77 / /var/lib/kube\\040let/pods/u1/volumes/kubernetes.io~csi/pv/mount rw - fuse.daos dfuse rw\n"
	if err := os.WriteFile(mi, []byte(staged+bound), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/bin/sh", "-c", drainScript, "dfuse-drain", "/var/lib/daos csi/mounts/pvc-1", "/var/lib/kube let/pods/", "30")
	cmd.Env = append(os.Environ(), "MOUNTINFO="+mi)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		t.Fatalf("paths with spaces must still be matched, so the hook waits: %v", err)
	case <-time.After(1500 * time.Millisecond):
	}
	if err := os.WriteFile(mi, []byte(staged), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the hook must return once the bind is gone")
	}
}

func TestRepairOfReadOnlyTargetsStaysReadOnly(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true, true, true)
	mnt := d.stagePath("pvc-1")
	killDfuse(d, fuse, dead, targets)
	d.repairOnce(ctx)
	// bind,ro at a private path, then a plain bind of that read-only mount onto
	// the target: "bind,ro" on the target would propagate a writable bind
	src := dead.mounts[targets[0]]
	if !strings.HasPrefix(src, d.roDir) || strings.Join(dead.opts[targets[0]], ",") != "bind" {
		t.Fatalf("read-only targets must be bound from the private read-only mount: %s %v", src, dead.opts[targets[0]])
	}
	if !strings.Contains(strings.Join(dead.calls, "\n"), mnt+" -> "+src+" bind,ro") {
		t.Fatalf("the private mount must be a read-only bind of the recovered mount: %v", dead.calls)
	}
	if _, ok := dead.mounts[src]; ok {
		t.Fatal("the private read-only mount must be unmounted afterwards")
	}
	for _, tp := range targets {
		if dead.dead[tp] || dead.mounts[tp] != src {
			t.Fatalf("%s must be repaired through the one read-only mount: %v", tp, dead.mounts)
		}
	}
}

// Read-only and writable pods on one dead mount share a peer group: whatever is
// mounted on one target reaches all of them, so no remount is right.
func TestRepairRefusesMixedReadOnlyAndWritableTargets(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true, false, true)
	killDfuse(d, fuse, dead, targets)
	calls := len(dead.calls)
	starts := fuse.starts
	d.repairOnce(ctx)
	d.repairOnce(ctx)
	if len(dead.calls) != calls || fuse.starts != starts {
		t.Fatalf("nothing may be mounted or started: %v", dead.calls[calls:])
	}
	if n := strings.Count(strings.Join(fuse.events, "\n"), "RemountRefused"); n != 2 {
		t.Fatalf("one RemountRefused per target, once: %v", fuse.events)
	}
}

// writeMountinfo gives each target a topmost mount in the named peer group
// ("" for a private mount).
func writeMountinfo(t *testing.T, d *Driver, groups map[string]string) {
	t.Helper()
	var b strings.Builder
	id := 2000
	for tp, g := range groups {
		opt := ""
		if g != "" {
			opt = " shared:" + g
		}
		fmt.Fprintf(&b, "%d 96 0:61 / %s rw,relatime%s - fuse.daos dfuse rw\n", id, strings.ReplaceAll(tp, " ", `\040`), opt)
		id++
	}
	d.mountinfo = filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(d.mountinfo, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

// dfuse can die between two stats: the read-only target answered, the
// writable one did not. They are still one peer group, and a writable layer on
// the dead target would reach the read-only pod.
func TestRepairCountsLiveTargetsOfThePeerGroup(t *testing.T) {
	for _, known := range []bool{false, true} {
		ctx := context.Background()
		d, fuse, dead, targets := healthSetup(t, true, false, true)
		if known {
			writeMountinfo(t, d, map[string]string{targets[0]: "7", targets[1]: "7"})
		}
		killDfuse(d, fuse, dead, targets)
		delete(dead.dead, targets[1]) // the read-only stat came first
		calls := len(dead.calls)
		d.repairOnce(ctx)
		if len(dead.calls) != calls {
			t.Fatalf("mountinfo known=%v: nothing may be mounted: %v", known, dead.calls[calls:])
		}
		ev := strings.Join(fuse.events, "\n")
		if !strings.Contains(ev, "RemountRefused") || strings.Contains(ev, "Remounted") {
			t.Fatalf("mountinfo known=%v: the writable target must be refused: %v", known, fuse.events)
		}
	}
}

// Read-only and writable targets in different peer groups do not reach each
// other: each group gets its own remount with its own mode.
func TestRepairRemountsSeparatePeerGroupsEachInItsMode(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true, false, true)
	mnt := d.stagePath("pvc-1")
	writeMountinfo(t, d, map[string]string{targets[0]: "7", targets[1]: "8"})
	killDfuse(d, fuse, dead, targets)
	dead.group[targets[1]] = "2"
	d.repairOnce(ctx)
	if dead.dead[targets[0]] || dead.dead[targets[1]] {
		t.Fatalf("both groups must be repaired: %v events %v", dead.dead, fuse.events)
	}
	if dead.mounts[targets[0]] != mnt || strings.Join(dead.opts[targets[0]], ",") != "bind" {
		t.Fatalf("the writable target must be bound from the recovered mount: %s %v", dead.mounts[targets[0]], dead.opts[targets[0]])
	}
	if !strings.HasPrefix(dead.mounts[targets[1]], d.roDir) {
		t.Fatalf("the read-only target must be bound from the private read-only mount: %s", dead.mounts[targets[1]])
	}
	ev := strings.Join(fuse.events, "\n")
	if strings.Contains(ev, "RemountRefused") || strings.Count(ev, "Remounted") != 2 {
		t.Fatalf("two Remounted, no refusal: %v", fuse.events)
	}
}

func TestPropagationFromMountinfo(t *testing.T) {
	d := &Driver{}
	dir := t.TempDir()
	a, b, c := filepath.Join(dir, "a"), filepath.Join(dir, "b b"), filepath.Join(dir, "c")
	e, f, g := filepath.Join(dir, "e"), filepath.Join(dir, "f"), filepath.Join(dir, "g")
	mi := filepath.Join(dir, "mountinfo")
	lines := []string{
		"10 1 0:61 / " + a + " rw shared:5 - fuse.daos dfuse rw",
		"11 1 0:61 / " + strings.ReplaceAll(b, " ", `\040`) + " rw shared:5 - fuse.daos dfuse rw",
		"12 1 0:61 / " + c + " rw shared:20 - fuse.daos dfuse rw",
		"13 12 0:62 / " + c + " rw shared:9 master:5 - fuse.daos dfuse rw", // stacked on top, a slave of 5
		"14 1 0:63 / /elsewhere rw shared:30 master:9 - xfs /dev/x rw",     // not a target: 30 is a slave of 9
		"15 1 0:63 / " + e + " rw master:30 - fuse.daos dfuse rw",          // a slave of 30, so below 5 too
		"16 1 0:64 / " + f + " rw shared:40 - fuse.daos dfuse rw",          // unrelated
		"17 1 0:65 / " + g + " rw shared:41 master:5 - fuse.daos dfuse rw", // a sibling of c: also below 5
	}
	if err := os.WriteFile(mi, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	d.mountinfo = mi
	p := d.propagation(map[string]bool{a: false, b: true, c: false, e: true, f: false, g: true})
	if p.node[a] != "shared:5" || p.node[b] != "shared:5" || p.node[c] != "shared:9" || p.node[g] != "shared:41" {
		t.Fatalf("each target's node is the peer group of its topmost mount: %v", p.node)
	}
	down := p.reach("shared:5")
	for _, x := range []string{a, c, e, g} {
		if !down[p.node[x]] {
			t.Fatalf("a mount at 5 reaches %s through master links: %v", x, down)
		}
	}
	if down[p.node[f]] {
		t.Fatalf("an unrelated peer group is not reached: %v", down)
	}
	if r := p.reach(p.node[c]); r["shared:5"] || r[p.node[g]] || !r[p.node[e]] {
		t.Fatalf("a mount at a slave goes only down, not up to its master or to a sibling: %v", r)
	}
	p = d.propagation(map[string]bool{a: false, filepath.Join(dir, "missing"): true})
	if p.node[a] != "volume" || len(p.node) != 2 {
		t.Fatalf("a target missing from mountinfo puts all in one node: %v", p.node)
	}
	if err := os.WriteFile(mi, []byte(lines[0]+"\n13 1 0:61 / "+c+" rw - fuse.daos dfuse rw\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if p := d.propagation(map[string]bool{a: false, c: true}); p.node[a] != "volume" || p.node[c] != "volume" {
		t.Fatalf("a target without propagation fields puts all in one node: %v", p.node)
	}
	d.mountinfo = filepath.Join(dir, "none")
	if p := d.propagation(map[string]bool{a: false}); p.node[a] != "volume" {
		t.Fatalf("unreadable mountinfo puts all in one node: %v", p.node)
	}
}

// Two slave groups of one master do not reach each other: a read-only and a
// writable sibling are each remounted in their own mode.
func TestRepairRemountsSiblingSlaveGroupsEachInItsMode(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true, false, true)
	mnt := d.stagePath("pvc-1")
	writeMountinfo(t, d, map[string]string{targets[0]: "7 master:3", targets[1]: "8 master:3"})
	killDfuse(d, fuse, dead, targets)
	dead.group[targets[1]] = "2"
	d.repairOnce(ctx)
	if dead.dead[targets[0]] || dead.dead[targets[1]] {
		t.Fatalf("both siblings must be repaired: %v events %v", dead.dead, fuse.events)
	}
	if dead.mounts[targets[0]] != mnt || strings.Join(dead.opts[targets[0]], ",") != "bind" {
		t.Fatalf("the writable sibling must be bound from the recovered mount: %s %v", dead.mounts[targets[0]], dead.opts[targets[0]])
	}
	if !strings.HasPrefix(dead.mounts[targets[1]], d.roDir) {
		t.Fatalf("the read-only sibling must be bound from the private read-only mount: %s", dead.mounts[targets[1]])
	}
	if ev := strings.Join(fuse.events, "\n"); strings.Contains(ev, "RemountRefused") || strings.Count(ev, "Remounted") != 2 {
		t.Fatalf("two Remounted, no refusal: %v", fuse.events)
	}
}

// A read-only slave below a writable group: the slave alone can be remounted
// read-only (nothing propagates up), the writable master is refused.
func TestRepairRemountsAReadOnlySlaveButNotItsWritableMaster(t *testing.T) {
	ctx := context.Background()
	d, fuse, dead, targets := healthSetup(t, true, false, true)
	writeMountinfo(t, d, map[string]string{targets[0]: "5", targets[1]: "9 master:5"})
	killDfuse(d, fuse, dead, targets)
	dead.group[targets[1]] = "2"
	calls := len(dead.calls)
	d.repairOnce(ctx)
	if !dead.dead[targets[0]] {
		t.Fatal("the writable master must stay down")
	}
	if dead.dead[targets[1]] || !strings.HasPrefix(dead.mounts[targets[1]], d.roDir) {
		t.Fatalf("the read-only slave must be remounted read-only: %v", dead.mounts[targets[1]])
	}
	for _, c := range dead.calls[calls:] {
		if strings.HasSuffix(c, " -> "+targets[0]+" bind") {
			t.Fatalf("no writable bind at the master: %v", dead.calls)
		}
	}
	ev := strings.Join(fuse.events, "\n")
	if strings.Count(ev, "RemountRefused") != 1 || strings.Count(ev, "Remounted") != 1 {
		t.Fatalf("one refusal (writable), one Remounted (read-only): %v", fuse.events)
	}
}

// A writable master and a writable slave below it, both dead: one bind at the
// master brings the slave back too, whatever order the targets come in.
func TestRepairBindsAMasterBeforeItsSlave(t *testing.T) {
	for i := 0; i < 20; i++ { // map order varies between runs
		ctx := context.Background()
		d, fuse, dead, targets := healthSetup(t, true)
		mnt := d.stagePath("pvc-1")
		writeMountinfo(t, d, map[string]string{targets[0]: "5", targets[1]: "9 master:5"})
		killDfuse(d, fuse, dead, targets)
		// the stub's peer group: a mount at either target reaches both, which
		// is what the master does; the test fails if the slave is bound itself
		calls := len(dead.calls)
		d.repairOnce(ctx)
		if dead.dead[targets[0]] || dead.dead[targets[1]] {
			t.Fatalf("both must be repaired: %v", dead.dead)
		}
		got := dead.calls[calls:]
		if len(got) != 1 || got[0] != mnt+" -> "+targets[0]+" bind" {
			t.Fatalf("one bind, at the master: %v", got)
		}
		if n := strings.Count(strings.Join(fuse.events, "\n"), "Remounted"); n != 2 {
			t.Fatalf("two Remounted: %v", fuse.events)
		}
	}
}

// A dfuse that is alive but stuck never answers ENOTCONN; its stat blocks. The
// bounded stat gives up, and does not pile up more blocked stats of that path.
func TestBoundedStatGivesUpOnAStuckMount(t *testing.T) {
	release := make(chan struct{})
	var calls int
	var mu sync.Mutex
	stat := boundedStat(func(p string) (os.FileInfo, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		if p == "/stuck" {
			<-release
		}
		return nil, nil
	}, 50*time.Millisecond)
	if _, err := stat("/stuck"); !errors.Is(err, errMountHung) {
		t.Fatalf("a stat that does not return must fail with errMountHung: %v", err)
	}
	if _, err := stat("/stuck"); !errors.Is(err, errMountHung) {
		t.Fatalf("again while the first is still blocked: %v", err)
	}
	if _, err := stat("/fine"); err != nil {
		t.Fatalf("another path is not held up: %v", err)
	}
	mu.Lock()
	if calls != 2 {
		t.Fatalf("the stuck path must be stat-ed once while blocked, got %d calls in all", calls)
	}
	mu.Unlock()
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := stat("/stuck"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("once the blocked stat returned, the path must be checked again")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A stuck mount is reported once as MountHung, is not treated as dead (nothing is
// bound over a live dfuse), and does not hold up the repair pass.
func TestRepairReportsAStuckMountOnce(t *testing.T) {
	ctx := context.Background()
	d, fuse, _, targets := healthSetup(t, true)
	d.stat = func(p string) (os.FileInfo, error) {
		if p == targets[0] {
			return nil, &os.PathError{Op: "stat", Path: p, Err: errMountHung}
		}
		return nil, nil
	}
	starts := fuse.starts
	d.repairOnce(ctx)
	d.repairOnce(ctx)
	if fuse.starts != starts {
		t.Fatal("a stuck dfuse is not restarted by the plugin: the mount pod does that")
	}
	if n := strings.Count(strings.Join(fuse.events, "\n"), "MountHung"); n != 1 {
		t.Fatalf("one MountHung event while it stays stuck: %v", fuse.events)
	}
	d.stat = func(string) (os.FileInfo, error) { return nil, nil }
	d.repairOnce(ctx)
	d.stat = func(p string) (os.FileInfo, error) {
		if p == targets[0] {
			return nil, &os.PathError{Op: "stat", Path: p, Err: errMountHung}
		}
		return nil, nil
	}
	d.repairOnce(ctx)
	if n := strings.Count(strings.Join(fuse.events, "\n"), "MountHung"); n != 2 {
		t.Fatalf("stuck again after answering: reported again: %v", fuse.events)
	}
	resp, err := d.NodeGetVolumeHealth(ctx, &csi.NodeGetVolumeHealthRequest{VolumeId: "pvc-1", VolumePublishPath: targets[0]})
	if err != nil {
		t.Fatal(err)
	}
	if hs := resp.GetVolumeHealth().GetHealthStatuses(); len(hs) != 1 || hs[0].GetReason() != "MountHung" {
		t.Fatalf("health must say MountHung: %v", hs)
	}
}

// Callers that come while a stat of the same path runs share it.
func TestBoundedStatSharesOneStatPerPath(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	stat := boundedStat(func(string) (os.FileInfo, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		return nil, nil
	}, time.Second)
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	for range 5 {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := stat("/slow"); errs <- err }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("a slow stat inside the bound answers every caller: %v", err)
		}
	}
	if calls != 1 {
		t.Fatalf("one stat for callers that came together, got %d", calls)
	}
}

// countingHung is an eventFuse whose mount pod answers HungRestartOf, counting the calls.
type countingHung struct {
	*eventFuse
	calls int
}

func (c *countingHung) HungRestartOf(context.Context, string) (time.Duration, error) {
	c.calls++
	return 5 * time.Minute, nil
}

// The mount pod is asked once per pass, however many targets are stuck.
func TestRepairAsksTheMountPodOncePerVolume(t *testing.T) {
	ctx := context.Background()
	d, fuse, _, _ := healthSetup(t, true)
	ch := &countingHung{eventFuse: fuse}
	d.cfg.Fuse = ch
	d.stat = func(p string) (os.FileInfo, error) { return nil, &os.PathError{Op: "stat", Path: p, Err: errMountHung} }
	d.repairOnce(ctx)
	if ch.calls != 1 {
		t.Fatalf("one lookup for two stuck targets, got %d", ch.calls)
	}
	if n := strings.Count(strings.Join(fuse.events, "\n"), "MountHung"); n != 2 {
		t.Fatalf("one MountHung per stuck target: %v", fuse.events)
	}
}
