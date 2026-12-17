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
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func newTestPodRunner(mounts *fakeMounts, args ...string) (*PodRunner, *fake.Clientset) {
	cs := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-a-uid"}})
	return &PodRunner{Client: cs, Namespace: "daos-system", NodeName: "node-a", Image: "daos-client:test",
		StagingDir: "/var/lib/daos-csi", AgentDir: "/var/run/daos-operator/agent/daos", Args: args,
		PriorityClassName: "system-node-critical", Mounter: mounts, Timeout: time.Second,
		stat: func(string) (os.FileInfo, error) { return nil, nil }}, cs // mount points are fake: only ENOTCONN matters
}

// restarted is the runner a new plugin process builds: same settings, no memory.
func restarted(r *PodRunner) *PodRunner {
	return &PodRunner{Client: r.Client, Namespace: r.Namespace, NodeName: r.NodeName, Image: r.Image, StagingDir: r.StagingDir,
		AgentDir: r.AgentDir, Args: r.Args, Memory: r.Memory, PriorityClassName: r.PriorityClassName, Mounter: r.Mounter, Timeout: r.Timeout, stat: r.stat,
		KubeletDir: r.KubeletDir, DrainWait: r.DrainWait, BlockScaleDown: r.BlockScaleDown}
}

func countActions(cs *fake.Clientset, verb string) int {
	n := 0
	for _, a := range cs.Actions() {
		if a.GetVerb() == verb && a.GetResource().Resource == "pods" {
			n++
		}
	}
	return n
}

func TestPodRunnerCreatesAMountPodShapedByTheADR(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts, "--multi-user")
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse" // the pod mounts at once
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	p, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s := p.Spec
	if s.NodeName != "node-a" || !s.HostNetwork || s.RestartPolicy != corev1.RestartPolicyAlways || s.PriorityClassName != "system-node-critical" {
		t.Errorf("pod placement: %+v", s)
	}
	c := s.Containers[0]
	cmd := strings.Join(c.Command, " ")
	for _, want := range []string{"--pool pu", "--container cu", "--mountpoint " + mp, "--foreground", "--multi-user"} {
		if !strings.Contains(cmd, want) {
			t.Errorf("dfuse command lacks %q: %s", want, cmd)
		}
	}
	if c.SecurityContext == nil || c.SecurityContext.Privileged == nil || !*c.SecurityContext.Privileged {
		t.Error("mount pod must be privileged (Bidirectional propagation, /dev/fuse)")
	}
	var staging *corev1.VolumeMount
	for i := range c.VolumeMounts {
		if c.VolumeMounts[i].Name == "staging" {
			staging = &c.VolumeMounts[i]
		}
	}
	if staging == nil || staging.MountPath != "/var/lib/daos-csi" || staging.MountPropagation == nil || *staging.MountPropagation != corev1.MountPropagationBidirectional {
		t.Errorf("staging dir must be shared with the host at the same path: %+v", staging)
	}
	var agent string
	for _, v := range s.Volumes {
		if v.Name == "agent" {
			agent = v.HostPath.Path
		}
	}
	if agent != "/var/run/daos-operator/agent/daos" {
		t.Errorf("mount pod must use the node agent socket: %q", agent)
	}
	if got := c.Resources.Limits.Memory().String(); got != "256Mi" || c.Resources.Requests.Memory().String() != "256Mi" {
		t.Errorf("memory request = limit = 256Mi with one event queue: %s", got)
	}
	if !c.Resources.Limits.Cpu().IsZero() {
		t.Error("a CPU limit would throttle the volume's I/O")
	}
	if p.Labels[LabelMountNode] != "node-a" || p.Annotations[AnnMountpoint] != mp || p.Annotations[AnnMountSource] != "pu/cu" {
		t.Errorf("labels/annotations: %v %v", p.Labels, p.Annotations)
	}
}

func TestMountMemoryFollowsEventQueues(t *testing.T) {
	for _, c := range []struct {
		args []string
		over string
		want string
	}{
		{nil, "", "256Mi"},
		{[]string{"--eq-count=4"}, "", "376Mi"},
		{[]string{"--thread-count", "48", "-e", "8"}, "", "536Mi"},
		{[]string{"-e2"}, "", "296Mi"},
		{[]string{"--eq-count=24"}, "1Gi", "1Gi"},
	} {
		q, err := MountMemory(c.args, c.over)
		if err != nil || q.String() != c.want {
			t.Errorf("%v %q: %s %v, want %s", c.args, c.over, q.String(), err, c.want)
		}
	}
	if _, err := MountMemory(nil, "lots"); err == nil {
		t.Error("a bad --mount-memory must be refused")
	}
}

// The point of ADR-csi-002: a restarted plugin finds the mount pod still serving
// and takes it over without touching it.
func TestPodRunnerAdoptsALiveMountPod(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	src := FuseSource{Pool: "pu", Container: "cu"}
	if err := r.Start(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	r2 := restarted(r) // a new plugin process, same cluster
	if err := r2.Start(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	if n, d := countActions(cs, "create"), countActions(cs, "delete"); n != 1 || d != 0 {
		t.Fatalf("adoption must neither create nor delete: creates=%d deletes=%d", n, d)
	}
}

func TestPodRunnerReplacesAPodForAnotherSourceOrThatEnded(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu", SnapEpoch: "42"}, mp); err != nil {
		t.Fatal(err)
	}
	p, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	if p.Annotations[AnnMountSource] != "pu/cu@42" || countActions(cs, "delete") != 1 {
		t.Fatalf("another source must replace the pod: %v deletes=%d", p.Annotations, countActions(cs, "delete"))
	}
	p.Status.Phase = corev1.PodFailed
	if _, err := cs.CoreV1().Pods("daos-system").UpdateStatus(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu", SnapEpoch: "42"}, mp); err != nil {
		t.Fatal(err)
	}
	if countActions(cs, "delete") != 2 {
		t.Fatal("a failed pod must be replaced")
	}
}

func TestPodRunnerTimeoutSaysWhyAndLeavesThePod(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	go func() {
		// kubelet reports the image pull problem
		time.Sleep(100 * time.Millisecond)
		p, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
		if err != nil {
			return
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "dfuse", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "pull daos-client:test"}}}}
		_, _ = cs.CoreV1().Pods("daos-system").UpdateStatus(ctx, p, metav1.UpdateOptions{})
	}()
	err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp)
	if err == nil || !strings.Contains(err.Error(), "ImagePullBackOff") {
		t.Fatalf("timeout must say why: %v", err)
	}
	if _, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{}); err != nil {
		t.Fatalf("a pod still pulling must be left for the next NodeStage to adopt: %v", err)
	}
	// it mounts later: the retry adopts it
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil || countActions(cs, "create") != 1 {
		t.Fatalf("retry must adopt: %v creates=%d", err, countActions(cs, "create"))
	}
}

func TestPodRunnerStopDeletesThePodAndClearsALeftoverMount(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(ctx, mp); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{}); err == nil {
		t.Fatal("Stop must delete the mount pod")
	}
	if _, ok := mounts.mounts[mp]; ok {
		t.Fatal("a mount the pod left must be cleared")
	}
	if err := r.Stop(ctx, mp); err != nil {
		t.Fatalf("Stop must be idempotent: %v", err)
	}
}

func TestPodRunnerRunningNeedsARunningPodAndALiveMount(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	if r.Running(mp) {
		t.Fatal("a pod that is not Running yet is not serving")
	}
	p, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	p.Status.Phase = corev1.PodRunning
	_, _ = cs.CoreV1().Pods("daos-system").UpdateStatus(ctx, p, metav1.UpdateOptions{})
	if !r.Running(mp) {
		t.Fatal("running pod with a live mount is serving")
	}
	r.stat = func(string) (os.FileInfo, error) {
		return nil, &os.PathError{Op: "stat", Path: mp, Err: syscall.ENOTCONN}
	}
	if r.Running(mp) {
		t.Fatal("a dead FUSE mount is not serving")
	}
}

// A plugin restart in pod mode: staged volumes keep their pods, a pod no volume
// owns is removed, and nothing is restarted.
func TestRecoveryInPodModeAdoptsAndRemovesOrphans(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	stagingDir := t.TempDir()
	r.StagingDir = stagingDir
	d, err := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r,
		StagingDir: stagingDir, KubeletDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	d.mountinfo = filepath.Join(t.TempDir(), "none")
	staging := filepath.Join(t.TempDir(), "staging")
	vc := map[string]string{ctxPool: "kv", ctxContainer: "pvc-1", ctxPoolUUID: "pu", ctxContUUID: "cu"}
	mnt := d.stagePath("pvc-1")
	mounts.mounts[mnt] = "dfuse"
	if _, err := d.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: staging, VolumeCapability: rwx(), VolumeContext: vc}); err != nil {
		t.Fatal(err)
	}
	// an orphan: a pod whose NodeStage never finished
	orphan := "/var/lib/daos-csi/mounts/pvc-gone"
	mounts.mounts[orphan] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "gone"}, orphan); err != nil {
		t.Fatal(err)
	}
	creates := countActions(cs, "create")

	r2 := restarted(r)
	d2, _ := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r2,
		StagingDir: stagingDir, KubeletDir: d.cfg.KubeletDir})
	d2.mountinfo = d.mountinfo
	if err := d2.recoverMounts(ctx); err != nil {
		t.Fatal(err)
	}
	if countActions(cs, "create") != creates {
		t.Fatal("recovery must adopt the staged volume's pod, not create one")
	}
	if _, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mnt), metav1.GetOptions{}); err != nil {
		t.Fatalf("the staged volume's pod must stay: %v", err)
	}
	if _, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(orphan), metav1.GetOptions{}); err == nil {
		t.Fatal("the orphan pod must be removed")
	}
}

// kubectl drain refuses pods without a controller unless --force; the Node as
// controller lets it evict mount pods, and deleting the Node collects them.
func TestMountPodIsOwnedByItsNode(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	p, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	c := metav1.GetControllerOf(p)
	if c == nil || c.Kind != "Node" || c.Name != "node-a" || c.UID != "node-a-uid" {
		t.Fatalf("the Node must be the mount pod's controller: %+v", p.OwnerReferences)
	}
	if p.Labels[LabelMountPod] != "true" {
		t.Fatalf("mount pods carry the daos-csi marker drain selects on: %v", p.Labels)
	}
	// the node registers again under the same name: a new pod must name the new UID
	if err := cs.CoreV1().Nodes().Delete(ctx, "node-a", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-a-uid-2"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	mp2 := "/var/lib/daos-csi/mounts/pvc-3"
	mounts.mounts[mp2] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu3"}, mp2); err != nil {
		t.Fatal(err)
	}
	p2, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp2), metav1.GetOptions{})
	if c := metav1.GetControllerOf(p2); c == nil || c.UID != "node-a-uid-2" {
		t.Fatalf("a re-registered node's new UID must own new pods: %+v", p2.OwnerReferences)
	}
	// no Node, no pod: a pod without an owner would block drain later
	r2, _ := newTestPodRunner(mounts)
	r2.NodeName = "node-missing"
	if err := r2.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, "/var/lib/daos-csi/mounts/pvc-2"); err == nil {
		t.Fatal("a mount pod must not be created without its Node owner")
	}
}

// Node names may be up to 253 characters, label values at most 63.
func TestLongNodeNameStaysValid(t *testing.T) {
	ctx := context.Background()
	long := "gpu-node-0001.rack-17.row-b.hall-3.datacenter.supercomputer.example.ac.kr"
	if len(long) <= 63 {
		t.Fatal("test name too short")
	}
	mounts := newFakeMounts()
	cs := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: long, UID: "u"}})
	r := &PodRunner{Client: cs, Namespace: "daos-system", NodeName: long, Image: "i", StagingDir: "/var/lib/daos-csi", AgentDir: "/a",
		Mounter: mounts, Timeout: time.Second, stat: func(string) (os.FileInfo, error) { return nil, nil }}
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts.mounts[mp] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp); err != nil {
		t.Fatal(err)
	}
	p, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	if p.Spec.NodeName != long {
		t.Fatalf("spec.nodeName must keep the full name: %q", p.Spec.NodeName)
	}
	for k, v := range p.Labels {
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			t.Fatalf("label %s=%q is invalid: %v", k, v, errs)
		}
	}
	// another node's pod must not be listed
	other := &PodRunner{Client: cs, Namespace: "daos-system", NodeName: "node-b"}
	if got, _ := other.MountPods(ctx); len(got) != 0 {
		t.Fatalf("node-b must not see %s's pods: %v", long, got)
	}
	if got, err := r.MountPods(ctx); err != nil || got[mp] != p.Name {
		t.Fatalf("the long-named node must find its pod: %v %v", got, err)
	}
}

// A state file that cannot be read is unknown ownership: the pod may serve running
// workloads, so recovery reports it and leaves it; a real orphan still goes. So
// does a pod whose mount is still bound into a pod, whatever the state says.
func TestRecoveryLeavesPodsItCannotProveOrphaned(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	stagingDir := t.TempDir()
	kubelet := t.TempDir()
	r.StagingDir = stagingDir
	d, _ := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r,
		StagingDir: stagingDir, KubeletDir: kubelet})
	broken, orphan, bound := d.stagePath("pvc-broken"), d.stagePath("pvc-orphan"), d.stagePath("pvc-bound")
	for _, mp := range []string{broken, orphan, bound} {
		mounts.mounts[mp] = "dfuse"
		if err := r.Start(ctx, FuseSource{Pool: "pu", Container: filepath.Base(mp)}, mp); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(stagingDir, "state"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(d.statePath("pvc-broken"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	// mountinfo: pvc-bound's dfuse (0:61) is also bound into a pod's volume dir
	mi := filepath.Join(t.TempDir(), "mountinfo")
	lines := "100 1 0:61 / " + bound + " rw - fuse.daos dfuse rw\n" +
		"101 1 0:61 / " + kubelet + "/pods/abc/volumes/kubernetes.io~csi/pvc-bound/mount rw - fuse.daos dfuse rw\n" +
		"102 1 0:62 / " + orphan + " rw - fuse.daos dfuse rw\n"
	if err := os.WriteFile(mi, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	d.mountinfo = mi
	err := d.recoverMounts(ctx)
	if err == nil || !strings.Contains(err.Error(), "pvc-broken") || !strings.Contains(err.Error(), "bound into pods") {
		t.Fatalf("recovery must report the unreadable state and the bound pod: %v", err)
	}
	get := func(mp string) error {
		_, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
		return err
	}
	if get(broken) != nil {
		t.Fatal("a pod whose state file cannot be read must stay")
	}
	if get(bound) != nil {
		t.Fatal("a pod whose mount is bound into pods must stay")
	}
	if get(orphan) == nil {
		t.Fatal("the real orphan must be removed")
	}
}

// An API server that never answers must not hold Running (a publish) or the
// recovery listing (and so the CSI service) beyond APITimeout.
func TestPodRunnerAPICallsAreBounded(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(block)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL}) // no client-side timeout at all
	if err != nil {
		t.Fatal(err)
	}
	mounts := newFakeMounts()
	r := &PodRunner{Client: cs, Namespace: "daos-system", NodeName: "node-a", Mounter: mounts, APITimeout: 200 * time.Millisecond}
	start := time.Now()
	if r.Running("/var/lib/daos-csi/mounts/pvc-1") {
		t.Fatal("no answer is not running")
	}
	if _, err := r.MountPods(context.Background()); err == nil {
		t.Fatal("listing must fail when the API does not answer")
	}
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("API calls must be bounded by APITimeout: took %s", el)
	}
}

// Pods an earlier build made carry the component label but not the marker:
// recovery must still adopt or remove them, and leave other daos-csi pods alone.
func TestRecoveryFindsMountPodsWithoutTheMarker(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	stagingDir := t.TempDir()
	r.StagingDir = stagingDir
	d, _ := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r,
		StagingDir: stagingDir, KubeletDir: t.TempDir()})
	d.mountinfo = filepath.Join(t.TempDir(), "none")
	kept, gone := d.stagePath("pvc-kept"), d.stagePath("pvc-gone")
	old := func(name, mp string, labels map[string]string) {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "daos-system", Labels: labels,
			Annotations: map[string]string{AnnMountpoint: mp, AnnMountSource: "pu/" + filepath.Base(mp)}}}
		if _, err := cs.CoreV1().Pods("daos-system").Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	oldLabels := map[string]string{LabelComponent: ComponentMount, LabelManagedBy: "daos-csi", LabelMountNode: "node-a"}
	old(r.PodName(kept), kept, oldLabels)
	old(r.PodName(gone), gone, oldLabels)
	// a daos-csi pod on this node that is not a mount pod
	old("daos-csi-other", "/elsewhere", map[string]string{LabelManagedBy: "daos-csi", LabelMountNode: "node-a"})
	mounts.mounts[kept] = "dfuse"
	if err := os.MkdirAll(filepath.Join(stagingDir, "state"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := d.saveState(volumeState{VolumeID: "pvc-kept", Pool: "pu", Container: "pvc-kept", Mount: kept}); err != nil {
		t.Fatal(err)
	}
	if err := d.recoverMounts(ctx); err != nil {
		t.Fatal(err)
	}
	get := func(name string) error {
		_, err := cs.CoreV1().Pods("daos-system").Get(ctx, name, metav1.GetOptions{})
		return err
	}
	if get(r.PodName(kept)) != nil {
		t.Fatal("an old-format pod of a staged volume must stay")
	}
	if get(r.PodName(gone)) == nil {
		t.Fatal("an old-format orphan must be removed")
	}
	if get("daos-csi-other") != nil {
		t.Fatal("a daos-csi pod that is not a mount pod must be left alone")
	}
}

// An orphan's mountpoint directory goes once its pod is gone and nothing is
// mounted there (lane B 2026-11-27 found it left behind).
func TestRecoveryRemovesTheOrphansDirectory(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, _ := newTestPodRunner(mounts)
	stagingDir := t.TempDir()
	r.StagingDir = stagingDir
	d, _ := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r,
		StagingDir: stagingDir, KubeletDir: t.TempDir()})
	d.mountinfo = filepath.Join(t.TempDir(), "none")
	orphan := d.stagePath("pvc-gone")
	if err := os.MkdirAll(orphan, 0o755); err != nil {
		t.Fatal(err)
	}
	mounts.mounts[orphan] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "gone"}, orphan); err != nil {
		t.Fatal(err)
	}
	delete(mounts.mounts, orphan) // the pod unmounts on SIGTERM
	if err := restartedDriver(d, r).recoverMounts(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(orphan); os.IsNotExist(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the orphan's mountpoint directory must be removed")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The directory stays while something is mounted on it, and when a pod of the
// same name exists again (a NodeStage for that volume came in meanwhile).
func TestOrphanDirectoryStaysWhileInUse(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, _ := newTestPodRunner(mounts)
	r.Timeout = 300 * time.Millisecond
	mounted := filepath.Join(t.TempDir(), "pvc-mounted")
	restaged := filepath.Join(t.TempDir(), "pvc-restaged")
	for _, mp := range []string{mounted, restaged} {
		if err := os.MkdirAll(mp, 0o755); err != nil {
			t.Fatal(err)
		}
		mounts.mounts[mp] = "dfuse"
	}
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "restaged"}, restaged); err != nil {
		t.Fatal(err)
	}
	delete(mounts.mounts, restaged)
	r.removeDirWhenGone(r.PodName(mounted), mounted)   // no pod, still mounted
	r.removeDirWhenGone(r.PodName(restaged), restaged) // pod there, nothing mounted
	for _, mp := range []string{mounted, restaged} {
		if _, err := os.Stat(mp); err != nil {
			t.Fatalf("%s must stay: %v", mp, err)
		}
	}
}

func restartedDriver(d *Driver, r *PodRunner) *Driver {
	d2, _ := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: r.Mounter,
		Fuse: restarted(r), StagingDir: d.cfg.StagingDir, KubeletDir: d.cfg.KubeletDir})
	d2.mountinfo = d.mountinfo
	return d2
}

// A plugin restart between an orphan's pod deletion and the background cleanup
// leaves a directory no pod lists any more: the next recovery removes it, and
// leaves alone what is mounted, not empty, or still has its mount pod.
func TestRecoveryRemovesStrayMountDirs(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	stagingDir := t.TempDir()
	r.StagingDir = stagingDir
	d, _ := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r,
		StagingDir: stagingDir, KubeletDir: t.TempDir()})
	d.mountinfo = filepath.Join(t.TempDir(), "none")
	stray, mounted, full, terminating := d.stagePath("pvc-stray"), d.stagePath("pvc-mounted"), d.stagePath("pvc-full"), d.stagePath("pvc-term")
	for _, mp := range []string{stray, mounted, full, terminating} {
		if err := os.MkdirAll(mp, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(full, "left"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	mounts.mounts[mounted] = "dfuse"
	// pvc-term: its pod is still listed (terminating); the sweep leaves it to the orphan path
	mounts.mounts[terminating] = "dfuse"
	if err := r.Start(ctx, FuseSource{Pool: "pu", Container: "term"}, terminating); err != nil {
		t.Fatal(err)
	}
	delete(mounts.mounts, terminating)
	var swept []string
	cs.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		// the sweep runs right after the orphan loop: the pod is not gone yet
		_, err := os.Stat(terminating)
		swept = append(swept, fmt.Sprint(err == nil))
		return true, nil, nil
	})
	if err := restartedDriver(d, r).recoverMounts(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stray); !os.IsNotExist(err) {
		t.Fatalf("the stray directory must be removed: %v", err)
	}
	for _, mp := range []string{mounted, full, terminating} {
		if _, err := os.Stat(mp); err != nil {
			t.Fatalf("%s must stay: %v", mp, err)
		}
	}
	if len(swept) != 1 || swept[0] != "true" {
		t.Fatalf("the terminating orphan's pod must be deleted again (cleanup restarted), its directory kept meanwhile: %v", swept)
	}
}

// runMountScript runs mountScript with stand-ins for dfuse and fusermount3 and
// sends it SIGTERM once dfuse is up. The stand-in dfuse leaves "clean" when its
// mount went away under it and "killed" when a signal ended it.
func runMountScript(t *testing.T, unmount string) (dir string) {
	t.Helper()
	dir = t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	stub := func(name, body string) {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	stub("dfuse", `trap 'touch "$D/killed"; exit 143' TERM
touch "$D/started"
while [ ! -e "$D/unmounted" ]; do sleep 0.05; done
touch "$D/clean"
`)
	fm := `[ "$1" = -u ] || exit 0
[ -e "$D/started" ] || exit 1
`
	switch unmount {
	case "works":
		fm += `touch "$D/unmounted"` + "\n"
	case "fails":
		fm += "exit 1\n"
	case "leaves dfuse": // succeeds, but the FUSE session lives on (still bound elsewhere)
	}
	stub("fusermount3", fm)

	cmd := exec.Command("/bin/sh", "-c", mountScript, "dfuse-mount", filepath.Join(dir, "mnt"))
	cmd.Env = append(os.Environ(), "D="+dir, "DFUSE_STOP_WAIT=1", "PATH="+bin+":"+os.Getenv("PATH"))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dir, "started")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatal("dfuse never started")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the mount script must exit 0 on SIGTERM: %v", err)
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("the mount script did not stop on SIGTERM")
	}
	return dir
}

// dfuse closes its container handle only when it is unmounted; a signal leaves
// the handle open and the container cannot be destroyed (DER_BUSY).
func TestMountScriptStopsDfuseByUnmounting(t *testing.T) {
	dir := runMountScript(t, "works")
	if _, err := os.Stat(filepath.Join(dir, "clean")); err != nil {
		t.Fatal("dfuse did not exit through the unmount")
	}
	if _, err := os.Stat(filepath.Join(dir, "killed")); err == nil {
		t.Fatal("dfuse was signalled although the unmount worked")
	}
}

func TestMountScriptSignalsDfuseWhenUnmountFails(t *testing.T) {
	dir := runMountScript(t, "fails")
	if _, err := os.Stat(filepath.Join(dir, "killed")); err != nil {
		t.Fatal("a mount that will not unmount must still end dfuse")
	}
}

// Unmounting the staging path does not end dfuse while the mount is bound into a
// pod: the script must not wait for it until the kubelet kills the pod.
func TestMountScriptSignalsDfuseThatOutlivesItsUnmount(t *testing.T) {
	dir := runMountScript(t, "leaves dfuse")
	if _, err := os.Stat(filepath.Join(dir, "killed")); err != nil {
		t.Fatal("dfuse was left running after the wait")
	}
}

// A drain removed the mount pod and the plugin restarted before the volume was
// unstaged: startup recovery must not make the pod again on that node.
func TestRecoveryInPodModeDoesNotRecreateAGonePod(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	stagingDir := t.TempDir()
	r.StagingDir = stagingDir
	d, err := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r,
		StagingDir: stagingDir, KubeletDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	d.mountinfo = filepath.Join(t.TempDir(), "none")
	d.recoveryRetries = 0
	staging := filepath.Join(t.TempDir(), "staging")
	vc := map[string]string{ctxPool: "kv", ctxContainer: "pvc-1", ctxPoolUUID: "pu", ctxContUUID: "cu"}
	mnt := d.stagePath("pvc-1")
	mounts.mounts[mnt] = "dfuse"
	if _, err := d.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: staging, VolumeCapability: rwx(), VolumeContext: vc}); err != nil {
		t.Fatal(err)
	}
	// the drain: the pod and its dfuse are gone, the state file stays
	if err := cs.CoreV1().Pods("daos-system").Delete(ctx, r.PodName(mnt), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	delete(mounts.mounts, mnt)
	creates := countActions(cs, "create")
	d2 := restartedDriver(d, r)
	d2.recoveryRetries = 0
	_ = d2.recoverMounts(ctx)
	if countActions(cs, "create") != creates {
		t.Fatal("startup recovery must not create the gone mount pod")
	}
}

// A mount pod is owned by its Node and uses hostPath, so the cluster autoscaler would
// keep its node for good; the safe-to-evict annotation lets the node go, and an adopted
// pod (an earlier build's, or after the setting changed) is brought in line without
// being replaced.
func TestMountPodLetsTheAutoscalerScaleDownItsNode(t *testing.T) {
	ctx := context.Background()
	src := FuseSource{Pool: "pu", Container: "cu"}
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	ann := func(cs *fake.Clientset, r *PodRunner) (string, bool) {
		p, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		v, ok := p.Annotations[AnnSafeToEvict]
		return v, ok
	}

	mounts := newFakeMounts()
	mounts.mounts[mp] = "dfuse"
	r, cs := newTestPodRunner(mounts)
	if err := r.Start(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	if v, _ := ann(cs, r); v != "true" {
		t.Fatalf("default mount pod: %s = %q, want \"true\"", AnnSafeToEvict, v)
	}

	// the setting turned off: a restarted plugin adopts the pod and drops the annotation
	off := restarted(r)
	off.BlockScaleDown = true
	if err := off.Start(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	if v, ok := ann(cs, r); ok {
		t.Fatalf("BlockScaleDown: annotation still %q after adoption", v)
	}
	// and back on through startup recovery
	on := restarted(off)
	on.BlockScaleDown = false
	if err := on.Recover(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	if v, _ := ann(cs, r); v != "true" {
		t.Fatalf("recovery left %s = %q", AnnSafeToEvict, v)
	}
	if n, d := countActions(cs, "create"), countActions(cs, "delete"); n != 1 || d != 0 {
		t.Fatalf("the annotation must not replace the pod: creates=%d deletes=%d", n, d)
	}
	if p := countActions(cs, "patch"); p != 2 {
		t.Fatalf("patches = %d, want 2 (one per change, none when already right)", p)
	}

	// a pod created with BlockScaleDown has none
	mounts2 := newFakeMounts()
	mounts2.mounts[mp] = "dfuse"
	r2, cs2 := newTestPodRunner(mounts2)
	r2.BlockScaleDown = true
	if err := r2.Start(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	if v, ok := ann(cs2, r2); ok {
		t.Fatalf("BlockScaleDown pod carries %s = %q", AnnSafeToEvict, v)
	}
}

// A mount pod made before stage 2 has no preStop drain wait: marking it safe to evict
// would let the autoscaler stop dfuse under applications still shutting down, so
// adoption leaves it unmarked (and does not replace it).
func TestMountPodWithoutDrainWaitIsNotMarkedSafeToEvict(t *testing.T) {
	ctx := context.Background()
	src := FuseSource{Pool: "pu", Container: "cu"}
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	mounts := newFakeMounts()
	mounts.mounts[mp] = "dfuse"
	r, cs := newTestPodRunner(mounts)
	old, err := r.podSpec(r.PodName(mp), src, mp, "node-a-uid")
	if err != nil {
		t.Fatal(err)
	}
	old.Spec.Containers[0].Lifecycle = nil // as the stage 1 build made it
	delete(old.Annotations, AnnSafeToEvict)
	old.Status.Phase = corev1.PodRunning
	if _, err := cs.CoreV1().Pods("daos-system").Create(ctx, old, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	cs.ClearActions()
	if err := restarted(r).Recover(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	if err := restarted(r).Start(ctx, src, mp); err != nil {
		t.Fatal(err)
	}
	p, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
	if v, ok := p.Annotations[AnnSafeToEvict]; ok {
		t.Fatalf("a pod without the drain wait was marked %s=%q", AnnSafeToEvict, v)
	}
	if c, d, pa := countActions(cs, "create"), countActions(cs, "delete"), countActions(cs, "patch"); c+d+pa != 0 {
		t.Fatalf("adoption changed the pod: creates=%d deletes=%d patches=%d", c, d, pa)
	}
}

// A failed annotation patch does not fail startup recovery (gRPC waits for it), but
// the background markAutoscaler tries again without a new stage or restart and fixes
// the pod in place. Recover itself (which the repair loop uses too) does not fail
// over it either: a dfuse that is back must still be bound again.
func TestRecoveryRetriesAFailedAnnotationPatch(t *testing.T) {
	ctx := context.Background()
	mounts := newFakeMounts()
	r, cs := newTestPodRunner(mounts)
	stagingDir := t.TempDir()
	r.StagingDir = stagingDir
	d, err := New(Config{Endpoint: "unix:///tmp/x.sock", NodeID: "node-a", Containers: newFakeCRs(), Namespace: "n", Mounter: mounts, Fuse: r,
		StagingDir: stagingDir, KubeletDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	d.mountinfo = filepath.Join(t.TempDir(), "none")
	staging := filepath.Join(t.TempDir(), "staging")
	vc := map[string]string{ctxPool: "kv", ctxContainer: "pvc-1", ctxPoolUUID: "pu", ctxContUUID: "cu"}
	mnt := d.stagePath("pvc-1")
	mounts.mounts[mnt] = "dfuse"
	if _, err := d.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: staging, VolumeCapability: rwx(), VolumeContext: vc}); err != nil {
		t.Fatal(err)
	}
	marked := func() bool {
		p, _ := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mnt), metav1.GetOptions{})
		return p.Annotations[AnnSafeToEvict] == "true"
	}
	if !marked() {
		t.Fatal("staged mount pod is not marked")
	}
	// the direct Recover below, then startup recovery's Recover and the first
	// markAutoscaler pass; after that the API is back
	var fails int32 = 3
	cs.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		if atomic.AddInt32(&fails, -1) >= 0 {
			return true, nil, fmt.Errorf("apiserver unavailable")
		}
		return false, nil, nil
	})
	off := restarted(r)
	off.BlockScaleDown = true
	src := FuseSource{Pool: "pu", Container: "cu"}
	if err := off.Recover(ctx, src, mnt); err != nil {
		t.Fatalf("Recover must not fail over the annotation (the repair rebinds after it): %v", err)
	}
	d2 := restartedDriver(d, off)
	d2.cfg.Fuse.(*PodRunner).BlockScaleDown = true
	d2.recoveryRetries, d2.recoveryInterval = 3, 10*time.Millisecond
	if err := d2.recoverMounts(ctx); err != nil {
		t.Fatalf("a failed patch must not fail startup recovery: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for marked() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if marked() {
		t.Fatal("markAutoscaler did not remove the annotation")
	}
	if c, del := countActions(cs, "create"), countActions(cs, "delete"); c != 1 || del != 0 {
		t.Fatalf("the pod must not be replaced: creates=%d deletes=%d", c, del)
	}
	if left := atomic.LoadInt32(&fails); left >= 0 {
		t.Fatalf("the background pass did not hit the failing patch (left %d)", left)
	}
}

// ADR-csi-002 open question 4: a cluster that limits critical priority classes
// to namespaces with a matching quota refuses the pod; the stage error says so.
func TestCreateRefusedByPriorityQuotaSaysHowToFix(t *testing.T) {
	ctx := context.Background()
	r, cs := newTestPodRunner(newFakeMounts())
	cs.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("pods"), "daos-mnt-x",
			fmt.Errorf("insufficient quota to match these scopes: [{PriorityClass In [system-node-critical system-cluster-critical]}]"))
	})
	err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, "/var/lib/daos-csi/mounts/pvc-1")
	if err == nil || !strings.Contains(err.Error(), "ResourceQuota") || !strings.Contains(err.Error(), "daos-system") {
		t.Fatalf("the error must point at the quota: %v", err)
	}
}

// ADR-csi-002 open question 5: kubelet rejects a pinned pod the node has no
// room for; the stage error carries kubelet's reason and what to change.
func TestRejectedMountPodSaysTheNodeIsFull(t *testing.T) {
	for _, c := range []struct{ reason, message string }{
		{"OutOfmemory", "Pod was rejected: Node didn't have enough resource: memory"},
		// a critical pod: kubelet looked for pods to evict and found none (lane B, 1.31)
		{"UnexpectedAdmissionError", "Pod was rejected: Unexpected error while attempting to recover from admission failure: " +
			"preemption: error finding a set of pods to preempt: no set of running pods found to reclaim resources: [(res: memory, q: 76394496), ]"},
	} {
		ctx := context.Background()
		r, cs := newTestPodRunner(newFakeMounts())
		mp := "/var/lib/daos-csi/mounts/pvc-1"
		go func() {
			time.Sleep(100 * time.Millisecond)
			p, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{})
			if err != nil {
				return
			}
			p.Status.Phase = corev1.PodFailed
			p.Status.Reason = c.reason
			p.Status.Message = c.message
			_, _ = cs.CoreV1().Pods("daos-system").UpdateStatus(ctx, p, metav1.UpdateOptions{})
		}()
		err := r.Start(ctx, FuseSource{Pool: "pu", Container: "cu"}, mp)
		if err == nil || !strings.Contains(err.Error(), c.reason) || !strings.Contains(err.Error(), "max volumes per node") {
			t.Fatalf("%s: the error must say kubelet rejected it and what to change: %v", c.reason, err)
		}
		// a never-staged volume is never unstaged: the refused pod must not stay behind
		if _, err := cs.CoreV1().Pods("daos-system").Get(ctx, r.PodName(mp), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("%s: the refused mount pod must be removed: %v", c.reason, err)
		}
	}
}

func TestNodeGetInfoReportsTheVolumeLimit(t *testing.T) {
	d := &Driver{cfg: Config{NodeID: "node-a", MaxVolumesPerNode: 40}}
	r, err := d.NodeGetInfo(context.Background(), &csi.NodeGetInfoRequest{})
	if err != nil || r.NodeId != "node-a" || r.MaxVolumesPerNode != 40 {
		t.Fatalf("NodeGetInfo = %+v, %v", r, err)
	}
}

// A dfuse that stays up but stops answering is killed once stats of its mount ran
// out for DFUSE_HUNG_RESTART seconds, and the loop starts a new one.
func TestMountScriptRestartsAStuckDfuse(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	stub := func(name, body string) {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// each dfuse leaves a mark and waits; stat hangs while "stuck" exists
	stub("dfuse", `n=$(ls "$D" | grep -c '^run')
touch "$D/run$n"
while :; do sleep 0.05; done
`)
	stub("fusermount3", "exit 0\n")
	stub("stat", `if [ -e "$D/stuck" ]; then sleep 100; fi
exit 0
`)
	stub("timeout", `shift 3; "$@" & p=$!; ( sleep 0.3; kill -KILL $p 2>/dev/null ) & w=$!; wait $p; rc=$?; kill $w 2>/dev/null; [ $rc -eq 137 ] && exit 137; exit $rc
`)
	if err := os.WriteFile(filepath.Join(dir, "stuck"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/bin/sh", "-c", mountScript, "dfuse-mount", filepath.Join(dir, "mnt"))
	cmd.Env = append(os.Environ(), "D="+dir, "DFUSE_HUNG_RESTART=1", "DFUSE_HUNG_CHECK=0.2", "DFUSE_STOP_WAIT=1", "PATH="+bin+":"+os.Getenv("PATH"))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Signal(syscall.SIGTERM); _ = cmd.Wait() }()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dir, "run1")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a stuck dfuse must be killed and started again")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// answering again: the new dfuse is left alone
	if err := os.Remove(filepath.Join(dir, "stuck")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	if _, err := os.Stat(filepath.Join(dir, "run3")); err == nil {
		t.Fatal("a dfuse that answers must not be killed")
	}
}

// Without DFUSE_HUNG_RESTART there is no watchdog.
func TestMountPodEnvCarriesTheHungRestart(t *testing.T) {
	env := mountPodEnv(nil, 5*time.Minute)
	if len(env) != 2 || env[1].Name != "DFUSE_HUNG_RESTART" || env[1].Value != "300" {
		t.Fatalf("hung restart must reach the mount pod in seconds: %v", env)
	}
	if env := mountPodEnv(nil, 0); len(env) != 1 {
		t.Fatalf("0 means no watchdog: %v", env)
	}
}

// A stuck mount is not a live one, and the unbounded mount point check is not reached.
func TestPodRunnerMountedIsFalseForAStuckMount(t *testing.T) {
	mounts := newFakeMounts()
	r, _ := newTestPodRunner(mounts)
	r.stat = func(p string) (os.FileInfo, error) { return nil, &os.PathError{Op: "stat", Path: p, Err: errMountHung} }
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	if err := mounts.Mount("dfuse", mp, "fuse", nil); err != nil {
		t.Fatal(err)
	}
	if r.mounted(mp) {
		t.Fatal("a mount that does not answer must not count as mounted")
	}
}

// The repair says whether the mount pod restarts a stuck dfuse: pods made before the
// watchdog (or with it off) keep their spec.
func TestHungRestartOfReadsTheMountPod(t *testing.T) {
	ctx := context.Background()
	r, cs := newTestPodRunner(newFakeMounts())
	mp := "/var/lib/daos-csi/mounts/pvc-1"
	src := FuseSource{Pool: "p", Container: "c"}
	for _, tc := range []struct {
		hung time.Duration
		want time.Duration
	}{{5 * time.Minute, 5 * time.Minute}, {0, 0}} {
		r.HungRestart = tc.hung
		spec, err := r.podSpec(r.PodName(mp), src, mp, "node-a-uid")
		if err != nil {
			t.Fatal(err)
		}
		_ = cs.CoreV1().Pods(r.Namespace).Delete(ctx, spec.Name, metav1.DeleteOptions{})
		if _, err := cs.CoreV1().Pods(r.Namespace).Create(ctx, spec, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		got, err := r.HungRestartOf(ctx, mp)
		if err != nil || got != tc.want {
			t.Fatalf("hung restart %s: got %s, %v", tc.hung, got, err)
		}
	}
}
