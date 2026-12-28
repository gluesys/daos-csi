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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
)

// Mount pod labels and annotations (ADR-csi-002).
const (
	LabelComponent = "app.kubernetes.io/component"
	LabelManagedBy = "app.kubernetes.io/managed-by"
	LabelMountNode = "csi.daos.gluesys.com/node"
	// LabelMountPod marks daos-csi's mount pods and nothing else: drain them last
	// with kubectl drain --pod-selector='!csi.daos.gluesys.com/mount-pod' first.
	LabelMountPod  = "csi.daos.gluesys.com/mount-pod"
	ComponentMount = "mount"
	AnnMountpoint  = "csi.daos.gluesys.com/mountpoint"
	AnnMountSource = "csi.daos.gluesys.com/source"
	// AnnSafeToEvict tells the cluster autoscaler a mount pod does not hold its node:
	// owned by the Node and using hostPath, it would otherwise keep every node with a
	// DAOS volume from being scaled down. The mount follows the pods that use it, and
	// preStop keeps it until they are gone (ADR-csi-002 appendix D).
	AnnSafeToEvict   = "cluster-autoscaler.kubernetes.io/safe-to-evict"
	mountPodPrefix   = "daos-mnt-"
	agentDirInPod    = "/var/run/daos_agent"
	defaultPodWait   = 90 * time.Second
	defaultPodMemory = "256Mi"
	defaultAPIWait   = 15 * time.Second
	// defaultDrainWait bounds how long a mount pod being deleted waits for the
	// pods using its mount to let go of it (preStop, ADR-csi-002 §5). It stays
	// well under the cluster autoscaler's 10 minute graceful termination cap.
	defaultDrainWait = 5 * time.Minute
	// stopGrace is what the mount script needs after preStop: DFUSE_STOP_WAIT
	// (20 s) plus margin.
	stopGrace = 30 * time.Second
	// perEQMemory is what one more dfuse event queue costs (ADR-csi-002 appendix A-2:
	// 30~40 MiB each over ofi+tcp, rounded up).
	perEQMemory = 40 << 20
)

// mountScript runs dfuse in the mount pod. It keeps dfuse up without a container
// restart (a restart backs off for minutes) and clears the dead FUSE mount a
// crashed dfuse leaves, so the volume comes back for new opens. On SIGTERM it
// unmounts, which is the only way dfuse exits cleanly: dfuse has no SIGTERM
// handler, so a signal kills it with its container handle open, and DAOS then
// refuses to destroy the container (DER_BUSY) until the pool's handles are
// evicted. The signal is the fallback: at once for a mount that will not
// unmount, and after DFUSE_STOP_WAIT seconds (20, under the pod's 30 s grace)
// for a dfuse that outlives its unmount, as it does while the mount is still
// bound into a pod.
//
// A dfuse can also stay up but stop answering: its pool lost the quorum of its
// pool service, or its fabric connection broke while the link was down, and it
// may not recover when DAOS does. With DFUSE_HUNG_RESTART > 0 a watchdog stats the mount
// every DFUSE_HUNG_CHECK seconds (30) and kills dfuse once stats have run out of
// time (20 s each) for DFUSE_HUNG_RESTART seconds in a row. The loop below then
// starts a new one; the bound targets are dead mounts after that, which the node
// plugin binds again for remountOnRecover volumes. A stat that fails at once (not
// mounted yet, or a dead mount) is not a hang. $1 is the mountpoint, the rest
// are dfuse arguments.
const mountScript = `mp="$1"; shift
pid=
wd=
hung="${DFUSE_HUNG_RESTART:-0}"
watch() {
  since=
  while kill -0 "$1" 2>/dev/null; do
    sleep "${DFUSE_HUNG_CHECK:-30}"
    timeout -s KILL 20 stat -t "$mp" >/dev/null 2>&1
    rc=$?
    if [ $rc -ne 124 ] && [ $rc -ne 137 ]; then since=; continue; fi
    now=$(date +%s)
    [ -n "$since" ] || since=$now
    if [ $((now - since)) -ge "$hung" ]; then
      echo "dfuse for $mp has not answered a stat for $((now - since))s; killing it so a new one starts" >&2
      kill -KILL "$1" 2>/dev/null
      return
    fi
  done
}
stop() {
  [ -n "$wd" ] && kill "$wd" 2>/dev/null
  if [ -n "$pid" ]; then
    if fusermount3 -u "$mp" 2>/dev/null; then
      (sleep "${DFUSE_STOP_WAIT:-20}"; kill -TERM "$pid" 2>/dev/null) &
      watchdog=$!
      wait "$pid"
      kill "$watchdog" 2>/dev/null
    else
      kill -TERM "$pid" 2>/dev/null
      wait "$pid"
    fi
  fi
  fusermount3 -uz "$mp" 2>/dev/null
  exit 0
}
trap stop TERM INT
while :; do
  fusermount3 -uz "$mp" 2>/dev/null
  mkdir -p "$mp"
  dfuse "$@" &
  pid=$!
  if [ "$hung" -gt 0 ] 2>/dev/null; then watch "$pid" & wd=$!; fi
  wait "$pid"
  echo "dfuse for $mp exited with $?; starting it again in 2s" >&2
  [ -n "$wd" ] && kill "$wd" 2>/dev/null
  pid=; wd=
  sleep 2
done
`

// drainScript is the mount pod's preStop hook. kubectl drain evicts application
// pods and mount pods at the same time; a mount pod that stops first takes the
// mount from under applications still writing as they shut down. So the hook
// waits while any pod under kubelet's pods directory still has a bind of this
// mount: same device number in mountinfo(5), with its \040 escapes decoded,
// which the pod sees through its read-only HostToContainer view of kubelet's
// directory. It gives up after $3
// seconds; the pod's grace period is that plus what the stop needs. On a
// normal unstage every bind is gone already and it returns at once. $1 is the
// mountpoint, $2 kubelet's pods directory with a trailing slash.
const drainScript = `mp="$1"; pods="$2"; wait="$3"; mi="${MOUNTINFO:-/proc/self/mountinfo}"
dev=
unesc() { case "$1" in *\\*) printf '%b' "$1" ;; *) printf '%s' "$1" ;; esac; }
while read -r _ _ d _ at _; do [ "$(unesc "$at")" = "$mp" ] && dev="$d"; done < "$mi"
[ -n "$dev" ] || exit 0
end=$(( $(date +%s) + wait ))
while :; do
  bound=
  while read -r _ _ d _ at _; do
    [ "$d" = "$dev" ] || continue
    at=$(unesc "$at")
    case "$at" in "$pods"*) bound="$at" ;; esac
  done < "$mi"
  [ -n "$bound" ] || exit 0
  if [ "$(date +%s)" -ge "$end" ]; then
    echo "$mp is still bound at $bound after ${wait}s; stopping anyway" >&2
    exit 0
  fi
  sleep 1
done
`

// PodRunner runs each volume's dfuse in its own pod on this node (ADR-csi-002), so
// a restart or upgrade of the node plugin leaves the mounts -- and the files
// workloads hold open on them -- alone. The pod shares StagingDir with the host
// through Bidirectional propagation; the plugin sees the FUSE mount at the same
// path and binds it into pods as before.
type PodRunner struct {
	Client    kubernetes.Interface
	Namespace string // where mount pods live (the node plugin's namespace)
	NodeName  string
	Image     string
	// StagingDir is the host directory holding the mounts; it is mounted at the
	// same path in the mount pod and in the node plugin.
	StagingDir string
	// AgentDir is the host directory with the node agent's daos_agent.sock
	// (DaosSystem spec.clientAgent).
	AgentDir string
	Args     []string // extra dfuse flags
	// Env is added to the mount pod's environment as NAME=value (FabricAddr.Env:
	// the pinned client address; the pod runs on this node, so the address is its own).
	Env               []string
	Memory            string // memory request = limit; "" = 256Mi plus perEQMemory per extra --eq-count
	PriorityClassName string
	PullSecrets       []string
	Mounter           Mounter
	Timeout           time.Duration // how long Start waits for the mount; 0 = 90s
	// HungRestart: the mount pod kills a dfuse whose mount has not answered a stat
	// for this long, so a new one starts (mountScript); 0 = never
	HungRestart time.Duration
	// KubeletDir is kubelet's root on the host. The mount pod sees it read-only
	// so its preStop hook can tell whether pods still use the mount; "" =
	// /var/lib/kubelet.
	KubeletDir string
	// DrainWait bounds the preStop wait; 0 = 5 minutes.
	DrainWait time.Duration
	// BlockScaleDown leaves AnnSafeToEvict off, so the cluster autoscaler keeps
	// every node that has a mount pod. Default (false): mount pods carry it.
	BlockScaleDown bool
	// APITimeout bounds each API call made without a caller deadline (Running,
	// recovery's listing); 0 = 15s. A stuck API server must not keep the plugin
	// from serving or a publish handler waiting forever.
	APITimeout time.Duration

	// stat is sharedStat (bounded), replaced in tests to produce ENOTCONN.
	stat  func(string) (os.FileInfo, error)
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func (r *PodRunner) lockFor(mountpoint string) *sync.Mutex {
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

// PodName is the mount pod of mountpoint on this node.
func (r *PodRunner) PodName(mountpoint string) string {
	h := sha256.Sum256([]byte(r.NodeName + "\x00" + mountpoint))
	return mountPodPrefix + hex.EncodeToString(h[:10])
}

// mounted reports a live FUSE mount at mountpoint: mounted, and neither a dead
// one nor a stuck one. The bounded stat comes first: the mount point check stats
// the path too, without a bound, and a stuck dfuse would hold the caller (a publish
// under its volume lock) for as long as it stays stuck.
func (r *PodRunner) mounted(mountpoint string) bool {
	stat := r.stat
	if stat == nil {
		stat = sharedStat
	}
	if _, err := stat(mountpoint); err != nil {
		return false
	}
	notMnt, err := r.Mounter.IsLikelyNotMountPoint(mountpoint)
	return err == nil && !notMnt
}

func (r *PodRunner) Start(ctx context.Context, src FuseSource, mountpoint string) error {
	l := r.lockFor(mountpoint)
	l.Lock()
	defer l.Unlock()
	name := r.PodName(mountpoint)
	pods := r.Client.CoreV1().Pods(r.Namespace)
	pod, err := pods.Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		pod = nil
	case err != nil:
		return fmt.Errorf("get mount pod %s: %w", name, err)
	}
	if pod != nil && !r.reusable(pod, src) {
		klog.InfoS("replacing mount pod", "pod", name, "phase", pod.Status.Phase, "source", pod.Annotations[AnnMountSource], "want", src.String())
		if err := r.deleteAndWait(ctx, name); err != nil {
			return err
		}
		pod = nil
	}
	if pod == nil {
		owner, err := r.ownerNode(ctx)
		if err != nil {
			return err
		}
		spec, err := r.podSpec(name, src, mountpoint, owner)
		if err != nil {
			return err
		}
		if _, err := pods.Create(ctx, spec, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create mount pod %s: %w%s", name, err, createHint(err, r.PriorityClassName, r.Namespace))
		}
		klog.InfoS("created mount pod", "pod", name, "source", src.String(), "mountpoint", mountpoint)
	} else {
		if err := r.syncSafeToEvict(ctx, pod); err != nil {
			// not worth failing a stage over; startup recovery retries it
			klog.ErrorS(err, "mount pod autoscaler annotation", "pod", name)
		}
		if r.mounted(mountpoint) {
			return nil // adopt: a plugin restart finds its mounts still serving
		}
	}
	return r.waitMounted(ctx, name, mountpoint)
}

// annotations a mount pod gets beyond its mountpoint and source.
func (r *PodRunner) extraAnnotations(ann map[string]string) map[string]string {
	if !r.BlockScaleDown {
		ann[AnnSafeToEvict] = "true"
	}
	return ann
}

// syncSafeToEvict brings an adopted pod's AnnSafeToEvict in line with this plugin's
// setting: pods an earlier build made have none, and the setting may have changed.
// A pod without the preStop drain wait (made before mount pod stage 2) does not get
// it: the autoscaler would stop its dfuse under applications still shutting down.
// Such a pod keeps its node until the volume is staged again (ADR-csi-002 §5 drain).
func (r *PodRunner) syncSafeToEvict(ctx context.Context, p *corev1.Pod) error {
	want := !r.BlockScaleDown && hasDrainWait(p)
	if (p.Annotations[AnnSafeToEvict] == "true") == want {
		return nil
	}
	val := "null"
	if want {
		val = `"true"`
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%s}}}`, AnnSafeToEvict, val)
	actx, cancel := r.apiContext(ctx)
	defer cancel()
	if _, err := r.Client.CoreV1().Pods(r.Namespace).Patch(actx, p.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("set %s=%t on mount pod %s: %w", AnnSafeToEvict, want, p.Name, err)
	}
	return nil
}

// hasDrainWait: the pod's dfuse container waits in preStop for the pods using the mount.
func hasDrainWait(p *corev1.Pod) bool {
	for _, c := range p.Spec.Containers {
		if c.Name == "dfuse" && c.Lifecycle != nil && c.Lifecycle.PreStop != nil {
			return true
		}
	}
	return false
}

// reusable: the pod serves this source and can still come up.
func (r *PodRunner) reusable(p *corev1.Pod, src FuseSource) bool {
	if p.DeletionTimestamp != nil || p.Annotations[AnnMountSource] != src.String() {
		return false
	}
	return p.Status.Phase != corev1.PodFailed && p.Status.Phase != corev1.PodSucceeded
}

func (r *PodRunner) waitMounted(ctx context.Context, name, mountpoint string) error {
	wait := r.Timeout
	if wait <= 0 {
		wait = defaultPodWait
	}
	deadline := time.Now().Add(wait)
	for {
		if r.mounted(mountpoint) {
			return nil
		}
		p, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err == nil && (p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded) {
			// With restartPolicy Always a pod only ends when kubelet refuses or evicts it. It never
			// serves again, and kubelet does not unstage a volume whose stage failed, so nothing
			// else would remove it before a plugin restart: remove it now (the error keeps why).
			r.removeEnded(ctx, p)
			return fmt.Errorf("mount pod %s ended (%s) before mounting %s%s", name, p.Status.Phase, mountpoint, rejectedHint(p))
		}
		if time.Now().After(deadline) {
			// The pod is left in place: it may still be pulling its image or waiting
			// for the node agent, and the next NodeStage adopts it.
			return fmt.Errorf("mount pod %s did not mount %s within %s: %s", name, mountpoint, wait, podProblem(p, err))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for mount pod %s: %w (%s)", name, ctx.Err(), podProblem(p, err))
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// removeEnded deletes an ended mount pod, only that very pod (its UID).
func (r *PodRunner) removeEnded(ctx context.Context, p *corev1.Pod) {
	ctx, cancel := r.apiContext(ctx)
	defer cancel()
	uid := p.UID
	err := r.Client.CoreV1().Pods(r.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		klog.ErrorS(err, "remove ended mount pod", "pod", p.Name)
	}
}

// createHint explains the create failures an operator can fix in the cluster
// rather than in the driver (ADR-csi-002 open question 4).
func createHint(err error, priorityClass, namespace string) string {
	if !apierrors.IsForbidden(err) {
		return ""
	}
	m := err.Error()
	switch {
	case strings.Contains(m, "quota") && strings.Contains(m, "PriorityClass"):
		// The API server limits critical priority classes to namespaces with a
		// matching ResourceQuota (AdmissionConfiguration limitedResources, as on GKE).
		return fmt.Sprintf(" (the cluster limits priority class %s to namespaces with a matching ResourceQuota: "+
			"create one in %s with a PriorityClass scopeSelector, or set a different mount pod priority class)", priorityClass, namespace)
	case strings.Contains(m, "priority"):
		return fmt.Sprintf(" (priority class %s is refused here: set a mount pod priority class namespace %s may use)", priorityClass, namespace)
	}
	return ""
}

// rejectedHint says why kubelet refused a mount pod at admission. The pod is
// pinned to the node with spec.nodeName, so the scheduler never checks that it
// fits; kubelet fails it instead. A plain pod gets OutOfmemory, OutOfpods and
// the like. A critical one (system-node-critical, the default) first makes
// kubelet look for pods to evict for it, and when there are none it fails with
// UnexpectedAdmissionError "... no set of running pods found to reclaim
// resources" (seen on Kubernetes 1.31, ADR-csi-002 appendix E).
func rejectedHint(p *corev1.Pod) string {
	if p.Status.Reason == "" && p.Status.Message == "" {
		return ""
	}
	h := ": " + strings.TrimSpace(p.Status.Reason+" "+p.Status.Message)
	if strings.HasPrefix(p.Status.Reason, "OutOf") || strings.Contains(p.Status.Message, "reclaim resources") {
		h += " (the node has no room for one more mount pod: lower the volumes on this node with the driver's max volumes per node, or raise the node's allocatable or maxPods)"
	}
	return h
}

// podProblem says why a mount pod is not serving yet, for the NodeStage error.
func podProblem(p *corev1.Pod, err error) string {
	if err != nil {
		return err.Error()
	}
	var why []string
	for _, cs := range p.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			why = append(why, strings.TrimSpace(w.Reason+" "+w.Message))
		}
		if cs.RestartCount > 0 {
			why = append(why, fmt.Sprintf("restarted %d times", cs.RestartCount))
		}
	}
	if len(why) == 0 {
		why = append(why, "phase "+string(p.Status.Phase)+"; see its log (is the node agent running?)")
	}
	return strings.Join(why, "; ")
}

func (r *PodRunner) Stop(ctx context.Context, mountpoint string) error {
	l := r.lockFor(mountpoint)
	l.Lock()
	defer l.Unlock()
	if err := r.deleteAndWait(ctx, r.PodName(mountpoint)); err != nil {
		return err
	}
	// The pod unmounts on SIGTERM. A mount still there has lost its dfuse (a
	// process-mode mount from before the switch to pods, or a killed pod).
	notMnt, err := r.Mounter.IsLikelyNotMountPoint(mountpoint)
	if os.IsNotExist(err) || (err == nil && notMnt) {
		return nil
	}
	if err := r.Mounter.Unmount(mountpoint); err != nil && !notMountedErr(err) {
		return fmt.Errorf("unmount %s: %w", mountpoint, err)
	}
	return nil
}

func (r *PodRunner) deleteAndWait(ctx context.Context, name string) error {
	pods := r.Client.CoreV1().Pods(r.Namespace)
	err := pods.Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete mount pod %s: %w", name, err)
	}
	wait := r.Timeout
	if wait <= 0 {
		wait = defaultPodWait
	}
	deadline := time.Now().Add(wait)
	for {
		if _, err := pods.Get(ctx, name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("mount pod %s still terminating after %s", name, wait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Running: the mount pod is up and its mount answers.
func (r *PodRunner) Running(mountpoint string) bool {
	ctx, cancel := r.apiContext(context.Background())
	defer cancel()
	p, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, r.PodName(mountpoint), metav1.GetOptions{})
	if err != nil || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
		return false
	}
	return r.mounted(mountpoint)
}

// MountPods lists this node's mount pods by the mountpoint they serve.
func (r *PodRunner) MountPods(ctx context.Context) (map[string]string, error) {
	ctx, cancel := r.apiContext(ctx)
	defer cancel()
	// daos-csi's pods on this node, then mount pods among them: by the marker, or
	// by the component label alone for pods an earlier build made without it
	sel := fmt.Sprintf("%s=daos-csi,%s=%s", LabelManagedBy, LabelMountNode, nodeLabelValue(r.NodeName))
	l, err := r.Client.CoreV1().Pods(r.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, p := range l.Items {
		if p.Labels[LabelMountPod] != "true" && p.Labels[LabelComponent] != ComponentMount {
			continue
		}
		if mp := p.Annotations[AnnMountpoint]; mp != "" && strings.HasPrefix(p.Name, mountPodPrefix) {
			out[mp] = p.Name
		}
	}
	return out, nil
}

// DeletePod removes a mount pod (orphan cleanup).
func (r *PodRunner) DeletePod(ctx context.Context, name string) error {
	ctx, cancel := r.apiContext(ctx)
	defer cancel()
	err := r.Client.CoreV1().Pods(r.Namespace).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// RemoveOrphan deletes an orphan mount pod and, in the background, its
// mountpoint directory once the pod is gone: recovery does not wait for pods
// to terminate before it recovers the staged volumes.
func (r *PodRunner) RemoveOrphan(ctx context.Context, name, mountpoint string) error {
	if err := r.DeletePod(ctx, name); err != nil {
		return err
	}
	go r.removeDirWhenGone(name, mountpoint)
	return nil
}

// removeDirWhenGone removes an orphan's empty mountpoint directory after its
// pod is gone. It holds the mountpoint's lock and checks again that no pod of
// that name exists: a NodeStage for the same volume either runs after it (the
// pod script makes the directory again) or before it, and then the new pod is
// there and the directory stays. A directory something is still mounted on
// stays too.
func (r *PodRunner) removeDirWhenGone(name, mountpoint string) {
	wait := r.Timeout
	if wait <= 0 {
		wait = defaultPodWait
	}
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	gone := func() bool {
		actx, acancel := r.apiContext(ctx)
		defer acancel()
		_, err := r.Client.CoreV1().Pods(r.Namespace).Get(actx, name, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	}
	for !gone() {
		select {
		case <-ctx.Done():
			klog.InfoS("orphan mount pod still there; leaving its directory", "pod", name, "mountpoint", mountpoint)
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
	l := r.lockFor(mountpoint)
	l.Lock()
	defer l.Unlock()
	if !gone() {
		return
	}
	if notMnt, err := r.Mounter.IsLikelyNotMountPoint(mountpoint); err != nil || !notMnt {
		return
	}
	// Remove, not RemoveAll: only an empty directory goes
	if err := os.Remove(mountpoint); err != nil && !os.IsNotExist(err) {
		klog.InfoS("cannot remove orphan mountpoint", "mountpoint", mountpoint, "err", err)
	}
}

// VolumeEvent leaves an Event on the volume's mount pod: the node plugin may
// only write in its own namespace (ADR-csi-002 §3), and the mount pod is the
// object an operator looks at for one volume's dfuse.
func (r *PodRunner) VolumeEvent(ctx context.Context, mountpoint, reason, message string, warning bool) error {
	ctx, cancel := r.apiContext(ctx)
	defer cancel()
	name := r.PodName(mountpoint)
	ref := corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: r.Namespace, Name: name}
	if p, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, name, metav1.GetOptions{}); err == nil {
		ref.UID = p.UID
	}
	typ := corev1.EventTypeNormal
	if warning {
		typ = corev1.EventTypeWarning
	}
	now := metav1.Now()
	ev := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{GenerateName: name + ".", Namespace: r.Namespace},
		InvolvedObject: ref, Reason: reason, Message: message, Type: typ,
		FirstTimestamp: now, LastTimestamp: now, Count: 1,
		Source:              corev1.EventSource{Component: "daos-csi-node", Host: r.NodeName},
		ReportingController: "daos-csi-node", ReportingInstance: r.NodeName,
	}
	_, err := r.Client.CoreV1().Events(r.Namespace).Create(ctx, ev, metav1.CreateOptions{})
	return err
}

// Recover waits for the mount pod of mountpoint to bring its dfuse back. It
// never creates or replaces the pod: the repair must not undo a drain or an
// operator who deleted it.
func (r *PodRunner) Recover(ctx context.Context, _ FuseSource, mountpoint string) error {
	l := r.lockFor(mountpoint)
	l.Lock()
	defer l.Unlock()
	name := r.PodName(mountpoint)
	actx, cancel := r.apiContext(ctx)
	p, err := r.Client.CoreV1().Pods(r.Namespace).Get(actx, name, metav1.GetOptions{})
	cancel()
	switch {
	case apierrors.IsNotFound(err):
		return fmt.Errorf("mount pod %s is gone; the repair does not create one (a pod that asks for the volume does)", name)
	case err != nil:
		return fmt.Errorf("get mount pod %s: %w", name, err)
	case p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded:
		return fmt.Errorf("mount pod %s is stopping or ended (%s); the repair does not replace it", name, p.Status.Phase)
	}
	// the repair loop calls this too: the annotation must not stand between a dfuse
	// that is back and its rebind. Startup recovery checks again in the background
	// (Driver.markAutoscaler).
	if err := r.syncSafeToEvict(ctx, p); err != nil {
		klog.ErrorS(err, "mount pod autoscaler annotation", "pod", name)
	}
	if r.mounted(mountpoint) {
		return nil
	}
	return r.waitMounted(ctx, name, mountpoint)
}

// HungRestartOf is how long the mount pod of mountpoint lets its dfuse stay stuck
// before it kills it (mountScript); 0 when it never does: the pod was made before
// the watchdog existed or with --mount-hung-restart=0. A pod keeps the spec it was
// made with until the volume is staged again on a fresh pod.
func (r *PodRunner) HungRestartOf(ctx context.Context, mountpoint string) (time.Duration, error) {
	actx, cancel := r.apiContext(ctx)
	defer cancel()
	p, err := r.Client.CoreV1().Pods(r.Namespace).Get(actx, r.PodName(mountpoint), metav1.GetOptions{})
	if err != nil {
		return 0, err
	}
	for _, c := range p.Spec.Containers {
		if c.Name != "dfuse" {
			continue
		}
		for _, e := range c.Env {
			if e.Name == "DFUSE_HUNG_RESTART" {
				if n, err := strconv.Atoi(e.Value); err == nil && n > 0 {
					return time.Duration(n) * time.Second, nil
				}
			}
		}
	}
	return 0, nil
}

// SyncAutoscalerMark brings the mount pod's AnnSafeToEvict in line with the
// setting and says when it could not. Startup recovery calls it, in the background,
// for each mount that came back and retries a failure (Driver.markAutoscaler).
func (r *PodRunner) SyncAutoscalerMark(ctx context.Context, mountpoint string) error {
	name := r.PodName(mountpoint)
	actx, cancel := r.apiContext(ctx)
	p, err := r.Client.CoreV1().Pods(r.Namespace).Get(actx, name, metav1.GetOptions{})
	cancel()
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return fmt.Errorf("get mount pod %s: %w", name, err)
	}
	return r.syncSafeToEvict(ctx, p)
}

// apiContext bounds one API call by APITimeout unless the caller's deadline is sooner.
func (r *PodRunner) apiContext(ctx context.Context) (context.Context, context.CancelFunc) {
	wait := r.APITimeout
	if wait <= 0 {
		wait = defaultAPIWait
	}
	return context.WithTimeout(ctx, wait)
}

// nodeLabelValue is the node name as a label value. Node names are DNS
// subdomains of up to 253 characters, label values at most 63: a longer name is
// replaced by a hash (spec.nodeName keeps the full name).
func nodeLabelValue(node string) string {
	if len(node) <= 63 {
		return node
	}
	h := sha256.Sum256([]byte(node))
	return "h-" + hex.EncodeToString(h[:20])
}

// ownerNode returns the Node's current UID. The Node owns the mount pods:
// kubectl drain evicts pods with a controller and refuses bare ones without
// --force, and deleting the Node collects its mount pods. It is looked up for
// every new pod, not cached: a node registered again under the same name has a
// new UID, and a pod owned by the old one would be garbage-collected.
func (r *PodRunner) ownerNode(ctx context.Context) (types.UID, error) {
	ctx, cancel := r.apiContext(ctx)
	defer cancel()
	n, err := r.Client.CoreV1().Nodes().Get(ctx, r.NodeName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get node %s (owner of its mount pods): %w", r.NodeName, err)
	}
	return n.UID, nil
}

// MountMemory is the mount pod's memory request and limit: dfuse memory follows
// its event queue count, not its thread count (ADR-csi-002 appendix A-2).
func MountMemory(args []string, override string) (resource.Quantity, error) {
	if override != "" {
		return resource.ParseQuantity(override)
	}
	q := resource.MustParse(defaultPodMemory)
	if eq := eqCount(args); eq > 1 {
		q.Add(*resource.NewQuantity(int64(eq-1)*perEQMemory, resource.BinarySI))
	}
	return q, nil
}

// eqCount reads --eq-count / -e from dfuse arguments (default 1).
func eqCount(args []string) int {
	for i, a := range args {
		var v string
		switch {
		case strings.HasPrefix(a, "--eq-count="):
			v = strings.TrimPrefix(a, "--eq-count=")
		case (a == "--eq-count" || a == "-e") && i+1 < len(args):
			v = args[i+1]
		case strings.HasPrefix(a, "-e") && len(a) > 2 && !strings.HasPrefix(a, "--"):
			v = a[2:]
		default:
			continue
		}
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 1
}

func (r *PodRunner) podSpec(name string, src FuseSource, mountpoint string, owner types.UID) (*corev1.Pod, error) {
	mem, err := MountMemory(r.Args, r.Memory)
	if err != nil {
		return nil, fmt.Errorf("mount pod memory: %w", err)
	}
	args := []string{"--pool", src.Pool, "--container", src.Container, "--mountpoint", mountpoint, "--foreground"}
	if src.SnapEpoch != "" {
		args = append(args, "--snap-epoch", src.SnapEpoch)
	}
	args = append(args, r.Args...)
	bidir, toCtr := corev1.MountPropagationBidirectional, corev1.MountPropagationHostToContainer
	hostDir, dir := corev1.HostPathDirectoryOrCreate, corev1.HostPathDirectory
	kubelet := strings.TrimSuffix(r.KubeletDir, "/")
	if kubelet == "" {
		kubelet = "/var/lib/kubelet"
	}
	drain := r.DrainWait
	if drain <= 0 {
		drain = defaultDrainWait
	}
	var secrets []corev1.LocalObjectReference
	for _, s := range r.PullSecrets {
		secrets = append(secrets, corev1.LocalObjectReference{Name: s})
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: r.Namespace,
			Labels:          map[string]string{LabelComponent: ComponentMount, LabelManagedBy: "daos-csi", LabelMountNode: nodeLabelValue(r.NodeName), LabelMountPod: "true"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: r.NodeName, UID: owner, Controller: ptr.To(true)}},
			Annotations:     r.extraAnnotations(map[string]string{AnnMountpoint: mountpoint, AnnMountSource: src.String()}),
		},
		Spec: corev1.PodSpec{
			NodeName:          r.NodeName, // no scheduler: it must run here, and at once
			HostNetwork:       true,       // DAOS clients need the host network (operator ADR-002)
			DNSPolicy:         corev1.DNSClusterFirstWithHostNet,
			RestartPolicy:     corev1.RestartPolicyAlways,
			PriorityClassName: r.PriorityClassName,
			ImagePullSecrets:  secrets,
			// stay on the node whatever its taints: the mount serves pods already running there
			Tolerations: []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
			// preStop may wait the whole drain wait; the stop needs its own time after it
			TerminationGracePeriodSeconds: ptr.To(int64((drain + stopGrace) / time.Second)),
			EnableServiceLinks:            ptr.To(false),
			AutomountServiceAccountToken:  ptr.To(false),
			Containers: []corev1.Container{{
				Name:    "dfuse",
				Image:   r.Image,
				Command: append([]string{"/bin/sh", "-c", mountScript, "dfuse-mount", mountpoint}, args...),
				Env:     mountPodEnv(r.Env, r.HungRestart),
				Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{
					Command: []string{"/bin/sh", "-c", drainScript, "dfuse-drain", mountpoint, kubelet + "/pods/", fmt.Sprint(int64(drain / time.Second))},
				}}},
				// Bidirectional propagation and /dev/fuse need it
				SecurityContext: &corev1.SecurityContext{Privileged: ptr.To(true)},
				Resources: corev1.ResourceRequirements{
					// memory request = limit; CPU is requested but not capped, a CPU
					// limit would throttle the volume's I/O
					Requests: corev1.ResourceList{corev1.ResourceMemory: mem, corev1.ResourceCPU: resource.MustParse("100m")},
					Limits:   corev1.ResourceList{corev1.ResourceMemory: mem},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "staging", MountPath: r.StagingDir, MountPropagation: &bidir},
					{Name: "agent", MountPath: agentDirInPod},
					{Name: "dev", MountPath: "/dev"},
					// only to see which pods still bind the mount (preStop)
					{Name: "kubelet", MountPath: kubelet, ReadOnly: true, MountPropagation: &toCtr},
				},
			}},
			Volumes: []corev1.Volume{
				{Name: "staging", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: r.StagingDir, Type: &hostDir}}},
				{Name: "agent", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: r.AgentDir, Type: &dir}}},
				{Name: "dev", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/dev", Type: &dir}}},
				{Name: "kubelet", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: kubelet, Type: &dir}}},
			},
		},
	}, nil
}

// mountPodEnv is the dfuse container's environment: the agent socket, client metrics
// registration off, the hung-restart time when set, then extra NAME=value pairs.
//
// With telemetry on, the node agent tells its clients to publish metrics in SysV shared
// memory and to leave the segments for the agent to remove. The agent runs in the
// host's IPC namespace and the mount pod does not, so it could neither read nor remove
// them, and every dfuse started in the pod would leave some behind. dfuse does not
// override a variable that is already set.
func mountPodEnv(extra []string, hung time.Duration) []corev1.EnvVar {
	env := []corev1.EnvVar{{Name: "DAOS_AGENT_DRPC_DIR", Value: agentDirInPod}, {Name: "D_CLIENT_METRICS_REGISTER", Value: "0"}}
	if hung > 0 {
		env = append(env, corev1.EnvVar{Name: "DFUSE_HUNG_RESTART", Value: fmt.Sprint(int64(hung / time.Second))})
	}
	for _, kv := range extra {
		k, v, _ := strings.Cut(kv, "=")
		env = append(env, corev1.EnvVar{Name: k, Value: v})
	}
	return env
}
