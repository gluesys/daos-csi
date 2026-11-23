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
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCreateVolumeRootOwnerFromStorageClass(t *testing.T) {
	ctx := context.Background()
	d := newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	resp, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-o", VolumeCapabilities: []*csi.VolumeCapability{rwx()},
		Parameters: map[string]string{ParamPool: "kv", ParamRootUID: "1001", ParamRootGID: "100", ParamRootMode: "770"}})
	if err != nil {
		t.Fatal(err)
	}
	vc := resp.Volume.VolumeContext
	if vc[ParamRootUID] != "1001" || vc[ParamRootGID] != "100" || vc[ParamRootMode] != "0770" {
		t.Fatalf("volume context: %v", vc)
	}
	// nothing asked, nothing carried
	resp, err = d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-p", VolumeCapabilities: []*csi.VolumeCapability{rwx()},
		Parameters: map[string]string{ParamPool: "kv"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{ParamRootUID, ParamRootGID, ParamRootMode} {
		if _, ok := resp.Volume.VolumeContext[k]; ok {
			t.Fatalf("%s in %v", k, resp.Volume.VolumeContext)
		}
	}
}

func TestCreateVolumeRootOwnerFromPVC(t *testing.T) {
	ctx := context.Background()
	crs := newFakeCRs()
	crs.pvcAnnotations["team/data"] = map[string]string{AnnotationRootUID: "2001", AnnotationRootMode: "0700", "other": "x"}
	d := newTestDriver(t, crs, newFakeFuse(), newFakeMounts())
	params := map[string]string{ParamPool: "kv", ParamRootUID: "1001", ParamRootGID: "100",
		paramPVCNamespace: "team", paramPVCName: "data"}

	// not allowed by the StorageClass: the annotations are not even read
	params[ParamRootOwnerFromPVC] = "false"
	resp, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-a", VolumeCapabilities: []*csi.VolumeCapability{rwx()}, Parameters: params})
	if err != nil {
		t.Fatal(err)
	}
	if vc := resp.Volume.VolumeContext; vc[ParamRootUID] != "1001" || vc[ParamRootMode] != "" {
		t.Fatalf("annotations used without %s: %v", ParamRootOwnerFromPVC, vc)
	}

	// allowed: annotations win, the StorageClass fills the rest
	params[ParamRootOwnerFromPVC] = "true"
	resp, err = d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-b", VolumeCapabilities: []*csi.VolumeCapability{rwx()}, Parameters: params})
	if err != nil {
		t.Fatal(err)
	}
	if vc := resp.Volume.VolumeContext; vc[ParamRootUID] != "2001" || vc[ParamRootGID] != "100" || vc[ParamRootMode] != "0700" {
		t.Fatalf("volume context: %v", vc)
	}

	cases := map[string]map[string]string{
		"bad annotation": {ParamPool: "kv", ParamRootOwnerFromPVC: "true", paramPVCNamespace: "team", paramPVCName: "bad"},
		"no pvc":         {ParamPool: "kv", ParamRootOwnerFromPVC: "true", paramPVCNamespace: "team", paramPVCName: "missing"},
		"no metadata":    {ParamPool: "kv", ParamRootOwnerFromPVC: "true"},
		"bad switch":     {ParamPool: "kv", ParamRootOwnerFromPVC: "yes"},
		"bad uid":        {ParamPool: "kv", ParamRootUID: "-1"},
		"uid name":       {ParamPool: "kv", ParamRootUID: "alice"},
		"bad gid":        {ParamPool: "kv", ParamRootGID: "4294967296"},
		"bad mode":       {ParamPool: "kv", ParamRootMode: "0778"},
		"mode too big":   {ParamPool: "kv", ParamRootMode: "17777"},
	}
	crs.pvcAnnotations["team/bad"] = map[string]string{AnnotationRootUID: "root"}
	for name, p := range cases {
		_, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-x", VolumeCapabilities: []*csi.VolumeCapability{rwx()}, Parameters: p})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: got %v, want InvalidArgument", name, err)
		}
	}
}

// ownedStat fakes the volume root's owner.
type ownedStat struct {
	os.FileInfo
	uid, gid uint32
	mode     os.FileMode
}

func (s ownedStat) Sys() any          { return &syscall.Stat_t{Uid: s.uid, Gid: s.gid} }
func (s ownedStat) Mode() os.FileMode { return s.mode }

type rootCalls struct {
	uid, gid int
	mode     os.FileMode
	chowned  bool
	chmodded bool
}

func withRoot(d *Driver, uid, gid uint32, calls *rootCalls, chownErr error) {
	xattrs := map[string]string{}
	d.getxattr = func(_, n string) (string, error) {
		if v, ok := xattrs[n]; ok {
			return v, nil
		}
		return "", syscall.ENODATA
	}
	d.setxattr = func(_, n, v string, flags int) error {
		if _, ok := xattrs[n]; ok && flags == xattrCreate {
			return syscall.EEXIST
		}
		xattrs[n] = v
		return nil
	}
	d.stat = func(string) (os.FileInfo, error) { return ownedStat{uid: uid, gid: gid}, nil }
	d.chown = func(_ string, u, g int) error {
		if chownErr != nil {
			return chownErr
		}
		calls.uid, calls.gid, calls.chowned = u, g, true
		return nil
	}
	d.chmod = func(_ string, m os.FileMode) error {
		calls.mode, calls.chmodded = m, true
		return nil
	}
}

func stageReq(vc map[string]string, c *csi.VolumeCapability) *csi.NodeStageVolumeRequest {
	base := map[string]string{ctxPool: "kv", ctxContainer: "c1"}
	for k, v := range vc {
		base[k] = v
	}
	return &csi.NodeStageVolumeRequest{VolumeId: "pvc-1", StagingTargetPath: "/kubelet/globalmount", VolumeCapability: c, VolumeContext: base}
}

func TestNodeStageSetsRootOwnerOnce(t *testing.T) {
	ctx := context.Background()
	owner := map[string]string{ParamRootUID: "1001", ParamRootGID: "100", ParamRootMode: "2770"}

	// a new volume: root:root -> set
	d := newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	var calls rootCalls
	withRoot(d, 0, 0, &calls, nil)
	if _, err := d.NodeStageVolume(ctx, stageReq(owner, rwx())); err != nil {
		t.Fatal(err)
	}
	if !calls.chowned || calls.uid != 1001 || calls.gid != 100 || !calls.chmodded || calls.mode != 0o770|os.ModeSetgid {
		t.Fatalf("calls: %+v", calls)
	}

	// owner already set (by us earlier, a user, or a restored copy): left alone
	d = newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	calls = rootCalls{}
	withRoot(d, 1001, 100, &calls, nil)
	if _, err := d.NodeStageVolume(ctx, stageReq(owner, rwx())); err != nil {
		t.Fatal(err)
	}
	if calls.chowned || calls.chmodded {
		t.Fatalf("changed an owned root: %+v", calls)
	}

	// only a mode: no chown
	d = newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	calls = rootCalls{}
	withRoot(d, 0, 0, &calls, nil)
	if _, err := d.NodeStageVolume(ctx, stageReq(map[string]string{ParamRootMode: "0777"}, rwx())); err != nil {
		t.Fatal(err)
	}
	if calls.chowned || calls.mode != 0o777 {
		t.Fatalf("calls: %+v", calls)
	}

	// read-only stage and snapshot view: not touched
	for name, req := range map[string]*csi.NodeStageVolumeRequest{
		"read-only": stageReq(owner, rox()),
		"snapshot":  stageReq(map[string]string{ParamRootUID: "1001", ctxSnapEpoch: "1234"}, rox()),
	} {
		d = newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
		calls = rootCalls{}
		withRoot(d, 0, 0, &calls, nil)
		if _, err := d.NodeStageVolume(ctx, req); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if calls.chowned || calls.chmodded {
			t.Fatalf("%s: %+v", name, calls)
		}
	}

	// dfuse without --multi-user refuses chown: stage fails and says why
	d = newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	calls = rootCalls{}
	withRoot(d, 0, 0, &calls, errors.New("operation not permitted"))
	_, err := d.NodeStageVolume(ctx, stageReq(owner, rwx()))
	if status.Code(err) != codes.Internal {
		t.Fatalf("chown failure: %v", err)
	}

	// One root shared by two nodes (an RWX volume staged on both): owner, mode
	// and the progress xattr live in the volume. The chown clears the set-id
	// bits, as Linux does.
	type sharedRoot struct {
		st         ownedStat
		mark       string
		failChmods int
		chmods     int
		failMark   bool
		staleRead  int // getxattr calls that still answer "no marker"
	}
	attach := func(d *Driver, r *sharedRoot) {
		d.stat = func(string) (os.FileInfo, error) { return r.st, nil }
		d.getxattr = func(_, n string) (string, error) {
			if r.staleRead > 0 {
				r.staleRead--
				return "", syscall.ENODATA
			}
			if n != rootOwnerXattr || r.mark == "" {
				return "", syscall.ENODATA
			}
			return r.mark, nil
		}
		d.setxattr = func(_, n, v string, flags int) error {
			if r.failMark {
				return errors.New("operation not supported")
			}
			if flags == xattrCreate && r.mark != "" {
				return syscall.EEXIST
			}
			r.mark = v
			return nil
		}
		d.chown = func(_ string, u, g int) error {
			r.st.uid, r.st.gid = uint32(u), uint32(g)
			r.st.mode &^= os.ModeSetuid | os.ModeSetgid
			return nil
		}
		d.chmod = func(_ string, m os.FileMode) error {
			r.chmods++
			if r.failChmods > 0 {
				r.failChmods--
				return errors.New("input/output error")
			}
			r.st.mode = m
			return nil
		}
	}
	wantMode := 0o770 | os.ModeSetgid
	node := func(r *sharedRoot) *Driver {
		d := newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
		attach(d, r)
		return d
	}

	// node A: the chown lands, the chmod fails; the marker stays "pending"
	root := &sharedRoot{st: ownedStat{mode: 0o755}, failChmods: 1}
	a, b := node(root), node(root)
	_, err = a.NodeStageVolume(ctx, stageReq(owner, rwx()))
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "chmod volume root") {
		t.Fatalf("chmod failure: %v", err)
	}
	if root.mark != "pending" || root.st.uid != 1001 {
		t.Fatalf("after A's failure: mark %q owner %d", root.mark, root.st.uid)
	}
	// node B stages the same volume: an owned root, but pending, so B finishes
	if _, err := b.NodeStageVolume(ctx, stageReq(owner, rwx())); err != nil {
		t.Fatalf("node B: %v", err)
	}
	if root.mark != "done" || root.st.uid != 1001 || root.st.gid != 100 || root.st.mode != wantMode {
		t.Fatalf("node B: mark %q %d:%d %v", root.mark, root.st.uid, root.st.gid, root.st.mode)
	}
	// A's retry finds "done" and does nothing
	n := root.chmods
	if _, err := a.NodeStageVolume(ctx, stageReq(owner, rwx())); err != nil || root.chmods != n || root.st.mode != wantMode {
		t.Fatalf("node A retry: %v, chmods %d->%d, mode %v", err, n, root.chmods, root.st.mode)
	}

	// done, then a user adds the sticky bit: a stage on another node keeps it
	root = &sharedRoot{st: ownedStat{mode: 0o755}}
	world := map[string]string{ParamRootUID: "1001", ParamRootGID: "100", ParamRootMode: "0777"}
	if _, err := node(root).NodeStageVolume(ctx, stageReq(world, rwx())); err != nil || root.st.mode != 0o777 {
		t.Fatalf("first stage: %v %v", err, root.st.mode)
	}
	root.st.mode = 0o777 | os.ModeSticky
	n = root.chmods
	if _, err := node(root).NodeStageVolume(ctx, stageReq(world, rwx())); err != nil || root.chmods != n || root.st.mode != 0o777|os.ModeSticky {
		t.Fatalf("second node changed a finished root: %v, chmods %d->%d, mode %v", err, n, root.chmods, root.st.mode)
	}

	// a node that read "no marker, root:root" just before another node finished
	// (and a user then added the sticky bit) loses the create race and leaves it
	root = &sharedRoot{st: ownedStat{mode: 0o755}}
	if _, err := node(root).NodeStageVolume(ctx, stageReq(world, rwx())); err != nil {
		t.Fatal(err)
	}
	root.st = ownedStat{mode: 0o777 | os.ModeSticky} // the stale view: stat still says root:root
	root.staleRead = 1
	n = root.chmods
	if _, err := node(root).NodeStageVolume(ctx, stageReq(world, rwx())); err != nil || root.chmods != n || root.mark != "done" {
		t.Fatalf("late node: %v, chmods %d->%d, mark %q", err, n, root.chmods, root.mark)
	}

	// a node that read "pending" and stalled while another node finished (and a
	// user added the sticky bit) looks again before changing anything
	root = &sharedRoot{st: ownedStat{uid: 1001, gid: 100, mode: 0o777 | os.ModeSticky}, mark: "pending"}
	late := node(root)
	get := late.getxattr
	reads := 0
	late.getxattr = func(p, n string) (string, error) {
		reads++
		if reads == 2 {
			root.mark = "done" // the other node finished between our two reads
		}
		return get(p, n)
	}
	n = root.chmods
	if _, err := late.NodeStageVolume(ctx, stageReq(world, rwx())); err != nil || root.chmods != n || root.st.mode != 0o777|os.ModeSticky {
		t.Fatalf("stalled node: %v, chmods %d->%d, mode %v", err, n, root.chmods, root.st.mode)
	}

	// an owned root with no marker (a volume from before the marker, someone
	// else's owner) is left alone
	root = &sharedRoot{st: ownedStat{uid: 1001, gid: 100, mode: 0o700}}
	if _, err := node(root).NodeStageVolume(ctx, stageReq(owner, rwx())); err != nil || root.st.mode != 0o700 || root.mark != "" {
		t.Fatalf("owned root changed: %v %v %q", err, root.st.mode, root.mark)
	}

	// the marker cannot be written: the stage fails before changing anything
	root = &sharedRoot{st: ownedStat{mode: 0o755}, failMark: true}
	if _, err := node(root).NodeStageVolume(ctx, stageReq(owner, rwx())); status.Code(err) != codes.Internal || root.st.uid != 0 || root.chmods != 0 {
		t.Fatalf("unmarkable root: %v, owner %d, chmods %d", err, root.st.uid, root.chmods)
	}

	// a bad value in the context (hand-made static PV) is the caller's error
	d = newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	if _, err := d.NodeStageVolume(ctx, stageReq(map[string]string{ParamRootUID: "x"}, rwx())); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad context: %v", err)
	}
}
