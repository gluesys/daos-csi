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
	"strconv"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

// Volume root owner. A new container's root directory belongs to root (0:0,
// 0755), so a pod that runs as an account UID can read it but not write it.
// The StorageClass (and, when it allows, the PVC) names the owner and mode;
// the node plugin applies them through dfuse when it stages the volume, and
// only while the root still belongs to root:root, so it never undoes an owner
// someone set later and a volume restored from a snapshot keeps the owner it
// was copied with.
const (
	ParamRootUID  = "rootUID"  // numeric uid of the volume root
	ParamRootGID  = "rootGID"  // numeric gid of the volume root
	ParamRootMode = "rootMode" // octal mode of the volume root, e.g. 0770
	// ParamRootOwnerFromPVC "true" lets the PVC's annotations below set or
	// override the three values; without it they are ignored.
	ParamRootOwnerFromPVC = "rootOwnerFromPVC"

	AnnotationRootUID  = "csi.daos.gluesys.com/root-uid"
	AnnotationRootGID  = "csi.daos.gluesys.com/root-gid"
	AnnotationRootMode = "csi.daos.gluesys.com/root-mode"

	// set by csi-provisioner --extra-create-metadata
	paramPVCName      = "csi.storage.k8s.io/pvc/name"
	paramPVCNamespace = "csi.storage.k8s.io/pvc/namespace"
)

// rootOwner is what the volume context carries to the node plugin.
type rootOwner struct {
	UID, GID int64 // -1 = leave as is
	Mode     int64 // -1 = leave as is
}

func (o rootOwner) empty() bool { return o.UID < 0 && o.GID < 0 && o.Mode < 0 }

func (o rootOwner) context(vc map[string]string) {
	if o.UID >= 0 {
		vc[ParamRootUID] = strconv.FormatInt(o.UID, 10)
	}
	if o.GID >= 0 {
		vc[ParamRootGID] = strconv.FormatInt(o.GID, 10)
	}
	if o.Mode >= 0 {
		vc[ParamRootMode] = fmt.Sprintf("%04o", o.Mode)
	}
}

func parseID(name, v string) (int64, error) {
	if v == "" {
		return -1, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 || n > 1<<31-1 {
		return 0, fmt.Errorf("%s must be a numeric id 0..2147483647: %q", name, v)
	}
	return n, nil
}

func parseMode(name, v string) (int64, error) {
	if v == "" {
		return -1, nil
	}
	n, err := strconv.ParseInt(v, 8, 64)
	if err != nil || n < 0 || n > 0o7777 {
		return 0, fmt.Errorf("%s must be an octal mode 0000..7777: %q", name, v)
	}
	return n, nil
}

// rootOwnerFrom reads the StorageClass parameters and, when the StorageClass
// allows it, the PVC annotations (they win). annotations is called only then.
func rootOwnerFrom(p map[string]string, annotations func() (map[string]string, error)) (rootOwner, error) {
	vals := map[string]string{ParamRootUID: p[ParamRootUID], ParamRootGID: p[ParamRootGID], ParamRootMode: p[ParamRootMode]}
	if v := p[ParamRootOwnerFromPVC]; v != "" && v != "true" && v != "false" {
		return rootOwner{}, fmt.Errorf("%s must be true or false: %q", ParamRootOwnerFromPVC, v)
	}
	if p[ParamRootOwnerFromPVC] == "true" {
		a, err := annotations()
		if err != nil {
			return rootOwner{}, err
		}
		for k, ann := range map[string]string{ParamRootUID: AnnotationRootUID, ParamRootGID: AnnotationRootGID, ParamRootMode: AnnotationRootMode} {
			if v, ok := a[ann]; ok {
				vals[k] = v
			}
		}
	}
	var o rootOwner
	var err error
	if o.UID, err = parseID(ParamRootUID, vals[ParamRootUID]); err != nil {
		return o, err
	}
	if o.GID, err = parseID(ParamRootGID, vals[ParamRootGID]); err != nil {
		return o, err
	}
	if o.Mode, err = parseMode(ParamRootMode, vals[ParamRootMode]); err != nil {
		return o, err
	}
	return o, nil
}

// rootOwnerOf reads the node side's copy back out of the volume context.
func rootOwnerOf(vc map[string]string) (rootOwner, error) {
	var o rootOwner
	var err error
	if o.UID, err = parseID(ParamRootUID, vc[ParamRootUID]); err != nil {
		return o, err
	}
	if o.GID, err = parseID(ParamRootGID, vc[ParamRootGID]); err != nil {
		return o, err
	}
	o.Mode, err = parseMode(ParamRootMode, vc[ParamRootMode])
	return o, err
}

// pvcAnnotations is the controller's lookup for rootOwnerFrom.
func (d *Driver) pvcAnnotations(ctx context.Context, p map[string]string) func() (map[string]string, error) {
	return func() (map[string]string, error) {
		ns, name := p[paramPVCNamespace], p[paramPVCName]
		if ns == "" || name == "" {
			return nil, fmt.Errorf("%s=true needs csi-provisioner --extra-create-metadata (no PVC name in the request)", ParamRootOwnerFromPVC)
		}
		a, err := d.cfg.Containers.PVCAnnotations(ctx, ns, name)
		if err != nil {
			return nil, fmt.Errorf("read PVC %s/%s: %v", ns, name, err)
		}
		return a, nil
	}
}

// applyRootOwner sets the owner and mode of the mounted volume root while it
// still belongs to root:root.
func (d *Driver) applyRootOwner(id, mnt string, o rootOwner) error {
	if o.empty() {
		return nil
	}
	fi, err := d.stat(mnt)
	if err != nil {
		return status.Errorf(codes.Internal, "stat volume root %s: %v", mnt, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return status.Errorf(codes.Internal, "stat volume root %s: no owner information", mnt)
	}
	want := os.FileMode(o.Mode&0o777) | modeBits(o.Mode)
	setID := os.ModeSetuid | os.ModeSetgid | os.ModeSticky
	if st.Uid != 0 || st.Gid != 0 {
		// Set before, by us or by someone else: leave it -- except the one state
		// this function can leave behind: our owner and permission bits with the
		// set-id bits the chown below dropped and a failed chmod did not restore.
		if o.Mode >= 0 && o.ownedBy(st) && fi.Mode().Perm() == want.Perm() && fi.Mode()&setID != want&setID {
			if err := d.chmod(mnt, want); err != nil {
				return status.Errorf(codes.Internal, "chmod volume root %s to %04o: %v", mnt, o.Mode, err)
			}
		}
		return nil
	}
	// The mode goes first, while the root still belongs to root:root: until the
	// chown lands, every node that stages this volume sees root:root and applies
	// the same values, so a failure on one node leaves nothing another node would
	// take as done. Nothing is rolled back.
	if o.Mode >= 0 {
		if err := d.chmod(mnt, want); err != nil {
			return status.Errorf(codes.Internal, "chmod volume root %s to %04o: %v", mnt, o.Mode, err)
		}
	}
	if o.UID >= 0 || o.GID >= 0 {
		if err := d.chown(mnt, int(o.UID), int(o.GID)); err != nil {
			return status.Errorf(codes.Internal, "chown volume root %s to %d:%d: %v (dfuse needs --multi-user to change owners)", mnt, o.UID, o.GID, err)
		}
		// a chown may clear the set-id bits the mode asks for
		if o.Mode >= 0 && want&setID != 0 {
			if fi, err := d.stat(mnt); err != nil || fi.Mode()&setID != want&setID {
				if err := d.chmod(mnt, want); err != nil {
					return status.Errorf(codes.Internal, "chmod volume root %s to %04o after chown: %v", mnt, o.Mode, err)
				}
			}
		}
	}
	klog.InfoS("set volume root owner", "volume", id, "uid", o.UID, "gid", o.GID, "mode", fmt.Sprintf("%04o", o.Mode))
	return nil
}

// ownedBy reports whether the root has exactly the owner this would set.
func (o rootOwner) ownedBy(st *syscall.Stat_t) bool {
	if o.UID < 0 && o.GID < 0 {
		return false
	}
	return (o.UID < 0 || uint32(o.UID) == st.Uid) && (o.GID < 0 || uint32(o.GID) == st.Gid)
}

// modeBits maps the set-id and sticky bits of a numeric mode to os.FileMode.
func modeBits(m int64) os.FileMode {
	var f os.FileMode
	if m&0o4000 != 0 {
		f |= os.ModeSetuid
	}
	if m&0o2000 != 0 {
		f |= os.ModeSetgid
	}
	if m&0o1000 != 0 {
		f |= os.ModeSticky
	}
	return f
}
