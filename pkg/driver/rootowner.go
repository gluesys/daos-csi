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

// rootOwnerXattr records on the volume root how far the driver got in setting
// its owner: "pending" from before the first change until the last one landed,
// then "done". It lives in the volume, so every node staging the volume sees
// the same state. ("user.daos" is reserved by dfuse.)
const rootOwnerXattr = "user.gluesys.csi.root-owner"

// applyRootOwner sets the owner and mode of the mounted volume root once.
//
//   - marker "done": set before, never touched again, so a later change by a
//     user (sticky bit, another owner) stays.
//   - marker "pending": a stage here or on another node started and did not
//     finish (a chmod or chown failed): apply the values again and finish.
//   - no marker: a new volume while the root is still root:root; a root owned
//     by anyone else (a volume from before the marker, a restored copy) is
//     left alone.
//
// Every node writes the same values from the same volume context, so two
// nodes staging one RWX volume at once end in the same state.
func (d *Driver) applyRootOwner(id, mnt string, o rootOwner) error {
	if o.empty() {
		return nil
	}
	mark, err := d.getxattr(mnt, rootOwnerXattr)
	if err != nil && !errors.Is(err, syscall.ENODATA) {
		return status.Errorf(codes.Internal, "read %s on volume root %s: %v (dfuse needs --multi-user and xattr support)", rootOwnerXattr, mnt, err)
	}
	switch mark {
	case "done":
		return nil
	case "pending":
		klog.InfoS("resuming volume root owner", "volume", id)
	default:
		fi, err := d.stat(mnt)
		if err != nil {
			return status.Errorf(codes.Internal, "stat volume root %s: %v", mnt, err)
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok {
			return status.Errorf(codes.Internal, "stat volume root %s: no owner information", mnt)
		}
		if st.Uid != 0 || st.Gid != 0 {
			return nil // set before, by someone else: leave it
		}
		// XATTR_CREATE: where it is honoured, a node that lost the race gets
		// EEXIST and goes by the other node's marker, so a finished root is not
		// turned back into pending. dfuse 2.8 --multi-user does not honour it
		// (cxl2 gpuq 768: a second create succeeded), so there the race between
		// two first stages remains; both write the same values, and the look
		// again just before chown/chmod still keeps a done root.
		if err := d.setxattr(mnt, rootOwnerXattr, "pending", xattrCreate); err != nil {
			if !errors.Is(err, syscall.EEXIST) {
				return status.Errorf(codes.Internal, "mark volume root %s: %v", mnt, err)
			}
			if mark, err = d.getxattr(mnt, rootOwnerXattr); err != nil {
				return status.Errorf(codes.Internal, "read %s on volume root %s: %v", rootOwnerXattr, mnt, err)
			}
			if mark == "done" {
				return nil
			}
		}
	}
	want := os.FileMode(o.Mode&0o777) | modeBits(o.Mode)
	// Look again right before changing anything: a node that read "pending"
	// and then stalled must not undo what another node finished (and a pod may
	// already have changed) in the meantime. This narrows that window to the
	// two syscalls below; closing it would need a lock across nodes.
	if again, err := d.getxattr(mnt, rootOwnerXattr); err == nil && again == "done" {
		return nil
	}
	if o.UID >= 0 || o.GID >= 0 {
		if err := d.chown(mnt, int(o.UID), int(o.GID)); err != nil {
			return status.Errorf(codes.Internal, "chown volume root %s to %d:%d: %v (dfuse needs --multi-user to change owners)", mnt, o.UID, o.GID, err)
		}
	}
	if o.Mode >= 0 {
		// after chown: chown clears set-id bits the mode may ask for
		if err := d.chmod(mnt, want); err != nil {
			return status.Errorf(codes.Internal, "chmod volume root %s to %04o: %v", mnt, o.Mode, err)
		}
	}
	if err := d.setxattr(mnt, rootOwnerXattr, "done", 0); err != nil {
		return status.Errorf(codes.Internal, "mark volume root %s done: %v", mnt, err)
	}
	klog.InfoS("set volume root owner", "volume", id, "uid", o.UID, "gid", o.GID, "mode", fmt.Sprintf("%04o", o.Mode))
	return nil
}

// getXattr reads a small string xattr.
func getXattr(path, name string) (string, error) {
	buf := make([]byte, 64)
	n, err := syscall.Getxattr(path, name, buf)
	if err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

// xattrCreate is XATTR_CREATE from <sys/xattr.h>: fail with EEXIST if the name is set.
const xattrCreate = 0x1

func setXattr(path, name, value string, flags int) error {
	return syscall.Setxattr(path, name, []byte(value), flags)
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
