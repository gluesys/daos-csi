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
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/util/retry"
)

// The driver reads and writes the operator's CRDs as unstructured objects so
// it has no build dependency on exastor/daos-operator (a private module). The
// field names below are the API contract with daos.gluesys.com/v1alpha1.
var (
	gvrContainer = schema.GroupVersionResource{Group: "daos.gluesys.com", Version: "v1alpha1", Resource: "daoscontainers"}
	gvrPool      = schema.GroupVersionResource{Group: "daos.gluesys.com", Version: "v1alpha1", Resource: "daospools"}
	gvrSnapshot  = schema.GroupVersionResource{Group: "daos.gluesys.com", Version: "v1alpha1", Resource: "daoscontainersnapshots"}
	gvrPV        = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}
	gvrPVC       = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
)

const (
	// LabelVolume marks DaosContainers owned by this driver (value = volume id).
	LabelVolume = "csi.daos.gluesys.com/volume"
	// AnnotationCapacity records the requested size so a retry with a different
	// size can be rejected (CSI idempotency rule); DAOS itself has no per-container quota.
	AnnotationCapacity = "csi.daos.gluesys.com/capacity-bytes"
	// AnnotationDestroyApproved is the operator's gate for actually destroying the
	// DAOS container when the CR is deleted; a PV delete (reclaimPolicy Delete) is
	// exactly that decision, made by the storage admin through the StorageClass.
	AnnotationDestroyApproved = "daos.gluesys.com/destroy-approved"
)

// ContainerSpec is what CreateVolume writes.
type ContainerSpec struct {
	Namespace, Name string
	PoolRef         string
	Label           string
	Type            string
	FileOclass      string
	DirOclass       string
	ChunkSize       int64
	RedundancyFac   *int32
	Checksum        string
	Properties      map[string]string
	VolumeID        string
	Labels          map[string]string
	CapacityBytes   int64
	// SpaceLimitBytes, when > 0, becomes spec.spaceLimit (container quota,
	// enforced by the extended edition of DAOS only).
	SpaceLimitBytes int64
	// RestoreFrom names a DaosContainerSnapshot in Namespace the operator copies
	// into the new container before it is Ready (spec.restoreFrom).
	RestoreFrom string
}

// ContainerStatus is what the driver reads back.
type ContainerStatus struct {
	Exists   bool
	UUID     string
	PoolUUID string
	Ready    bool
	Message  string // Ready condition message
	Reason   string
	// CapacityBytes is what the volume was created with (annotation), 0 if unknown.
	CapacityBytes int64
	// PoolRef and Label locate the container for a volume restored from a snapshot.
	PoolRef, Label string
	// SpaceLimitBytes is spec.spaceLimit (0 = none); AppliedSpaceLimit is what
	// daos-operator last set in DAOS (status.appliedSpaceLimit, -1 = never).
	SpaceLimitBytes, AppliedSpaceLimit int64
	// SpaceLimitReason is the reason of condition SpaceLimit (Applied,
	// ApplyFailed, Unsupported), "" when absent or older than the spec.
	SpaceLimitReason, SpaceLimitMessage string
}

// SnapshotStatus is the subset of a DaosContainerSnapshot the driver needs.
type SnapshotStatus struct {
	Exists        bool
	ContainerRef  string
	Ready         bool
	Epoch         string
	ContainerUUID string
	PoolUUID      string
	// CreationTime is when DAOS took it, or when the object was created until then.
	CreationTime time.Time
	Reason       string
	Message      string
	// Volumes are the read-only volumes recorded on it (RefSnapshotVolume).
	Volumes []string
}

// LabelSnapshot marks DaosContainerSnapshots created by this driver (value = snapshot id).
const LabelSnapshot = "csi.daos.gluesys.com/snapshot"

// PoolStatus is the subset of DaosPool the driver needs.
type PoolStatus struct {
	Exists    bool
	UUID      string
	Label     string
	SystemRef string
	FreeBytes int64
}

// ContainerClient abstracts the CRD access for tests.
type ContainerClient interface {
	CreateContainer(ctx context.Context, spec ContainerSpec) error
	GetContainer(ctx context.Context, ns, name string) (*ContainerStatus, error)
	DeleteContainer(ctx context.Context, ns, name string, destroy bool) error
	GetPool(ctx context.Context, name string) (*PoolStatus, error)
	// CreateSnapshot makes a DaosContainerSnapshot of DaosContainer containerRef.
	CreateSnapshot(ctx context.Context, ns, name, containerRef string) error
	GetSnapshot(ctx context.Context, ns, name string) (*SnapshotStatus, error)
	// DeleteSnapshot deletes it with the operator's destroy approval set. It
	// returns ErrSnapshotInUse, and deletes nothing, when a read-only volume is
	// recorded on it: the check, the approval and the delete are one optimistic
	// transition, so a volume recorded meanwhile stops the delete.
	DeleteSnapshot(ctx context.Context, ns, name string) error
	// VolumesOfSnapshot lists the PVs of this driver mounting that snapshot.
	VolumesOfSnapshot(ctx context.Context, driver, containerUUID, epoch string) ([]string, error)
	// ExpandContainer records the new size on the DaosContainer (and its
	// spec.spaceLimit, if it has one); false when there is no such container.
	ExpandContainer(ctx context.Context, ns, name string, bytes int64) (bool, error)

	// RefSnapshotVolume records (add) or drops the read-only volume vol on the
	// snapshot, so the snapshot knows it is in use before the PV exists. Adding
	// fails with ErrSnapshotDeleting once the snapshot is being deleted.
	RefSnapshotVolume(ctx context.Context, ns, name, vol string, add bool) error
	// SnapshotOfVolume finds the snapshot read-only volume vol was made from.
	SnapshotOfVolume(ctx context.Context, vol string) (ns, name string, err error)
	// PVCAnnotations returns the annotations of PVC ns/name (volume root owner).
	PVCAnnotations(ctx context.Context, ns, name string) (map[string]string, error)
}

// ErrSnapshotInUse: DeleteSnapshot found a read-only volume recorded on the snapshot.
var ErrSnapshotInUse = errors.New("snapshot has read-only volumes recorded on it")

// ErrSnapshotDeleting: RefSnapshotVolume(add) on a snapshot being deleted.
var ErrSnapshotDeleting = errors.New("snapshot is being deleted")

// volumeRefPrefix + volume name is the annotation that records a read-only
// volume on its snapshot (see RefSnapshotVolume).
const volumeRefPrefix = "csi.daos.gluesys.com/volume."

// volumeRefKey is that annotation for vol; names too long for an annotation
// key are hashed.
func volumeRefKey(vol string) string {
	if len(vol) <= 63-len("volume.") {
		return volumeRefPrefix + vol
	}
	h := sha256.Sum256([]byte(vol))
	return volumeRefPrefix + "h-" + hex.EncodeToString(h[:16])
}

// DynamicClient is the real ContainerClient.
type DynamicClient struct{ Dyn dynamic.Interface }

func (c *DynamicClient) CreateContainer(ctx context.Context, s ContainerSpec) error {
	spec := map[string]any{"poolRef": s.PoolRef}
	if s.Label != "" {
		spec["label"] = s.Label
	}
	if s.Type != "" {
		spec["type"] = s.Type
	}
	if s.FileOclass != "" {
		spec["fileOclass"] = s.FileOclass
	}
	if s.DirOclass != "" {
		spec["dirOclass"] = s.DirOclass
	}
	if s.ChunkSize > 0 {
		spec["chunkSize"] = s.ChunkSize
	}
	if s.RedundancyFac != nil {
		spec["redundancyFactor"] = int64(*s.RedundancyFac)
	}
	if s.Checksum != "" {
		spec["checksum"] = s.Checksum
	}
	if len(s.Properties) > 0 {
		p := map[string]any{}
		for k, v := range s.Properties {
			p[k] = v
		}
		spec["properties"] = p
	}
	if s.SpaceLimitBytes > 0 {
		spec["spaceLimit"] = strconv.FormatInt(s.SpaceLimitBytes, 10)
	}
	if s.RestoreFrom != "" {
		spec["restoreFrom"] = map[string]any{"snapshotRef": s.RestoreFrom}
	}
	labels := map[string]any{LabelVolume: s.VolumeID, "app.kubernetes.io/managed-by": "daos-csi"}
	for k, v := range s.Labels {
		labels[k] = v
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvrContainer.Group + "/" + gvrContainer.Version, "kind": "DaosContainer",
		"metadata": map[string]any{"name": s.Name, "namespace": s.Namespace, "labels": labels,
			"annotations": map[string]any{AnnotationCapacity: strconv.FormatInt(s.CapacityBytes, 10)}},
		"spec": spec,
	}}
	_, err := c.Dyn.Resource(gvrContainer).Namespace(s.Namespace).Create(ctx, obj, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (c *DynamicClient) PVCAnnotations(ctx context.Context, ns, name string) (map[string]string, error) {
	u, err := c.Dyn.Resource(gvrPVC).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return u.GetAnnotations(), nil
}

func (c *DynamicClient) GetContainer(ctx context.Context, ns, name string) (*ContainerStatus, error) {
	u, err := c.Dyn.Resource(gvrContainer).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return &ContainerStatus{}, nil
	}
	if err != nil {
		return nil, err
	}
	st := &ContainerStatus{Exists: true}
	st.UUID, _, _ = unstructured.NestedString(u.Object, "status", "uuid")
	st.PoolUUID, _, _ = unstructured.NestedString(u.Object, "status", "poolUUID")
	st.Ready, _, _ = unstructured.NestedBool(u.Object, "status", "ready")
	st.PoolRef, _, _ = unstructured.NestedString(u.Object, "spec", "poolRef")
	st.Label, _, _ = unstructured.NestedString(u.Object, "spec", "label")
	if st.Label == "" {
		st.Label = name
	}
	if v := u.GetAnnotations()[AnnotationCapacity]; v != "" {
		st.CapacityBytes, _ = strconv.ParseInt(v, 10, 64)
	}
	st.SpaceLimitBytes = nestedQuantity(u.Object, "spec", "spaceLimit")
	st.AppliedSpaceLimit = -1
	if v, ok, _ := unstructured.NestedFieldNoCopy(u.Object, "status", "appliedSpaceLimit"); ok {
		switch n := v.(type) {
		case int64:
			st.AppliedSpaceLimit = n
		case float64:
			st.AppliedSpaceLimit = int64(n)
		}
	}
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if ok && m["type"] == "Ready" {
			st.Message, _ = m["message"].(string)
			st.Reason, _ = m["reason"].(string)
		}
		if ok && m["type"] == "SpaceLimit" {
			if g, _ := m["observedGeneration"].(int64); g >= u.GetGeneration() {
				st.SpaceLimitReason, _ = m["reason"].(string)
				st.SpaceLimitMessage, _ = m["message"].(string)
			}
		}
	}
	return st, nil
}

func (c *DynamicClient) DeleteContainer(ctx context.Context, ns, name string, destroy bool) error {
	res := c.Dyn.Resource(gvrContainer).Namespace(ns)
	if destroy {
		u, err := res.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		ann := u.GetAnnotations()
		if ann[AnnotationDestroyApproved] != "true" {
			if ann == nil {
				ann = map[string]string{}
			}
			ann[AnnotationDestroyApproved] = "true"
			u.SetAnnotations(ann)
			if _, err := res.Update(ctx, u, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	err := res.Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// ExpandContainer only ever grows: a late retry of an earlier, smaller request
// leaves a larger size (and limit) as it is. Read, compare and write happen in
// one conflict-retried step.
func (c *DynamicClient) ExpandContainer(ctx context.Context, ns, name string, bytes int64) (bool, error) {
	res := c.Dyn.Resource(gvrContainer).Namespace(ns)
	found := true
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := res.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			found = false
			return nil
		}
		if err != nil {
			return err
		}
		changed := false
		ann := u.GetAnnotations()
		if ann == nil {
			ann = map[string]string{}
		}
		if cur, _ := strconv.ParseInt(ann[AnnotationCapacity], 10, 64); bytes > cur {
			ann[AnnotationCapacity] = strconv.FormatInt(bytes, 10)
			u.SetAnnotations(ann)
			changed = true
		}
		if _, has, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "spaceLimit"); has && bytes > nestedQuantity(u.Object, "spec", "spaceLimit") {
			if err := unstructured.SetNestedField(u.Object, strconv.FormatInt(bytes, 10), "spec", "spaceLimit"); err != nil {
				return err
			}
			changed = true
		}
		if !changed {
			return nil
		}
		_, err = res.Update(ctx, u, metav1.UpdateOptions{})
		return err
	})
	return found, err
}

// nestedQuantity reads a resource.Quantity field (int or string) as bytes; 0 when absent.
func nestedQuantity(obj map[string]any, fields ...string) int64 {
	v, ok, _ := unstructured.NestedFieldNoCopy(obj, fields...)
	if !ok {
		return 0
	}
	switch n := v.(type) {
	case int64:
		return n
	case float64:
		return int64(n)
	case string:
		if q, err := resource.ParseQuantity(n); err == nil {
			return q.Value()
		}
	}
	return 0
}

func (c *DynamicClient) GetPool(ctx context.Context, name string) (*PoolStatus, error) {
	u, err := c.Dyn.Resource(gvrPool).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return &PoolStatus{}, nil
	}
	if err != nil {
		return nil, err
	}
	p := &PoolStatus{Exists: true}
	p.UUID, _, _ = unstructured.NestedString(u.Object, "status", "uuid")
	p.Label, _, _ = unstructured.NestedString(u.Object, "status", "label")
	p.SystemRef, _, _ = unstructured.NestedString(u.Object, "spec", "systemRef")
	p.FreeBytes, _, _ = unstructured.NestedInt64(u.Object, "status", "freeBytes")
	if p.Label == "" {
		p.Label = name
	}
	return p, nil
}

func (c *DynamicClient) CreateSnapshot(ctx context.Context, ns, name, containerRef string) error {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "daos.gluesys.com/v1alpha1", "kind": "DaosContainerSnapshot",
		"metadata": map[string]any{"name": name, "namespace": ns,
			"labels": map[string]any{LabelSnapshot: name, "app.kubernetes.io/managed-by": "daos-csi"}},
		"spec": map[string]any{"containerRef": containerRef},
	}}
	_, err := c.Dyn.Resource(gvrSnapshot).Namespace(ns).Create(ctx, obj, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (c *DynamicClient) GetSnapshot(ctx context.Context, ns, name string) (*SnapshotStatus, error) {
	u, err := c.Dyn.Resource(gvrSnapshot).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return &SnapshotStatus{}, nil
	}
	if err != nil {
		return nil, err
	}
	st := &SnapshotStatus{Exists: true, CreationTime: u.GetCreationTimestamp().Time}
	st.ContainerRef, _, _ = unstructured.NestedString(u.Object, "spec", "containerRef")
	st.Ready, _, _ = unstructured.NestedBool(u.Object, "status", "ready")
	st.Epoch, _, _ = unstructured.NestedString(u.Object, "status", "epoch")
	st.ContainerUUID, _, _ = unstructured.NestedString(u.Object, "status", "containerUUID")
	st.PoolUUID, _, _ = unstructured.NestedString(u.Object, "status", "poolUUID")
	for k, v := range u.GetAnnotations() {
		if strings.HasPrefix(k, volumeRefPrefix) {
			st.Volumes = append(st.Volumes, v)
		}
	}
	sort.Strings(st.Volumes)
	if v, _, _ := unstructured.NestedString(u.Object, "status", "creationTime"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			st.CreationTime = t
		}
	}
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if ok && m["type"] == "Ready" {
			st.Message, _ = m["message"].(string)
			st.Reason, _ = m["reason"].(string)
		}
	}
	return st, nil
}

func (c *DynamicClient) DeleteSnapshot(ctx context.Context, ns, name string) error {
	res := c.Dyn.Resource(gvrSnapshot).Namespace(ns)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := res.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if u.GetDeletionTimestamp() != nil {
			return nil // already going; refs can no longer be added
		}
		ann := u.GetAnnotations()
		for k := range ann {
			if strings.HasPrefix(k, volumeRefPrefix) {
				return ErrSnapshotInUse
			}
		}
		if ann[AnnotationDestroyApproved] != "true" {
			if ann == nil {
				ann = map[string]string{}
			}
			ann[AnnotationDestroyApproved] = "true"
			u.SetAnnotations(ann)
			// resourceVersion of the read above: a volume recorded since conflicts
			if u, err = res.Update(ctx, u, metav1.UpdateOptions{}); err != nil {
				return err
			}
		}
		// and a volume recorded after the approval changes the resourceVersion
		uid, rv := u.GetUID(), u.GetResourceVersion()
		err = res.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	})
}

func (c *DynamicClient) VolumesOfSnapshot(ctx context.Context, driver, containerUUID, epoch string) ([]string, error) {
	l, err := c.Dyn.Resource(gvrPV).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	var out []string
	for _, pv := range l.Items {
		d, _, _ := unstructured.NestedString(pv.Object, "spec", "csi", "driver")
		attrs, _, _ := unstructured.NestedStringMap(pv.Object, "spec", "csi", "volumeAttributes")
		if d == driver && attrs[ctxSnapEpoch] == epoch && attrs[ctxContUUID] == containerUUID {
			out = append(out, pv.GetName())
		}
	}
	return out, nil
}

func (c *DynamicClient) RefSnapshotVolume(ctx context.Context, ns, name, vol string, add bool) error {
	res := c.Dyn.Resource(gvrSnapshot).Namespace(ns)
	k := volumeRefKey(vol)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := res.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) && !add {
			return nil
		}
		if err != nil {
			return err
		}
		ann := u.GetAnnotations()
		if add && u.GetDeletionTimestamp() != nil {
			return ErrSnapshotDeleting
		}
		if _, has := ann[k]; has == add {
			return nil
		}
		if add {
			if ann == nil {
				ann = map[string]string{}
			}
			ann[k] = vol
		} else {
			delete(ann, k)
		}
		u.SetAnnotations(ann)
		_, err = res.Update(ctx, u, metav1.UpdateOptions{})
		return err
	})
}

func (c *DynamicClient) SnapshotOfVolume(ctx context.Context, vol string) (string, string, error) {
	l, err := c.Dyn.Resource(gvrSnapshot).List(ctx, metav1.ListOptions{}) // also snapshots not made through CSI (pre-provisioned contents)
	if apierrors.IsForbidden(err) || apierrors.IsNotFound(err) {
		// snapshots not enabled (no RBAC for them, or no CRD): no volume can be from one
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	k := volumeRefKey(vol)
	for _, u := range l.Items {
		if _, ok := u.GetAnnotations()[k]; ok {
			return u.GetNamespace(), u.GetName(), nil
		}
	}
	return "", "", nil
}

// String is for logs.
func (s ContainerStatus) String() string {
	return fmt.Sprintf("exists=%t ready=%t uuid=%s reason=%s", s.Exists, s.Ready, s.UUID, s.Reason)
}
