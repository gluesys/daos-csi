// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Gluesys Co., Ltd.

package driver

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
)

func snapObj(name string, ann map[string]string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "daos.gluesys.com/v1alpha1", "kind": "DaosContainerSnapshot",
		"metadata": map[string]any{"name": name, "namespace": "ns", "uid": "uid-" + name},
		"spec":     map[string]any{"containerRef": "c"},
	}}
	u.SetAnnotations(ann)
	return u
}

func newDyn(objs ...runtime.Object) *DynamicClient {
	s := runtime.NewScheme()
	return &DynamicClient{Dyn: dynfake.NewSimpleDynamicClientWithCustomListKinds(s, map[schema.GroupVersionResource]string{
		gvrSnapshot: "DaosContainerSnapshotList", gvrPV: "PersistentVolumeList",
	}, objs...)}
}

// A volume recorded on the snapshot stops DeleteSnapshot at the client, not
// only at the controller's earlier read: nothing is approved or deleted.
func TestDeleteSnapshotRefusesARecordedVolume(t *testing.T) {
	ctx := context.Background()
	c := newDyn(snapObj("s1", map[string]string{volumeRefKey("pvc-ro"): "pvc-ro"}), snapObj("s2", nil))
	if err := c.DeleteSnapshot(ctx, "ns", "s1"); !errors.Is(err, ErrSnapshotInUse) {
		t.Fatalf("want ErrSnapshotInUse, got %v", err)
	}
	u, err := c.Dyn.Resource(gvrSnapshot).Namespace("ns").Get(ctx, "s1", metav1.GetOptions{})
	if err != nil || u.GetAnnotations()[AnnotationDestroyApproved] == "true" {
		t.Fatalf("an in-use snapshot must be neither approved nor deleted: %v %v", u, err)
	}
	if err := c.DeleteSnapshot(ctx, "ns", "s2"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Dyn.Resource(gvrSnapshot).Namespace("ns").Get(ctx, "s2", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("an unused snapshot is deleted: %v", err)
	}
}

// Once the snapshot is being deleted no volume can be recorded on it.
func TestRefSnapshotVolumeRefusesADeletingSnapshot(t *testing.T) {
	ctx := context.Background()
	u := snapObj("s1", nil)
	now := metav1.Now()
	u.SetDeletionTimestamp(&now)
	u.SetFinalizers([]string{"daos.gluesys.com/snapshot"})
	c := newDyn(u)
	if err := c.RefSnapshotVolume(ctx, "ns", "s1", "pvc-ro", true); !errors.Is(err, ErrSnapshotDeleting) {
		t.Fatalf("want ErrSnapshotDeleting, got %v", err)
	}
	if err := c.RefSnapshotVolume(ctx, "ns", "s1", "pvc-ro", false); err != nil {
		t.Fatalf("dropping a record is always allowed: %v", err)
	}
}
