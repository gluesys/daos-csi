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
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func agentClass() map[string]string { return map[string]string{ParamType: TypeAgentSocket} }

func TestAgentSocketVolumeCreatesNothing(t *testing.T) {
	ctx := context.Background()
	crs := newFakeCRs()
	d := newTestDriver(t, crs, newFakeFuse(), newFakeMounts())
	resp, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Name: "pvc-9", VolumeCapabilities: []*csi.VolumeCapability{rox()},
		CapacityRange: &csi.CapacityRange{RequiredBytes: 1}, Parameters: agentClass()})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Volume.VolumeId != "agent-socket:pvc-9" || resp.Volume.VolumeContext[ctxType] != TypeAgentSocket {
		t.Fatalf("%+v", resp.Volume)
	}
	if len(crs.containers) != 0 {
		t.Fatalf("no DaosContainer for an agent socket volume: %v", crs.containers)
	}
	if _, err := d.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: resp.Volume.VolumeId}); err != nil {
		t.Fatal(err)
	}
	if len(crs.destroyed) != 0 {
		t.Fatalf("delete touched a DaosContainer: %v", crs.destroyed)
	}
	if _, err := d.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "s", SourceVolumeId: resp.Volume.VolumeId}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("snapshot of an agent socket volume: %v", err)
	}
	if r, err := d.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{VolumeId: resp.Volume.VolumeId,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 2}}); err != nil || r.CapacityBytes != 2 {
		t.Fatalf("expand: %v %v", r, err)
	}
	if r, err := d.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{VolumeId: resp.Volume.VolumeId,
		VolumeCapabilities: []*csi.VolumeCapability{rwx()}}); err != nil || r.Confirmed == nil {
		t.Fatalf("validate: %v %v", r, err)
	}
}

func TestAgentSocketVolumeRefusesOtherParameters(t *testing.T) {
	d := newTestDriver(t, newFakeCRs(), newFakeFuse(), newFakeMounts())
	for _, tc := range []struct {
		params map[string]string
		want   string
	}{
		{map[string]string{ParamType: TypeAgentSocket, ParamPool: "kv"}, `"pool" does not apply`},
		{map[string]string{ParamType: "socket"}, `must be empty (a DAOS container) or "agent-socket"`},
	} {
		_, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{Name: "pvc-9",
			VolumeCapabilities: []*csi.VolumeCapability{rwx()}, Parameters: tc.params})
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%v: %v", tc.params, err)
		}
	}
	// the provisioner's own keys (PVC name and namespace) are not parameters of ours
	p := agentClass()
	p["csi.storage.k8s.io/pvc/name"] = "x"
	if _, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{Name: "pvc-9",
		VolumeCapabilities: []*csi.VolumeCapability{rwx()}, Parameters: p}); err != nil {
		t.Fatal(err)
	}
}

func TestAgentSocketVolumeBindsTheSocketDirReadOnly(t *testing.T) {
	ctx := context.Background()
	fuse, mounts := newFakeFuse(), newFakeMounts()
	// the agent directory and the target on one file system: IsLikelyNotMountPoint never sees the bind
	d, err := New(Config{Endpoint: "unix://" + filepath.Join(t.TempDir(), "csi.sock"), NodeID: "node-a",
		Containers: newFakeCRs(), Namespace: "daos-csi", Mounter: sameDeviceMounts{mounts}, Fuse: fuse, StagingDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	d.roDir = t.TempDir()
	// mountinfo(5) as the fake mounts stand
	d.mountinfo = filepath.Join(t.TempDir(), "mountinfo")
	writeMountinfo := func() {
		var b strings.Builder
		for target := range mounts.mounts {
			fmt.Fprintf(&b, "36 35 0:42 / %s rw,relatime shared:1 - tmpfs tmpfs rw\n", strings.ReplaceAll(target, " ", `\040`))
		}
		if err := os.WriteFile(d.mountinfo, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeMountinfo()
	id := "agent-socket:pvc-9"
	target := filepath.Join(t.TempDir(), "mount")
	pub := &csi.NodePublishVolumeRequest{VolumeId: id, TargetPath: target, StagingTargetPath: t.TempDir(),
		VolumeCapability: rwx(), VolumeContext: map[string]string{ctxType: TypeAgentSocket}}
	if _, err := d.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{VolumeId: id, StagingTargetPath: pub.StagingTargetPath,
		VolumeCapability: rwx(), VolumeContext: pub.VolumeContext}); err != nil {
		t.Fatal(err)
	}
	if fuse.starts != 0 {
		t.Fatal("no dfuse for an agent socket volume")
	}

	// a plugin started without --agent-socket-dir refuses
	if _, err := d.NodePublishVolume(ctx, pub); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "--agent-socket-dir") {
		t.Fatalf("%v", err)
	}

	// no agent on the node: unavailable, and nothing bound
	dir, err := os.MkdirTemp("", "agent")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	d.cfg.AgentSocketDir = dir
	if _, err := d.NodePublishVolume(ctx, pub); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "no daos_agent socket") {
		t.Fatalf("%v", err)
	}
	if len(mounts.calls) != 0 {
		t.Fatalf("bound without a socket: %v", mounts.calls)
	}
	if h, _ := d.NodeGetVolumeHealth(ctx, &csi.NodeGetVolumeHealthRequest{VolumeId: id, VolumePublishPath: target}); len(h.VolumeHealth.HealthStatuses) != 1 ||
		h.VolumeHealth.HealthStatuses[0].Reason != "AgentSocketMissing" {
		t.Fatalf("health without a socket: %v", h)
	}

	// with the socket: the directory is bound read-only even for a writer, and read-only
	// from the start: a private read-only bind first, then that mount onto the target
	l, err := net.Listen("unix", filepath.Join(dir, agentSocketFile))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if _, err := d.NodePublishVolume(ctx, pub); err != nil {
		t.Fatal(err)
	}
	if len(mounts.calls) != 2 || !strings.HasPrefix(mounts.calls[0], dir+" -> "+d.roDir+"/") || !strings.HasSuffix(mounts.calls[0], " bind,ro") ||
		!strings.HasPrefix(mounts.calls[1], d.roDir+"/") || !strings.HasSuffix(mounts.calls[1], " -> "+target+" bind") {
		t.Fatalf("mount calls: %q", mounts.calls)
	}
	if len(mounts.mounts) != 1 || mounts.mounts[target] == "" {
		t.Fatalf("only the target stays mounted (the private bind goes): %v", mounts.mounts)
	}
	writeMountinfo()
	if h, _ := d.NodeGetVolumeHealth(ctx, &csi.NodeGetVolumeHealthRequest{VolumeId: id, VolumePublishPath: target}); len(h.VolumeHealth.HealthStatuses) != 0 {
		t.Fatalf("healthy volume reported: %v", h)
	}
	if _, err := d.NodePublishVolume(ctx, pub); err != nil || len(mounts.calls) != 2 {
		t.Fatalf("publish again must not stack another bind: %v %q", err, mounts.calls)
	}

	// unpublish and unstage
	if _, err := d.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target}); err != nil {
		t.Fatal(err)
	}
	if _, ok := mounts.mounts[target]; ok {
		t.Fatal("still bound")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("one unpublish removes the target: %v", err)
	}
	if _, err := d.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: pub.StagingTargetPath}); err != nil {
		t.Fatal(err)
	}
}
