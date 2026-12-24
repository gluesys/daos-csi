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
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"k8s.io/klog/v2"
)

// StorageClass parameters (all optional except pool). Defaults follow the
// lmcache-daos measurements the operator's CRD also uses.
const (
	ParamPool          = "pool"            // DaosPool name (required)
	ParamOclass        = "oclass"          // file object class, default RP_2GX
	ParamDirOclass     = "dirOclass"       // default RP_2G1
	ParamChunkSize     = "chunkSize"       // bytes, default 4194304
	ParamRdFac         = "rdFac"           // redundancy factor
	ParamCsum          = "csum"            // checksum, default crc32
	ParamNamespace     = "namespace"       // where DaosContainer CRs go (default: driver --namespace)
	ParamDestroyOnDele = "destroyOnDelete" // "true" (default): PV delete destroys the DAOS container
	// ParamSpaceLimit "true" (default) asks daos-operator to cap the container at the
	// requested size (DaosContainer spec.spaceLimit). Only the exastor extended edition
	// of DAOS enforces it; upstream DAOS ignores it (capacity is per pool there).
	ParamSpaceLimit = "spaceLimit"

	// volume context keys handed to the node plugin
	ctxPool      = "pool"
	ctxContainer = "container"
	ctxPoolUUID  = "poolUUID"
	ctxContUUID  = "containerUUID"
	ctxNamespace = "namespace"
	ctxCRName    = "crName"
	// ctxSnapEpoch makes a (static) volume a read-only view of that snapshot of the
	// container; daos-operator sets it on the PVs it creates for a DaosContainerSnapshot
	ctxSnapEpoch     = "snapshotEpoch"
	createWaitBudget = 20 * time.Second
	createPoll       = 2 * time.Second
)

var labelRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,127}$`)

func (d *Driver) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	caps := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_GET_CAPACITY,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
	}
	out := make([]*csi.ControllerServiceCapability, 0, len(caps))
	for _, c := range caps {
		out = append(out, &csi.ControllerServiceCapability{Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: c}}})
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: out}, nil
}

// CreateVolume creates (or finds) the DaosContainer named after the PV and
// waits a bounded time for the operator to report it Ready. Volume ID = CR
// name (pvc-<uid>): stable from the first call, so retries are idempotent;
// pool/container labels and UUIDs travel in the volume context.
func (d *Driver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	for _, c := range req.GetVolumeCapabilities() {
		if c.GetBlock() != nil {
			return nil, status.Error(codes.InvalidArgument, "block volumes are not supported; DAOS containers are mounted with dfuse (filesystem)")
		}
		switch c.GetAccessMode().GetMode() {
		case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
			csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY, csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER, csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER:
		default:
			return nil, status.Errorf(codes.InvalidArgument, "unsupported access mode %s", c.GetAccessMode().GetMode())
		}
	}
	switch req.GetParameters()[ParamType] {
	case "":
	case TypeAgentSocket:
		return d.createAgentSocketVolume(req)
	default:
		return nil, status.Errorf(codes.InvalidArgument, "StorageClass parameter %s must be empty (a DAOS container) or %q, not %q", ParamType, TypeAgentSocket, req.GetParameters()[ParamType])
	}
	remount, err := boolParam(req.GetParameters(), ParamRemountOnRecover)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// A volume from a snapshot: read-only access is the snapshot itself (no copy);
	// any writable access mode makes a new container daos-operator fills with a
	// copy of the snapshot (DaosContainer spec.restoreFrom).
	restoreNS, restoreFrom := "", ""
	if src := req.GetVolumeContentSource(); src != nil {
		snap := src.GetSnapshot()
		if snap == nil {
			return nil, status.Error(codes.InvalidArgument, "only snapshots can be a volume source (no volume cloning)")
		}
		readOnly := true
		for _, c := range req.GetVolumeCapabilities() {
			readOnly = readOnly && readOnlyCapability(c)
		}
		if readOnly {
			resp, err := d.volumeFromSnapshot(ctx, req, snap.GetSnapshotId())
			if err == nil && remount {
				resp.Volume.VolumeContext[ctxRemount] = "true"
			}
			return resp, err
		}
		restoreNS, restoreFrom = d.splitID(snap.GetSnapshotId())
		st, err := d.cfg.Containers.GetSnapshot(ctx, restoreNS, restoreFrom)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "get DaosContainerSnapshot %s: %v", snap.GetSnapshotId(), err)
		}
		if !st.Exists {
			return nil, status.Errorf(codes.NotFound, "snapshot %s does not exist", snap.GetSnapshotId())
		}
	}
	p := req.GetParameters()
	poolName := p[ParamPool]
	if poolName == "" {
		return nil, status.Errorf(codes.InvalidArgument, "StorageClass parameter %q is required", ParamPool)
	}
	ns := p[ParamNamespace]
	if ns == "" {
		ns = d.cfg.Namespace
	}
	if restoreFrom != "" && restoreNS != ns {
		return nil, status.Errorf(codes.InvalidArgument, "snapshot %s/%s is not in namespace %s, where this StorageClass creates containers; a copy can only be made in the snapshot's namespace", restoreNS, restoreFrom, ns)
	}
	spec := ContainerSpec{Namespace: ns, Name: name, PoolRef: poolName, Label: containerLabel(name), Type: "POSIX", VolumeID: name,
		FileOclass: p[ParamOclass], DirOclass: p[ParamDirOclass], Checksum: p[ParamCsum],
		CapacityBytes: req.GetCapacityRange().GetRequiredBytes(), RestoreFrom: restoreFrom}
	if !strings.EqualFold(p[ParamSpaceLimit], "false") {
		spec.SpaceLimitBytes = spec.CapacityBytes
	}
	if !labelRe.MatchString(spec.Label) {
		return nil, status.Errorf(codes.InvalidArgument, "%q is not a valid DAOS container label", spec.Label)
	}
	if v := p[ParamChunkSize]; v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 {
			return nil, status.Errorf(codes.InvalidArgument, "%s must be a positive integer (bytes): %q", ParamChunkSize, v)
		}
		spec.ChunkSize = n
	}
	if v := p[ParamRdFac]; v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n > 4 {
			return nil, status.Errorf(codes.InvalidArgument, "%s must be 0..4: %q", ParamRdFac, v)
		}
		rf := int32(n)
		spec.RedundancyFac = &rf
	}
	owner, err := rootOwnerFrom(p, d.pvcAnnotations(ctx, p))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	for k, v := range p {
		if strings.HasPrefix(k, "property.") {
			if spec.Properties == nil {
				spec.Properties = map[string]string{}
			}
			spec.Properties[strings.TrimPrefix(k, "property.")] = v
		}
	}

	pool, err := d.cfg.Containers.GetPool(ctx, poolName)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosPool %s: %v", poolName, err)
	}
	if !pool.Exists {
		return nil, status.Errorf(codes.NotFound, "DaosPool %s does not exist", poolName)
	}
	if pool.UUID == "" {
		return nil, status.Errorf(codes.Unavailable, "DaosPool %s has no DAOS pool yet (operator still creating it)", poolName)
	}
	if want := req.GetCapacityRange().GetRequiredBytes(); want > 0 && pool.FreeBytes > 0 && want > pool.FreeBytes {
		return nil, status.Errorf(codes.OutOfRange, "requested %d bytes but pool %s reports %d free (DAOS 2.8 enforces capacity per pool, not per container)", want, poolName, pool.FreeBytes)
	}

	// idempotency: same name with a different size is a different volume
	if existing, err := d.cfg.Containers.GetContainer(ctx, ns, name); err == nil && existing.Exists &&
		existing.CapacityBytes != 0 && spec.CapacityBytes != 0 && existing.CapacityBytes != spec.CapacityBytes {
		return nil, status.Errorf(codes.AlreadyExists, "volume %s exists with %d bytes, requested %d", name, existing.CapacityBytes, spec.CapacityBytes)
	}
	if err := d.cfg.Containers.CreateContainer(ctx, spec); err != nil {
		return nil, status.Errorf(codes.Internal, "create DaosContainer %s/%s: %v", ns, name, err)
	}
	// wait for the operator, but not longer than the provisioner is willing to
	deadline := time.Now().Add(createWaitBudget)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl.Add(-2 * time.Second)
	}
	var st *ContainerStatus
	for {
		st, err = d.cfg.Containers.GetContainer(ctx, ns, name)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "get DaosContainer %s/%s: %v", ns, name, err)
		}
		if st.Ready && st.UUID != "" {
			break
		}
		if strings.HasSuffix(st.Reason, "Failed") || st.Reason == "ContainerMissing" || st.Reason == "PoolNotFound" {
			return nil, status.Errorf(codes.Internal, "DaosContainer %s/%s: %s: %s", ns, name, st.Reason, st.Message)
		}
		if time.Now().After(deadline) {
			// provisioner retries with exponential backoff; the CR keeps progressing meanwhile
			return nil, status.Errorf(codes.Unavailable, "DaosContainer %s/%s not ready yet (%s: %s); retry", ns, name, st.Reason, st.Message)
		}
		select {
		case <-ctx.Done():
			return nil, status.Error(codes.Canceled, ctx.Err().Error())
		case <-time.After(createPoll):
		}
	}
	klog.InfoS("volume ready", "volume", name, "pool", pool.Label, "container", st.UUID, "restoredFrom", restoreFrom)
	// the id carries the namespace when it is not the driver's: CreateSnapshot and
	// DeleteVolume get only the id
	id := name
	if ns != d.cfg.Namespace {
		id = ns + "/" + name
	}
	vc := map[string]string{
		ctxPool: pool.Label, ctxContainer: spec.Label, ctxPoolUUID: pool.UUID, ctxContUUID: st.UUID,
		ctxNamespace: ns, ctxCRName: name, ParamDestroyOnDele: destroyOnDelete(p),
	}
	// a copy of a snapshot keeps the owner and mode it was taken with; its root
	// may well be root:root, so the StorageClass values must not reach the node
	if restoreFrom == "" {
		owner.context(vc)
	}
	if remount {
		vc[ctxRemount] = "true"
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{
		VolumeId:      id,
		CapacityBytes: req.GetCapacityRange().GetRequiredBytes(),
		ContentSource: req.GetVolumeContentSource(),
		VolumeContext: vc,
	}}, nil
}

// boolParam reads an optional "true"/"false" StorageClass parameter.
func boolParam(p map[string]string, key string) (bool, error) {
	switch p[key] {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	}
	return false, fmt.Errorf("%s must be true or false: %q", key, p[key])
}

// containerLabel keeps DAOS's 127-byte label limit: long PV names are shortened
// with a hash suffix (the CR keeps the full name).
func containerLabel(name string) string {
	if len(name) <= 127 {
		return name
	}
	h := sha256.Sum256([]byte(name))
	return name[:118] + "-" + hex.EncodeToString(h[:4])
}

func destroyOnDelete(p map[string]string) string {
	if v, ok := p[ParamDestroyOnDele]; ok && strings.EqualFold(v, "false") {
		return "false"
	}
	return "true"
}

// DeleteVolume deletes the DaosContainer CR. With destroyOnDelete (default) the
// destroy-approved annotation is set so the operator really removes the DAOS
// container; otherwise the operator orphans it (reclaim by hand).
func (d *Driver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is required")
	}
	if isAgentSocketVolume(id) {
		return &csi.DeleteVolumeResponse{}, nil // nothing was created
	}
	// the external-provisioner does not pass the volume context here; the CR
	// namespace comes from the driver default unless encoded as ns/name
	ns, name := d.cfg.Namespace, id
	if i := strings.IndexByte(id, '/'); i > 0 {
		ns, name = id[:i], id[i+1:]
	}
	destroy := true
	if v, ok := req.GetSecrets()[ParamDestroyOnDele]; ok && strings.EqualFold(v, "false") {
		destroy = false
	}
	if err := d.cfg.Containers.DeleteContainer(ctx, ns, name, destroy); err != nil {
		return nil, status.Errorf(codes.Internal, "delete DaosContainer %s/%s: %v", ns, name, err)
	}
	// a read-only volume from a snapshot: release the snapshot
	if sns, sname, err := d.cfg.Containers.SnapshotOfVolume(ctx, id); err != nil {
		return nil, status.Errorf(codes.Internal, "find the snapshot of volume %s: %v", id, err)
	} else if sname != "" {
		if err := d.cfg.Containers.RefSnapshotVolume(ctx, sns, sname, id, false); err != nil {
			return nil, status.Errorf(codes.Internal, "release snapshot %s/%s: %v", sns, sname, err)
		}
	}
	klog.InfoS("volume deleted", "volume", id, "destroy", destroy)
	return &csi.DeleteVolumeResponse{}, nil
}

func (d *Driver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is required")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	if isAgentSocketVolume(req.GetVolumeId()) {
		for _, c := range req.GetVolumeCapabilities() {
			if c.GetBlock() != nil {
				return &csi.ValidateVolumeCapabilitiesResponse{Message: "block volumes are not supported"}, nil
			}
		}
		return &csi.ValidateVolumeCapabilitiesResponse{Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeContext: req.GetVolumeContext(), VolumeCapabilities: req.GetVolumeCapabilities(), Parameters: req.GetParameters()}}, nil
	}
	ns, name := d.splitID(req.GetVolumeId())
	if v := req.GetVolumeContext()[ctxNamespace]; v != "" {
		ns = v
	}
	st, err := d.cfg.Containers.GetContainer(ctx, ns, name)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	if !st.Exists {
		// a read-only volume from a snapshot has no container, only its record
		_, sname, err := d.cfg.Containers.SnapshotOfVolume(ctx, req.GetVolumeId())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "%v", err)
		}
		if sname == "" {
			return nil, status.Errorf(codes.NotFound, "volume %s not found", req.GetVolumeId())
		}
	}
	for _, c := range req.GetVolumeCapabilities() {
		if c.GetBlock() != nil {
			return &csi.ValidateVolumeCapabilitiesResponse{Message: "block volumes are not supported"}, nil
		}
	}
	return &csi.ValidateVolumeCapabilitiesResponse{Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
		VolumeContext: req.GetVolumeContext(), VolumeCapabilities: req.GetVolumeCapabilities(), Parameters: req.GetParameters()}}, nil
}

// GetCapacity reports what the pool behind a StorageClass has left. DAOS
// enforces capacity per pool, not per container, so every volume from the same
// StorageClass shares this number; the external-provisioner turns it into
// CSIStorageCapacity objects when it runs with --enable-capacity.
func (d *Driver) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	name := req.GetParameters()[ParamPool]
	if name == "" {
		// no pool named: nothing useful to say, and guessing would be worse
		return &csi.GetCapacityResponse{AvailableCapacity: 0}, nil
	}
	pool, err := d.cfg.Containers.GetPool(ctx, name)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosPool %s: %v", name, err)
	}
	if !pool.Exists || pool.UUID == "" {
		return &csi.GetCapacityResponse{AvailableCapacity: 0}, nil
	}
	return &csi.GetCapacityResponse{
		AvailableCapacity: pool.FreeBytes,
		MaximumVolumeSize: wrapperspb.Int64(pool.FreeBytes),
	}, nil
}

func (d *Driver) ControllerPublishVolume(context.Context, *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "DAOS volumes need no attach step")
}

func (d *Driver) ControllerUnpublishVolume(context.Context, *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "DAOS volumes need no attach step")
}

// String helper for tests/logs.
func volumeSummary(v *csi.Volume) string {
	return fmt.Sprintf("%s pool=%s cont=%s", v.GetVolumeId(), v.GetVolumeContext()[ctxPool], v.GetVolumeContext()[ctxContainer])
}

// splitID turns a volume or snapshot id into the namespace and name of its CR:
// ids are the bare name in the driver's namespace, or ns/name.
func (d *Driver) splitID(id string) (string, string) {
	if i := strings.IndexByte(id, '/'); i > 0 {
		return id[:i], id[i+1:]
	}
	return d.cfg.Namespace, id
}

// CreateSnapshot asks daos-operator for a DaosContainerSnapshot of the volume's
// DaosContainer and reports it ready once the operator has taken it. The CR is
// named after the CSI snapshot (snapshot-<uid>), so retries are idempotent;
// csi-snapshotter calls again until ReadyToUse.
func (d *Driver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	name, src := req.GetName(), req.GetSourceVolumeId()
	if name == "" || src == "" {
		return nil, status.Error(codes.InvalidArgument, "name and source volume id are required")
	}
	if isAgentSocketVolume(src) {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s is an agent socket volume: there is no data to snapshot", src)
	}
	ns, cont := d.splitID(src)
	c, err := d.cfg.Containers.GetContainer(ctx, ns, cont)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosContainer %s/%s: %v", ns, cont, err)
	}
	if !c.Exists {
		return nil, status.Errorf(codes.NotFound, "volume %s has no DaosContainer %s/%s", src, ns, cont)
	}
	if st, err := d.cfg.Containers.GetSnapshot(ctx, ns, name); err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosContainerSnapshot %s/%s: %v", ns, name, err)
	} else if st.Exists && st.ContainerRef != cont {
		return nil, status.Errorf(codes.AlreadyExists, "snapshot %s exists for another volume (%s)", name, st.ContainerRef)
	} else if st.Exists && st.ContainerUUID != "" && c.UUID == "" {
		// the source is being (re-)created: which container the snapshot is of cannot be told yet
		return nil, status.Errorf(codes.Unavailable, "volume %s has no container uuid yet (DaosContainer %s/%s not ready); retry", src, ns, cont)
	} else if st.Exists && st.ContainerUUID != "" && st.ContainerUUID != c.UUID {
		return nil, status.Errorf(codes.AlreadyExists, "snapshot %s was taken of an earlier container %s (uuid %s); volume %s is now uuid %s", name, cont, st.ContainerUUID, src, c.UUID)
	}
	if err := d.cfg.Containers.CreateSnapshot(ctx, ns, name, cont); err != nil {
		return nil, status.Errorf(codes.Internal, "create DaosContainerSnapshot %s/%s: %v", ns, name, err)
	}
	deadline := time.Now().Add(createWaitBudget)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl.Add(-2 * time.Second)
	}
	var st *SnapshotStatus
	for {
		if st, err = d.cfg.Containers.GetSnapshot(ctx, ns, name); err != nil {
			return nil, status.Errorf(codes.Internal, "get DaosContainerSnapshot %s/%s: %v", ns, name, err)
		}
		if st.Ready && st.Epoch != "" {
			break
		}
		if strings.HasSuffix(st.Reason, "Failed") || st.Reason == "SnapshotMissing" || st.Reason == "ContainerReplaced" {
			return nil, status.Errorf(codes.Internal, "DaosContainerSnapshot %s/%s: %s: %s", ns, name, st.Reason, st.Message)
		}
		if time.Now().After(deadline) {
			break // not ready yet: csi-snapshotter asks again
		}
		select {
		case <-ctx.Done():
			return nil, status.Error(codes.Canceled, ctx.Err().Error())
		case <-time.After(createPoll):
		}
	}
	id := name
	if ns != d.cfg.Namespace {
		id = ns + "/" + name
	}
	klog.InfoS("snapshot", "snapshot", id, "volume", src, "ready", st.Ready, "epoch", st.Epoch)
	return &csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
		SnapshotId: id, SourceVolumeId: src, ReadyToUse: st.Ready && st.Epoch != "",
		CreationTime: timestamppb.New(st.CreationTime),
	}}, nil
}

// DeleteSnapshot destroys the DAOS snapshot (VolumeSnapshotContent deletionPolicy
// Delete is that decision). It refuses while a volume restored from it still
// exists: destroying the epoch would pull the data from under that mount.
func (d *Driver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	id := req.GetSnapshotId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot id is required")
	}
	ns, name := d.splitID(id)
	st, err := d.cfg.Containers.GetSnapshot(ctx, ns, name)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosContainerSnapshot %s/%s: %v", ns, name, err)
	}
	if !st.Exists {
		return &csi.DeleteSnapshotResponse{}, nil
	}
	// volumes restored from it: recorded ones (a PV may not exist yet) and PVs
	used := append([]string(nil), st.Volumes...)
	if st.Epoch != "" {
		pvs, err := d.cfg.Containers.VolumesOfSnapshot(ctx, d.cfg.Name, st.ContainerUUID, st.Epoch)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list volumes of snapshot %s: %v", id, err)
		}
		for _, pv := range pvs {
			if !slices.Contains(used, pv) {
				used = append(used, pv)
			}
		}
	}
	if len(used) > 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "snapshot %s is still used by volumes %v restored from it; delete them first (a volume recorded on the snapshot whose PV never came to be is released by removing its %s<volume> annotation)", id, used, volumeRefPrefix)
	}
	if err := d.cfg.Containers.DeleteSnapshot(ctx, ns, name); errors.Is(err, ErrSnapshotInUse) {
		return nil, status.Errorf(codes.FailedPrecondition, "snapshot %s: a volume was restored from it meanwhile; delete it first", id)
	} else if err != nil {
		return nil, status.Errorf(codes.Internal, "delete DaosContainerSnapshot %s/%s: %v", ns, name, err)
	}
	klog.InfoS("snapshot deleted", "snapshot", id)
	return &csi.DeleteSnapshotResponse{}, nil
}

// volumeFromSnapshot "restores" a snapshot for readers only: the volume is the
// snapshot itself, mounted with dfuse --snap-epoch (DAOS 2.8 cannot roll a
// container back). Nothing is created or copied in DAOS, and DeleteVolume of it
// finds no DaosContainer to destroy. Writable access modes take the copy path
// in CreateVolume instead.
func (d *Driver) volumeFromSnapshot(ctx context.Context, req *csi.CreateVolumeRequest, snapID string) (*csi.CreateVolumeResponse, error) {
	ns, name := d.splitID(snapID)
	st, err := d.cfg.Containers.GetSnapshot(ctx, ns, name)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosContainerSnapshot %s/%s: %v", ns, name, err)
	}
	if !st.Exists {
		return nil, status.Errorf(codes.NotFound, "snapshot %s does not exist", snapID)
	}
	if !st.Ready || st.Epoch == "" {
		return nil, status.Errorf(codes.Unavailable, "snapshot %s is not ready yet (%s); retry", snapID, st.Reason)
	}
	c, err := d.cfg.Containers.GetContainer(ctx, ns, st.ContainerRef)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosContainer %s/%s: %v", ns, st.ContainerRef, err)
	}
	if !c.Exists || c.UUID != st.ContainerUUID {
		return nil, status.Errorf(codes.FailedPrecondition, "the container snapshot %s was taken of is gone or was re-created", snapID)
	}
	pool, err := d.cfg.Containers.GetPool(ctx, c.PoolRef)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get DaosPool %s: %v", c.PoolRef, err)
	}
	// one name, one source: the same name asked from another snapshot is another volume
	if sns, sname, err := d.cfg.Containers.SnapshotOfVolume(ctx, req.GetName()); err != nil {
		return nil, status.Errorf(codes.Internal, "find the snapshot of volume %s: %v", req.GetName(), err)
	} else if sname != "" && (sns != ns || sname != name) {
		return nil, status.Errorf(codes.AlreadyExists, "volume %s already exists from snapshot %s/%s", req.GetName(), sns, sname)
	}
	// recorded before the volume is handed out, so the snapshot is not deleted
	// between this answer and the PV being saved
	if err := d.cfg.Containers.RefSnapshotVolume(ctx, ns, name, req.GetName(), true); errors.Is(err, ErrSnapshotDeleting) {
		return nil, status.Errorf(codes.NotFound, "snapshot %s is being deleted", snapID)
	} else if err != nil {
		return nil, status.Errorf(codes.Internal, "record volume %s on snapshot %s: %v", req.GetName(), snapID, err)
	}
	klog.InfoS("volume from snapshot", "volume", req.GetName(), "snapshot", snapID, "epoch", st.Epoch)
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{
		VolumeId:      req.GetName(),
		CapacityBytes: req.GetCapacityRange().GetRequiredBytes(),
		ContentSource: req.GetVolumeContentSource(),
		VolumeContext: map[string]string{
			ctxPool: pool.Label, ctxContainer: c.Label, ctxPoolUUID: st.PoolUUID, ctxContUUID: st.ContainerUUID,
			ctxSnapEpoch: st.Epoch, ParamDestroyOnDele: "false",
		},
	}}, nil
}

// ControllerExpandVolume moves the volume's size: the capacity annotation, and
// spec.spaceLimit when the volume was created with one, which daos-operator
// sets in DAOS online (extended edition). Nothing happens on the nodes: dfuse
// needs no resize. A read-only volume from a snapshot has no container and
// cannot grow.
func (d *Driver) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is required")
	}
	want := req.GetCapacityRange().GetRequiredBytes()
	if want <= 0 {
		return nil, status.Error(codes.InvalidArgument, "capacity range with required bytes is required")
	}
	if lim := req.GetCapacityRange().GetLimitBytes(); lim > 0 && lim < want {
		return nil, status.Errorf(codes.InvalidArgument, "limit %d is below required %d", lim, want)
	}
	if isAgentSocketVolume(id) {
		// its size means nothing: let a resize of the claim through
		return &csi.ControllerExpandVolumeResponse{CapacityBytes: want, NodeExpansionRequired: false}, nil
	}
	ns, name := d.splitID(id)
	found, err := d.cfg.Containers.ExpandContainer(ctx, ns, name, want)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "expand DaosContainer %s/%s: %v", ns, name, err)
	}
	if !found {
		return nil, status.Errorf(codes.NotFound, "volume %s has no DaosContainer (a read-only volume from a snapshot cannot grow)", id)
	}
	// with a limit, the volume has grown once daos-operator set it in DAOS
	deadline := time.Now().Add(createWaitBudget)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl.Add(-2 * time.Second)
	}
	for {
		st, err := d.cfg.Containers.GetContainer(ctx, ns, name)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "get DaosContainer %s/%s: %v", ns, name, err)
		}
		if st.SpaceLimitBytes == 0 || st.SpaceLimitReason == "Unsupported" || st.AppliedSpaceLimit >= want {
			break // no limit, upstream DAOS (capacity is per pool), or applied
		}
		if st.SpaceLimitReason == "ApplyFailed" {
			return nil, status.Errorf(codes.Internal, "daos-operator could not set the new limit of %s/%s: %s", ns, name, st.SpaceLimitMessage)
		}
		if time.Now().After(deadline) {
			return nil, status.Errorf(codes.Unavailable, "DaosContainer %s/%s: limit %d not applied yet (applied %d); retry", ns, name, st.SpaceLimitBytes, st.AppliedSpaceLimit)
		}
		select {
		case <-ctx.Done():
			return nil, status.Error(codes.Canceled, ctx.Err().Error())
		case <-time.After(createPoll):
		}
	}
	klog.InfoS("volume expanded", "volume", id, "bytes", want)
	return &csi.ControllerExpandVolumeResponse{CapacityBytes: want, NodeExpansionRequired: false}, nil
}
