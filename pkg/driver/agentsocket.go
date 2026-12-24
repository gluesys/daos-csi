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
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Agent socket volumes (StorageClass parameter type: agent-socket) give a pod
// the node agent's socket directory instead of a DAOS container. An
// application that links libdaos/libdfs itself (lmcache-daos, say) needs only
// that socket, and a platform that lets users attach PVCs but not hostPath
// volumes (Run:ai data sources, Pod Security baseline) can attach this one.
// The controller creates nothing; the node plugin bind-mounts the directory
// read-only. It is the directory, not the socket file, that is bound, so an
// agent restart that recreates the socket is seen by the pod.
//
// The volume gives the socket and nothing else: the pod still has to reach the
// engines over the system's fabric (for RDMA, the host network and an RDMA
// device) and set DAOS_AGENT_DRPC_DIR to where it mounts the volume, unless
// that is /var/run/daos_agent.
const (
	// ParamType selects the kind of volume a StorageClass makes; empty is a DAOS container.
	ParamType = "type"
	// TypeAgentSocket is ParamType for an agent socket volume.
	TypeAgentSocket = "agent-socket"
	// agentSocketPrefix marks the volume id of an agent socket volume. A colon is
	// in no Kubernetes object name, so no container volume id can start with it.
	agentSocketPrefix = TypeAgentSocket + ":"
	// ctxType carries ParamType to the node plugin.
	ctxType = "type"
	// agentSocketFile is the socket daos_agent creates in its runtime directory.
	agentSocketFile = "daos_agent.sock"
)

func isAgentSocketVolume(id string) bool { return strings.HasPrefix(id, agentSocketPrefix) }

// createAgentSocketVolume answers CreateVolume for type agent-socket.
func (d *Driver) createAgentSocketVolume(req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if req.GetVolumeContentSource() != nil {
		return nil, status.Error(codes.InvalidArgument, "an agent socket volume cannot have a source")
	}
	for k := range req.GetParameters() {
		if k != ParamType && !strings.HasPrefix(k, "csi.storage.k8s.io/") {
			return nil, status.Errorf(codes.InvalidArgument, "StorageClass parameter %q does not apply to type %s", k, TypeAgentSocket)
		}
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{
		VolumeId:      agentSocketPrefix + req.GetName(),
		CapacityBytes: req.GetCapacityRange().GetRequiredBytes(),
		VolumeContext: map[string]string{ctxType: TypeAgentSocket},
	}}, nil
}

// agentSocketReady checks that this node has the agent's socket where the
// plugin was told to look.
func (d *Driver) agentSocketReady() error {
	if d.cfg.AgentSocketDir == "" {
		return status.Errorf(codes.FailedPrecondition, "node %s: the CSI node plugin was started without --agent-socket-dir, so it serves no agent socket volume", d.cfg.NodeID)
	}
	sock := filepath.Join(d.cfg.AgentSocketDir, agentSocketFile)
	fi, err := os.Stat(sock)
	if err != nil {
		return status.Errorf(codes.Unavailable, "node %s has no daos_agent socket at %s (%v): is the node agent running here?", d.cfg.NodeID, sock, err)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return status.Errorf(codes.FailedPrecondition, "node %s: %s is not a socket", d.cfg.NodeID, sock)
	}
	return nil
}

// publishAgentSocket binds the agent socket directory into the pod, read-only
// whatever the pod asked: connecting to a socket is not a write to its file
// system, and nothing else there is the pod's to change (a pod that could
// write there could remove the socket every DAOS client on the node uses).
//
// The mount must be read-only from the start: kubelet's directory propagates
// to the host, and a bind followed by a read-only remount would reach the host
// (and the pod) writable. bindOver makes the read-only bind at a private path
// first and binds that. Whether the target is already mounted is read from
// mountinfo: the agent directory and the target may share a file system, where
// IsLikelyNotMountPoint sees no mount and a repeated publish would stack binds.
func (d *Driver) publishAgentSocket(req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	if err := d.agentSocketReady(); err != nil {
		return nil, err
	}
	dst := req.GetTargetPath()
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return nil, status.Errorf(codes.Internal, "create %s: %v", dst, err)
	}
	mounted, err := d.mountedAt(dst)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "is %s mounted: %v", dst, err)
	}
	if mounted {
		return &csi.NodePublishVolumeResponse{}, nil
	}
	if err := d.bindOver(d.cfg.AgentSocketDir, dst, true); err != nil {
		return nil, status.Errorf(codes.Internal, "bind %s -> %s: %v", d.cfg.AgentSocketDir, dst, err)
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

// mountedAt reports whether something is mounted exactly at path, from
// mountinfo(5); without a readable mountinfo, from IsLikelyNotMountPoint.
func (d *Driver) mountedAt(path string) (bool, error) {
	f, err := os.Open(d.mountinfo)
	if err != nil {
		notMnt, err := d.cfg.Mounter.IsLikelyNotMountPoint(path)
		return !notMnt, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 5 && strings.ReplaceAll(fields[4], `\040`, " ") == path {
			return true, nil
		}
	}
	return false, sc.Err()
}

// agentSocketHealth reports the volume inaccessible while the socket is gone.
func (d *Driver) agentSocketHealth(id string) *csi.NodeGetVolumeHealthResponse {
	vh := &csi.VolumeHealth{VolumeId: id}
	if err := d.agentSocketReady(); err != nil {
		vh.HealthStatuses = append(vh.HealthStatuses, &csi.VolumeHealth_VolumeHealthEntry{
			Status: csi.VolumeHealthErrorType_INACCESSIBLE, Reason: "AgentSocketMissing",
			Message: fmt.Sprint(status.Convert(err).Message())})
	}
	return &csi.NodeGetVolumeHealthResponse{VolumeHealth: vh}
}
