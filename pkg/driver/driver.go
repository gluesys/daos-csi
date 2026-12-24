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

// Package driver implements the DAOS CSI driver: the controller turns
// CreateVolume into a DaosContainer custom resource (the operator runs `daos
// cont create`), the node plugin mounts containers with dfuse. It never talks
// to DAOS directly on the control path; it only writes CRs and reads their
// status, so the operator stays the single place that runs dmg/daos.
package driver

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"k8s.io/klog/v2"
)

const (
	// DefaultDriverName is the CSI driver name (StorageClass.provisioner).
	DefaultDriverName = "daos.csi.gluesys.com"
	// Version is reported by GetPluginInfo.
	Version = "0.1.0"
)

// Mode selects which services a process serves.
type Mode string

const (
	ModeController Mode = "controller"
	ModeNode       Mode = "node"
	ModeAll        Mode = "all"
)

// Config wires a Driver.
type Config struct {
	Name     string
	NodeID   string
	Mode     Mode
	Endpoint string // unix:///csi/csi.sock
	// Controller side
	Containers ContainerClient // DaosContainer / DaosPool access
	Namespace  string          // where DaosContainer CRs are created
	// Node side
	Mounter    Mounter
	Fuse       FuseRunner
	StagingDir string // host dir where per-volume dfuse mounts and state live
	// KubeletDir is kubelet's root as seen from this process (the node plugin
	// mounts it at the same path). Recovery sweeps this driver's staging binds
	// under it for dead FUSE mounts.
	KubeletDir string
	// MaxVolumesPerNode is reported in NodeGetInfo so the scheduler places no
	// more DAOS volumes on a node than this (0: no limit). In mount pod mode
	// every volume is one more pod on the node (ADR-csi-002 open question 5).
	MaxVolumesPerNode int64
	// AgentSocketDir is the node agent's socket directory as this process sees it,
	// for agent socket volumes (agentsocket.go); empty serves none.
	AgentSocketDir string
}

// Driver is the gRPC server for the three CSI services.
type Driver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	csi.UnimplementedNodeServer

	cfg Config
	srv *grpc.Server
	// stat is os.Stat bounded by statTimeout (sharedStat, health.go), replaced in
	// tests to produce the errors a dead or hung FUSE mount returns.
	stat func(string) (os.FileInfo, error)
	// chown and chmod set the volume root owner (rootowner.go); replaced in tests.
	chown func(string, int, int) error
	chmod func(string, os.FileMode) error
	// getxattr and setxattr keep the root-owner progress marker (rootowner.go);
	// replaced in tests.
	getxattr func(path, name string) (string, error)
	setxattr func(path, name, value string, flags int) error
	// mountinfo is /proc/self/mountinfo, replaced in tests.
	mountinfo string
	// recovery retries: a dfuse that fails to come back at startup (the agent
	// sidecar is started before us but not necessarily answering yet) is
	// retried in the background this many times, this far apart.
	recoveryRetries  int
	recoveryInterval time.Duration
	// per-volume locks: stage, publish, unpublish, unstage and repair of one
	// volume do not interleave (health.go)
	volMu    sync.Mutex
	volLocks map[string]*sync.Mutex
	// repairInterval is how often published targets are checked (health.go)
	repairInterval time.Duration
	healthMu       sync.Mutex
	reported       map[string]bool
	repairing      map[string]bool
	// roDir holds the private read-only binds a remount of a read-only target
	// goes through (health.go bindOver); in this process's mount namespace
	roDir string
}

// New validates the config and returns a Driver.
func New(cfg Config) (*Driver, error) {
	if cfg.Name == "" {
		cfg.Name = DefaultDriverName
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeAll
	}
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("endpoint is required")
	}
	if (cfg.Mode == ModeController || cfg.Mode == ModeAll) && cfg.Containers == nil {
		return nil, fmt.Errorf("controller mode needs a Kubernetes client")
	}
	if cfg.Mode == ModeNode || cfg.Mode == ModeAll {
		if cfg.NodeID == "" {
			return nil, fmt.Errorf("node mode needs --node-id")
		}
		if cfg.Mounter == nil || cfg.Fuse == nil {
			return nil, fmt.Errorf("node mode needs a mounter and a dfuse runner")
		}
		if cfg.StagingDir == "" {
			cfg.StagingDir = "/var/lib/daos-csi"
		}
	}
	if cfg.KubeletDir == "" {
		cfg.KubeletDir = "/var/lib/kubelet"
	}
	return &Driver{cfg: cfg, stat: sharedStat, chown: os.Chown, chmod: os.Chmod, getxattr: getXattr, setxattr: setXattr, mountinfo: "/proc/self/mountinfo",
		recoveryRetries: 10, recoveryInterval: 30 * time.Second, roDir: filepath.Join(os.TempDir(), "daos-csi-ro")}, nil
}

// Run serves until ctx is cancelled.
func (d *Driver) Run(ctx context.Context) error {
	scheme, addr, err := parseEndpoint(d.cfg.Endpoint)
	if err != nil {
		return err
	}
	if scheme == "unix" {
		if err := os.MkdirAll(filepath.Dir(addr), 0o755); err != nil {
			return err
		}
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	lis, err := net.Listen(scheme, addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", d.cfg.Endpoint, err)
	}
	d.srv = grpc.NewServer(grpc.UnaryInterceptor(logInterceptor))
	csi.RegisterIdentityServer(d.srv, d)
	if d.cfg.Mode == ModeController || d.cfg.Mode == ModeAll {
		csi.RegisterControllerServer(d.srv, d)
	}
	if d.cfg.Mode == ModeNode || d.cfg.Mode == ModeAll {
		if err := d.recoverMounts(ctx); err != nil {
			klog.ErrorS(err, "mount recovery")
		}
		csi.RegisterNodeServer(d.srv, d)
		go d.repairLoop(ctx)
	}
	go func() {
		<-ctx.Done()
		d.srv.GracefulStop()
	}()
	klog.InfoS("daos-csi serving", "name", d.cfg.Name, "mode", d.cfg.Mode, "endpoint", d.cfg.Endpoint, "node", d.cfg.NodeID)
	return d.srv.Serve(lis)
}

func parseEndpoint(ep string) (string, string, error) {
	switch {
	case strings.HasPrefix(ep, "unix://"):
		return "unix", strings.TrimPrefix(ep, "unix://"), nil
	case strings.HasPrefix(ep, "tcp://"):
		return "tcp", strings.TrimPrefix(ep, "tcp://"), nil
	}
	return "", "", fmt.Errorf("endpoint must be unix:// or tcp://, got %q", ep)
}

func logInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	resp, err := handler(ctx, req)
	if err != nil {
		klog.V(2).InfoS("csi call failed", "method", info.FullMethod, "err", err)
	} else {
		klog.V(4).InfoS("csi call", "method", info.FullMethod)
	}
	return resp, err
}

// --- Identity

func (d *Driver) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{Name: d.cfg.Name, VendorVersion: Version}, nil
}

func (d *Driver) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{Capabilities: []*csi.PluginCapability{
		{Type: &csi.PluginCapability_Service_{Service: &csi.PluginCapability_Service{Type: csi.PluginCapability_Service_CONTROLLER_SERVICE}}},
		// a size change is a DaosContainer spec change, done while mounted
		{Type: &csi.PluginCapability_VolumeExpansion_{VolumeExpansion: &csi.PluginCapability_VolumeExpansion{Type: csi.PluginCapability_VolumeExpansion_ONLINE}}},
	}}, nil
}

func (d *Driver) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}
