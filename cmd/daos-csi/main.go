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

// daos-csi is the CSI driver binary; --mode controller runs next to
// csi-provisioner in a Deployment, --mode node runs in the per-node
// DaemonSet next to csi-node-driver-registrar and a daos_agent sidecar.
package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	"gitlab.gluesys.com/exastor/daos-csi/pkg/driver"
)

func main() {
	klog.InitFlags(nil)
	var (
		endpoint   = flag.String("endpoint", "unix:///csi/csi.sock", "CSI endpoint")
		mode       = flag.String("mode", "all", "controller | node | all")
		nodeID     = flag.String("node-id", os.Getenv("NODE_ID"), "node name (node mode)")
		name       = flag.String("driver-name", driver.DefaultDriverName, "CSI driver name")
		namespace  = flag.String("namespace", os.Getenv("DAOS_CSI_NAMESPACE"), "namespace for DaosContainer CRs (controller mode)")
		kubeconfig = flag.String("kubeconfig", os.Getenv("KUBECONFIG"), "kubeconfig (empty = in-cluster)")
		stagingDir = flag.String("staging-dir", "/var/lib/daos-csi", "host dir for dfuse mounts and state (node mode)")
		kubeletDir = flag.String("kubelet-dir", "/var/lib/kubelet", "kubelet root as mounted in this container; recovery sweeps its CSI staging binds (node mode)")
		dfuseArgs  = flag.String("dfuse-args", "", "extra dfuse flags, comma separated (e.g. --disable-caching)")
		mountMode  = flag.String("mount-mode", "process", "process: dfuse runs inside this plugin; pod: one mount pod per volume (ADR-csi-002)")
		mountImage = flag.String("mount-image", "", "daos-client image for mount pods (mount-mode pod)")
		mountNS    = flag.String("mount-namespace", os.Getenv("POD_NAMESPACE"), "namespace for mount pods (mount-mode pod)")
		agentDir   = flag.String("mount-agent-dir", "", "host directory with the node agent's daos_agent.sock (mount-mode pod)")
		mountMem   = flag.String("mount-memory", "", "mount pod memory request and limit (default 256Mi + 40Mi per extra --eq-count)")
		mountPrio  = flag.String("mount-priority-class", "system-node-critical", "mount pod priority class")
		pullSecret = flag.String("mount-pull-secrets", "", "image pull secrets for mount pods, comma separated")
		drainWait  = flag.Duration("mount-drain-wait", 5*time.Minute, "how long a mount pod being deleted waits for pods still using its mount (preStop)")
		hungAfter  = flag.Duration("mount-hung-restart", 5*time.Minute, "a mount pod kills a dfuse whose mount has not answered a stat for this long, so a new one starts (0 = never)")
		maxVols    = flag.Int64("max-volumes-per-node", 0, "most DAOS volumes the scheduler places on one node, reported in NodeGetInfo (0: no limit)")
		fabSubnet  = flag.String("fabric-subnet", "", "IPv4 CIDR holding this node's fabric address: dfuse advertises that address (D_INTERFACE) instead of its interface's first one (node mode)")
		fabProv    = flag.String("fabric-provider", "", "the system's fabric provider (e.g. ofi+tcp, ofi+verbs;ofi_rxm); verbs takes the interface's RDMA device as D_DOMAIN. Required with --fabric-subnet unless --fabric-domain is given")
		fabDomain  = flag.String("fabric-domain", "", "D_DOMAIN for the pinned address; default the interface (tcp) or its RDMA device (verbs)")
		agentSock  = flag.String("agent-socket-dir", "", "the node agent's socket directory as mounted in this container, for StorageClass type agent-socket volumes (node mode; empty: none served)")
		safeEvict  = flag.Bool("mount-safe-to-evict", true, "mark mount pods cluster-autoscaler.kubernetes.io/safe-to-evict so the autoscaler can scale down a node with DAOS volumes (false: such nodes are kept)")
	)
	flag.Parse()
	cfg := driver.Config{Name: *name, NodeID: *nodeID, Mode: driver.Mode(*mode), Endpoint: *endpoint, Namespace: *namespace, StagingDir: *stagingDir, KubeletDir: *kubeletDir, MaxVolumesPerNode: *maxVols, AgentSocketDir: *agentSock}
	if *maxVols < 0 {
		klog.Fatal("--max-volumes-per-node must not be negative")
	}
	if cfg.Mode != driver.ModeNode {
		rc, err := restConfig(*kubeconfig)
		if err != nil {
			klog.Fatalf("kubernetes config: %v", err)
		}
		dyn, err := dynamic.NewForConfig(rc)
		if err != nil {
			klog.Fatalf("dynamic client: %v", err)
		}
		cfg.Containers = &driver.DynamicClient{Dyn: dyn}
		if cfg.Namespace == "" {
			klog.Fatal("--namespace (or DAOS_CSI_NAMESPACE) is required in controller mode")
		}
	}
	if cfg.Mode != driver.ModeController {
		m := driver.NewSystemMounter()
		var extra []string
		if *dfuseArgs != "" {
			extra = strings.Split(*dfuseArgs, ",")
		}
		cfg.Mounter = m
		var fabricEnv []string
		if *fabSubnet != "" {
			// the node's own address in the subnet; a node without one cannot reach the
			// engines over it, so it serves no volume rather than one that times out
			a, err := driver.ResolveFabric(*fabSubnet, *fabProv, *fabDomain)
			if err != nil {
				klog.Fatalf("--fabric-subnet: %v", err)
			}
			fabricEnv = a.Env()
			klog.Infof("DAOS clients on this node use %s on %s (D_DOMAIN %s)", a.IP, a.Interface, a.Domain)
		}
		switch *mountMode {
		case "process":
			fr := driver.NewDfuseRunner(m, extra...)
			fr.Env = fabricEnv
			cfg.Fuse = fr
		case "pod":
			if *mountImage == "" || *mountNS == "" || *agentDir == "" {
				klog.Fatal("--mount-mode=pod needs --mount-image, --mount-namespace (or POD_NAMESPACE) and --mount-agent-dir")
			}
			rc, err := restConfig(*kubeconfig)
			if err != nil {
				klog.Fatalf("kubernetes config: %v", err)
			}
			// a finite request timeout: a stuck API server must not hold recovery (and so
			// the CSI service) or a publish handler forever
			rc.Timeout = 30 * time.Second
			cs, err := kubernetes.NewForConfig(rc)
			if err != nil {
				klog.Fatalf("kubernetes client: %v", err)
			}
			var secrets []string
			if *pullSecret != "" {
				secrets = strings.Split(*pullSecret, ",")
			}
			if _, err := driver.MountMemory(extra, *mountMem); err != nil {
				klog.Fatalf("--mount-memory: %v", err)
			}
			cfg.Fuse = &driver.PodRunner{Client: cs, Namespace: *mountNS, NodeName: *nodeID, Image: *mountImage, StagingDir: *stagingDir,
				AgentDir: *agentDir, Args: extra, Env: fabricEnv, Memory: *mountMem, PriorityClassName: *mountPrio, PullSecrets: secrets, Mounter: m,
				KubeletDir: *kubeletDir, DrainWait: *drainWait, BlockScaleDown: !*safeEvict, HungRestart: *hungAfter}
			// the autoscaler caps each pod's grace at --max-graceful-termination-sec (600 s by
			// default); a longer drain wait is cut short there
			if *safeEvict && *drainWait+30*time.Second > 10*time.Minute {
				klog.Warningf("--mount-drain-wait %s plus the 30 s stop exceeds the cluster autoscaler's default 10 minute grace cap; a scale-down cuts it short", *drainWait)
			}
		default:
			klog.Fatalf("--mount-mode must be process or pod, not %q", *mountMode)
		}
	}
	d, err := driver.New(cfg)
	if err != nil {
		klog.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := d.Run(ctx); err != nil {
		klog.Fatal(err)
	}
}

func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		if c, err := rest.InClusterConfig(); err == nil {
			return c, nil
		}
	}
	return clientcmd.BuildConfigFromFlags("", kubeconfig)
}
