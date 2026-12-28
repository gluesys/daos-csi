// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Gluesys Co., Ltd.

package driver

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func ipnet(s string) net.Addr {
	ip, n, err := net.ParseCIDR(s)
	if err != nil {
		panic(err)
	}
	n.IP = ip
	return n
}

// The node of 2026-11-29: ib0 carries its own subnet first and an alias that
// reaches the other system second. Pinning the alias's subnet picks the alias,
// whatever order the kernel lists them in.
func TestResolveFabricPicksTheAddressInTheSubnet(t *testing.T) {
	list := func() (map[string][]net.Addr, error) {
		return map[string][]net.Addr{
			"ens18": {ipnet("192.168.35.22/18")},
			"ib0":   {ipnet("10.10.36.22/24"), ipnet("172.22.94.40/24"), ipnet("fe80::1/64")},
		}, nil
	}
	sysNet := t.TempDir()
	if err := os.MkdirAll(filepath.Join(sysNet, "ib0", "device", "infiniband", "mlx5_1"), 0o755); err != nil {
		t.Fatal(err)
	}
	a, err := resolveFabric("172.22.94.0/24", "ofi+tcp", "", list, sysNet)
	if err != nil || a.IP.String() != "172.22.94.40" || a.Interface != "ib0" || a.Domain != "ib0" {
		t.Fatalf("tcp: %+v %v", a, err)
	}
	if env := strings.Join(a.Env(), " "); env != "D_INTERFACE=172.22.94.40 D_DOMAIN=ib0" {
		t.Fatalf("env %q", env)
	}
	a, err = resolveFabric("172.22.94.0/24", "ofi+verbs;ofi_rxm", "", list, sysNet)
	if err != nil || a.Domain != "mlx5_1" {
		t.Fatalf("verbs: %+v %v", a, err)
	}
	a, err = resolveFabric("172.22.94.0/24", "ofi+verbs;ofi_rxm", "mlx5_0", list, sysNet)
	if err != nil || a.Domain != "mlx5_0" {
		t.Fatalf("explicit domain: %+v %v", a, err)
	}
}

func TestResolveFabricRefusals(t *testing.T) {
	list := func() (map[string][]net.Addr, error) {
		return map[string][]net.Addr{
			"ens19": {ipnet("10.10.35.22/24")},
			"ib0":   {ipnet("10.10.35.122/24")},
		}, nil
	}
	for subnet, want := range map[string]string{
		"10.10.35.0/24":   "more than one address",
		"10.10.35.120/30": "", // only 10.10.35.122
		"172.22.94.0/24":  "no address in fabric subnet",
		"10.10.35.22":     "not an IPv4 CIDR",
		"fd00::/64":       "not an IPv4 CIDR",
	} {
		a, err := resolveFabric(subnet, "ofi+tcp", "", list, t.TempDir())
		switch {
		case want == "" && (err != nil || a.Interface != "ib0"):
			t.Errorf("%s: %+v %v", subnet, a, err)
		case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
			t.Errorf("%s: err %v, want %q", subnet, err, want)
		}
	}
	// verbs without an RDMA device behind the interface: say how to fix it
	if _, err := resolveFabric("10.10.35.120/30", "ofi+verbs;ofi_rxm", "", list, t.TempDir()); err == nil || !strings.Contains(err.Error(), "set the fabric domain") {
		t.Errorf("verbs without a device: %v", err)
	}
	// no provider and no domain: refuse rather than guess tcp's domain on a verbs fabric
	if _, err := resolveFabric("10.10.35.120/30", "", "", list, t.TempDir()); err == nil || !strings.Contains(err.Error(), "--fabric-provider") {
		t.Errorf("no provider, no domain: %v", err)
	}
	if a, err := resolveFabric("10.10.35.120/30", "", "mlx5_0", list, t.TempDir()); err != nil || a.Domain != "mlx5_0" {
		t.Errorf("explicit domain without provider: %+v %v", a, err)
	}
	var none *FabricAddr
	if none.Env() != nil {
		t.Error("no pin, no environment")
	}
}

// The pinned address reaches the mount pod's dfuse next to the agent socket.
func TestMountPodCarriesTheFabricPin(t *testing.T) {
	env := mountPodEnv([]string{"D_INTERFACE=172.22.94.40", "D_DOMAIN=ib0"}, 0)
	got := map[string]string{}
	for _, e := range env {
		got[e.Name] = e.Value
	}
	if got["DAOS_AGENT_DRPC_DIR"] != agentDirInPod || got["D_INTERFACE"] != "172.22.94.40" || got["D_DOMAIN"] != "ib0" || got["D_CLIENT_METRICS_REGISTER"] != "0" || len(env) != 4 {
		t.Fatalf("%+v", env)
	}
	if env := mountPodEnv(nil, 0); len(env) != 2 {
		t.Fatalf("no pin: %+v", env)
	}
}
