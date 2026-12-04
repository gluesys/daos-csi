// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Gluesys Co., Ltd.

package driver

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// FabricAddr pins the address a DAOS client on this node advertises to the
// engines.
//
// The agent names an interface (ens19, ib0) and mercury takes that interface's
// first IPv4 address. A node whose fabric interface carries a second address --
// an alias added to reach another subnet over the same fabric -- may advertise
// the one the engines cannot answer, and every RPC then times out
// (DER_TIMEDOUT). Given an address instead of a name, mercury uses that address
// and looks the interface up from it. The agent passes a requested
// D_INTERFACE/D_DOMAIN through unchanged, so the pin lives in the client's
// environment (an address in the agent's fabric_ifaces is refused by its
// interface check).
type FabricAddr struct {
	IP        net.IP
	Interface string // the interface holding IP
	Domain    string // D_DOMAIN: the interface for tcp, its RDMA device for verbs
}

// Env is the client environment for the pin.
func (a *FabricAddr) Env() []string {
	if a == nil {
		return nil
	}
	return []string{"D_INTERFACE=" + a.IP.String(), "D_DOMAIN=" + a.Domain}
}

// ifaceLister lists the node's interfaces and their addresses (net.Interfaces in production).
type ifaceLister func() (map[string][]net.Addr, error)

func hostInterfaces() (map[string][]net.Addr, error) {
	ifs, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	out := map[string][]net.Addr{}
	for _, i := range ifs {
		if i.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, err := i.Addrs()
		if err != nil {
			return nil, fmt.Errorf("addresses of %s: %w", i.Name, err)
		}
		out[i.Name] = addrs
	}
	return out, nil
}

// ResolveFabric finds this node's one IPv4 address in subnet. domain, when set,
// is used as is; otherwise it is the interface for a tcp provider and the
// interface's RDMA device (/sys/class/net/<if>/device/infiniband) for verbs.
func ResolveFabric(subnet, provider, domain string) (*FabricAddr, error) {
	return resolveFabric(subnet, provider, domain, hostInterfaces, "/sys/class/net")
}

func resolveFabric(subnet, provider, domain string, list ifaceLister, sysNet string) (*FabricAddr, error) {
	_, cidr, err := net.ParseCIDR(subnet)
	if err != nil || cidr.IP.To4() == nil {
		return nil, fmt.Errorf("fabric subnet %q is not an IPv4 CIDR", subnet)
	}
	if provider == "" && domain == "" {
		// the domain depends on the provider (the interface for tcp, its RDMA device for
		// verbs); guessing tcp on a verbs fabric would start every dfuse on the wrong domain
		return nil, fmt.Errorf("fabric subnet %s needs the system's provider (--fabric-provider) or an explicit --fabric-domain", subnet)
	}
	ifs, err := list()
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(ifs))
	for n := range ifs {
		names = append(names, n)
	}
	sort.Strings(names)
	var found []FabricAddr
	for _, n := range names {
		for _, a := range ifs[n] {
			ipn, ok := a.(*net.IPNet)
			if !ok || ipn.IP.To4() == nil || !cidr.Contains(ipn.IP) {
				continue
			}
			found = append(found, FabricAddr{IP: ipn.IP.To4(), Interface: n})
		}
	}
	switch len(found) {
	case 0:
		return nil, fmt.Errorf("no address in fabric subnet %s on this node", subnet)
	case 1:
	default:
		var s []string
		for _, f := range found {
			s = append(s, f.IP.String()+" ("+f.Interface+")")
		}
		return nil, fmt.Errorf("more than one address in fabric subnet %s on this node: %s; narrow the subnet", subnet, strings.Join(s, ", "))
	}
	a := found[0]
	a.Domain = domain
	if a.Domain == "" {
		a.Domain = a.Interface
		if strings.Contains(provider, "verbs") {
			dev, err := rdmaDevice(sysNet, a.Interface)
			if err != nil {
				return nil, err
			}
			a.Domain = dev
		}
	}
	return &a, nil
}

func rdmaDevice(sysNet, iface string) (string, error) {
	ents, err := os.ReadDir(filepath.Join(sysNet, iface, "device", "infiniband"))
	if err != nil || len(ents) == 0 {
		return "", fmt.Errorf("no RDMA device behind %s for a verbs provider; set the fabric domain (e.g. mlx5_0)", iface)
	}
	return ents[0].Name(), nil
}
