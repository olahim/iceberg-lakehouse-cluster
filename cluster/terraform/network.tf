# Network configuration for VMs
# Defines the libvirt network with NAT and DHCP settings for cluster communication

# network.tf

resource "libvirt_network" "cluster_net" {
  name      = "cluster-net"
  mode      = "nat"
  addresses = ["192.168.100.0/24"]
  dhcp {
    enabled = true
  }
}

