#!/bin/bash
echo "=========================================="
echo "Verifying Tool Installations on ControlPanel"
echo "=========================================="

# Check Python
echo -n "Python 3: "
python3 --version 2>/dev/null || echo "Not found"

# Check pip
echo -n "pip3: "
pip3 --version 2>/dev/null || echo "Not found"

# Check Terraform
echo -n "Terraform: "
terraform -version 2>/dev/null | head -1 || echo "Not found"

# Check Ansible
echo -n "Ansible: "
ansible --version 2>/dev/null | head -1 || echo "Not found"

# Check Libvirt
echo -n "Libvirtd: "
systemctl is-active libvirtd 2>/dev/null || echo "Not running"

# Check KVM
echo -n "KVM Support: "
egrep -c '(vmx|svm)' /proc/cpuinfo > /dev/null && echo "Enabled" || echo "Disabled"

# Check Docker
echo -n "Docker: "
docker --version 2>/dev/null || echo "Not found"

# Check Docker Compose
echo -n "Docker Compose: "
docker compose version 2>/dev/null | head -1 || echo "Not found"

echo "=========================================="

