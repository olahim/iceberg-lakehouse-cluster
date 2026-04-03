
#!/bin/bash
# Installation script for control node dependencies

echo "Installing dependencies on ControlNode..."

# Update system
sudo dnf update -y

# Install Python
sudo dnf install -y python3 python3-pip python3-devel

# Install Terraform
sudo yum-config-manager --add-repo https://rpm.releases.hashicorp.com/RHEL/hashicorp.repo
sudo dnf install -y terraform

# Install Ansible
sudo dnf install -y epel-release
sudo dnf install -y ansible

# Install KVM/libvirt
sudo dnf install -y qemu-kvm libvirt libvirt-daemon virt-install bridge-utils
sudo systemctl start libvirtd
sudo systemctl enable libvirtd
sudo usermod -aG libvirt $USER

# Install Docker
sudo yum-config-manager --add-repo https://download.docker.com/linux/centos/docker-ce.repo
sudo dnf install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo systemctl start docker
sudo systemctl enable docker
sudo usermod -aG docker $USER

echo "Installation complete! Please log out and back in for group changes to take effect."

