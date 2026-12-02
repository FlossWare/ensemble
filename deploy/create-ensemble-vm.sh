#!/bin/bash
# create-ensemble-vm.sh — one command = a fully configured ensemble VM.
#
# Usage: sudo bash create-ensemble-vm.sh <name> <ram> <diskG> <mac> [ip-hint]
#   e.g. sudo bash create-ensemble-vm.sh ensemble-04-laptop-02 16 60 \
#            52:54:00:6f:dc:b0
#
# What it does:
#   1. cloud-init seed (hostname, SSH key from the deploy host, the
#      stack installer as runcmd) via virt-install --cloud-init
#   2. overlay disk on the shared Fedora 45 base
#   3. pinned MAC (pre-registered in dnsmasq: static lease)
#   4. first boot: podman + all 5 containers come up configured
#
# After first boot (~2-3 min): the gateway + family repos still need a
# one-time push from the deploy host (they change too often to bake in):
#   deploy.sh <name>   (in this repo)
set -euo pipefail

NAME="${1:?usage: create-ensemble-vm.sh <name> <ram> <diskG> <mac>}"
RAM="${2:?ram e.g. 16 (GiB)}"
DISK="${3:?disk e.g. 60 (GB)}"
MAC="${4:?pinned MAC e.g. 52:54:00:6f:dc:b0}"

BASE=/var/lib/libvirt/images/bases/fedora-45.qcow2
IMAGES=/var/lib/libvirt/images/$NAME
PUBKEY_FILE="${PUBKEY_FILE:-/home/sfloess/.ssh/id_ed25519.pub}"
PUBKEY=$(cat "$PUBKEY_FILE")
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
STACK=$(cat "$SCRIPT_DIR/ensemble-vm-stack.sh")

mkdir -p "$IMAGES"
[ -e "$IMAGES/disk.qcow2" ] && { echo "REFUSING: $IMAGES/disk.qcow2 exists"; exit 1; }
qemu-img create -f qcow2 -b "$BASE" -F qcow2 "$IMAGES/disk.qcow2" "${DISK}G"

# cloud-init user-data: the seed cloud-init reads at first boot.
# runcmd runs AFTER networking is up — the stack installer creates
# all 5 containers, so the VM boots production-ready.
SEED=$(mktemp /tmp/ensemble-seed.XXXXXX)
trap 'rm -f "$SEED"' EXIT
cat > "$SEED" <<EOF
#cloud-config
hostname: $NAME
ssh_authorized_keys:
  - $PUBKEY
packages:
  - podman
  - git
  - python3
write_files:
  - path: /usr/local/bin/ensemble-vm-stack.sh
    permissions: '0755'
    content: |
$(echo "$STACK" | sed 's/^/      /')
runcmd:
  - [ bash, /usr/local/bin/ensemble-vm-stack.sh ]
EOF

virt-install \
  --name "$NAME" \
  --memory $((RAM*1024)) \
  --vcpus 4 \
  --disk "$IMAGES/disk.qcow2,bus=virtio" \
  --network bridge=bridge,mac="$MAC" \
  --cloud-init user-data="$SEED" \
  --graphics spice \
  --os-variant fedora-unknown \
  --import --noautoconsole

echo "VM $NAME created (RAM ${RAM}G, disk ${DISK}G, MAC $MAC)"
echo "First boot takes 2-3 min (cloud-init + container pulls)."
echo "Then push the gateway: bash deploy.sh $NAME"
