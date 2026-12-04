#!/bin/sh
# Install the official k3s binary and airgap images used by native EKS nodes.
set -eu
eks_repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
eks_runtime="$eks_repo/.tools/eks"
eks_work="$eks_repo/.work/eks-install-$$"
umask 077
mkdir -p "$eks_runtime" "$eks_repo/.work"
mkdir "$eks_work"
trap 'rm -rf -- "$eks_work"' EXIT HUP INT TERM
for eks_name in k3s k3s-airgap-images-amd64.tar.zst; do
    case "$eks_name" in
        k3s) eks_hash=959c9310a6ab893958d1c95bc5d7609de9d7884630c8832180f059369b6dc331 ;;
        *) eks_hash=2e3d6d14bbbeb8c16f1849cca8da48887c5a7ddceb1cc2bf60be63e4fa8c63f3 ;;
    esac
    if [ -f "$eks_runtime/$eks_name" ]; then
        printf '%s  %s\n' "$eks_hash" "$eks_runtime/$eks_name" | sha256sum -c -
        continue
    fi
    curl -fL --retry 2 --max-time 600 \
        "https://github.com/k3s-io/k3s/releases/download/v1.35.0%2Bk3s1/$eks_name" \
        -o "$eks_work/$eks_name"
    printf '%s  %s\n' "$eks_hash" "$eks_work/$eks_name" | sha256sum -c -
    mv "$eks_work/$eks_name" "$eks_runtime/$eks_name"
done
printf 'Installed k3s v1.35.0+k3s1 in %s\n' "$eks_runtime"
printf 'Native EKS also needs QEMU, OpenSSH and the Debian cloud image from scripts/install-ec2-runtime.py.\n'
