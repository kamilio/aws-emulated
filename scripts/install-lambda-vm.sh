#!/bin/sh
# Install a pinned kernel and the Rust init used by native workload VMs.
set -eu
[ "$(uname -s)" = Linux ] && [ "$(uname -m)" = x86_64 ] || {
    echo 'The native workload VM runtime currently requires Linux x86_64.' >&2
    exit 1
}
lambda_repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
lambda_work="$lambda_repo/.work/lambda-vm-install-$$"
lambda_runtime="$lambda_repo/.tools/lambda-vm"
mkdir -p "$lambda_repo/.work"
mkdir "$lambda_work"
trap 'rm -rf -- "$lambda_work"' EXIT HUP INT TERM
umask 077
curl -fL --retry 2 \
    https://dl-cdn.alpinelinux.org/alpine/v3.22/main/x86_64/linux-virt-6.12.120-r0.apk \
    -o "$lambda_work/kernel.apk"
printf '%s  %s\n' \
    39f7de2e7b08e25a79f39b87c6f21ac23eaa65e9e36cb9dc5351b5e4ca28979c \
    "$lambda_work/kernel.apk" | sha256sum -c -
mkdir "$lambda_work/package" "$lambda_work/runtime" "$lambda_work/runtime/modules"
lambda_modules='kernel/net/core/failover.ko.gz
kernel/drivers/net/net_failover.ko.gz
kernel/drivers/net/virtio_net.ko.gz
kernel/fs/netfs/netfs.ko.gz
kernel/net/9p/9pnet.ko.gz
kernel/fs/9p/9p.ko.gz
kernel/net/9p/9pnet_virtio.ko.gz
kernel/drivers/block/virtio_blk.ko.gz
kernel/lib/crc16.ko.gz
kernel/crypto/crc32c_generic.ko.gz
kernel/fs/mbcache.ko.gz
kernel/fs/jbd2/jbd2.ko.gz
kernel/fs/ext4/ext4.ko.gz'
# The official package is checksum-pinned above. Extract only the boot files we use.
tar --ignore-zeros --warning=no-unknown-keyword -xzf "$lambda_work/kernel.apk" \
    -C "$lambda_work/package" boot/vmlinuz-virt boot/config-6.12.120-0-virt \
    lib/modules/6.12.120-0-virt/modules.dep \
    $(printf '%s\n' "$lambda_modules" | sed 's|^|lib/modules/6.12.120-0-virt/|')
cp "$lambda_work/package/boot/vmlinuz-virt" "$lambda_work/runtime/vmlinuz"
for lambda_module in $lambda_modules; do
    lambda_name=$(basename "$lambda_module" .gz)
    gzip -dc "$lambda_work/package/lib/modules/6.12.120-0-virt/$lambda_module" \
        > "$lambda_work/runtime/modules/$lambda_name"
    printf '%s\n' "$lambda_name" >> "$lambda_work/runtime/modules/order"
done
rustup target add x86_64-unknown-linux-musl
cargo build --locked --release --manifest-path "$lambda_repo/Cargo.toml" \
    --target-dir "$lambda_work/build" --target x86_64-unknown-linux-musl \
    -p aws-emulated-guest
cp "$lambda_work/build/x86_64-unknown-linux-musl/release/aws-emulated-guest" "$lambda_work/runtime/init"
printf '%s\n' 'Alpine linux-virt 6.12.120-r0 (GPL-2.0-only)' \
    'https://dl-cdn.alpinelinux.org/alpine/v3.22/main/x86_64/linux-virt-6.12.120-r0.apk' \
    'sha256:39f7de2e7b08e25a79f39b87c6f21ac23eaa65e9e36cb9dc5351b5e4ca28979c' \
    > "$lambda_work/runtime/kernel-source"
# Publish complete files; a failed build leaves the previous installation intact.
mkdir -p "$lambda_runtime/modules"
for lambda_file in vmlinuz init kernel-source; do
    cp "$lambda_work/runtime/$lambda_file" "$lambda_runtime/$lambda_file.new"
    mv "$lambda_runtime/$lambda_file.new" "$lambda_runtime/$lambda_file"
done
for lambda_file in "$lambda_work/runtime/modules/"*; do
    lambda_name=$(basename "$lambda_file")
    cp "$lambda_file" "$lambda_runtime/modules/$lambda_name.new"
    mv "$lambda_runtime/modules/$lambda_name.new" "$lambda_runtime/modules/$lambda_name"
done
printf 'Installed native workload kernel and Rust init in %s\n' "$lambda_runtime"
