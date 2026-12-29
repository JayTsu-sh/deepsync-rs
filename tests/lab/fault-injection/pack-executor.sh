#!/usr/bin/env bash
# Package the callback binaries with the runner's userspace runtime for older LiSA guests.
set -euo pipefail
test "$(uname -m)" = x86_64
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
for lib in ld-linux-x86-64.so.2 libc.so.6 libm.so.6 libgcc_s.so.1; do
  install -m 755 "/lib/x86_64-linux-gnu/$lib" "$dir/$lib"
done
install -m 755 "${LAB_SCAN_CALLBACK_DRIVER:?}" "$dir/scan"
install -m 755 "${LAB_COPY_RESULT_CALLBACK_DRIVER:?}" "$dir/copy"
cd "$dir"
for task in scan copy; do
  entry=scan_generation_callback_entrypoint
  if [[ $task == copy ]]; then entry=copy_generation_callback_entrypoint; fi
  ./ld-linux-x86-64.so.2 --library-path . "./$task" --ignored --exact "$entry" --list |
    grep -Fxq "$entry: test"
done
tar -cf - scan copy ld-linux-x86-64.so.2 libc.so.6 libm.so.6 libgcc_s.so.1
