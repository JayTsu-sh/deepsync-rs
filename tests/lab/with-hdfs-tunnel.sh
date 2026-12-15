#!/usr/bin/env bash
# HDFS matrix tunnel v2
set -euo pipefail
umask 077

managed=false
client_faults=false
certify_kdcs=false
after_gateway=""
case "${1:-}" in
  --client-faults) client_faults=true; shift ;;
  --certify-kdcs) certify_kdcs=true; shift ;;
  --after-gateway)
    after_gateway="${2:-}"
    case "$after_gateway" in 10.128.135.16[14]) ;; *) exit 2 ;; esac
    shift 2
    ;;
esac
launching=false
cancel_pending=false
script_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
probe_pid=""
tunnel_pid=""
fault_proxy_pid=""
command_pid=""
terminate_command() {
  if [[ "$launching" == true ]]; then
    cancel_pending=true
    return
  fi
  trap '' INT TERM HUP
  if [[ -n "$command_pid" ]]; then
    local deadline=230
    if [[ "$managed" == true ]]; then
      # 主动取消沿用控制器的 65 秒收尾。转发消失时无法远端清理，只等待接收端回收。
      deadline=65
      if [[ "${1:-143}" == 1 ]]; then deadline=10; fi
    fi
    kill -TERM -- "-$command_pid" 2>/dev/null || kill -TERM "$command_pid" 2>/dev/null || true
    python3 -c 'import os, signal, sys, time
time.sleep(int(sys.argv[2]))
try:
    os.killpg(int(sys.argv[1]), signal.SIGKILL)
except ProcessLookupError:
    pass' "$command_pid" "$deadline" &
    local watchdog=$!
    wait "$command_pid" 2>/dev/null || true
    # watchdog 继承忽略 TERM，快速退出时也必须立即回收它并释放共享锁。
    kill -KILL "$watchdog" 2>/dev/null || true
    wait "$watchdog" 2>/dev/null || true
    kill -KILL -- "-$command_pid" 2>/dev/null || true
    command_pid=""
  fi
  exit "${1:-143}"
}

stop_tunnel() {
  local elapsed
  [[ -n "$tunnel_pid" ]] || return 0
  kill "$tunnel_pid" 2>/dev/null || true
  for (( elapsed = 0; elapsed < 20; elapsed++ )); do
    kill -0 "$tunnel_pid" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "$tunnel_pid" 2>/dev/null; then kill -KILL "$tunnel_pid" 2>/dev/null || true; fi
  wait "$tunnel_pid" 2>/dev/null || true
  tunnel_pid=""
}

cleanup() {
  local status=$?
  trap - EXIT
  trap '' INT TERM HUP
  if [[ -n "$probe_pid" ]]; then
    kill "$probe_pid" 2>/dev/null || true
    wait "$probe_pid" 2>/dev/null || true
  fi
  if [[ -n "$fault_proxy_pid" ]]; then
    kill "$fault_proxy_pid" 2>/dev/null || true
    wait "$fault_proxy_pid" 2>/dev/null || true
  fi
  stop_tunnel
  rm -rf -- "$runtime"
  exit "$status"
}

if [[ -v LAB_HDFS_MANAGED_DIR ]]; then
  managed=true
  managed_root="$LAB_HDFS_MANAGED_DIR"
  [[ "$managed_root" == /* && -d "$managed_root" && ! -L "$managed_root" && -O "$managed_root" &&
    "$(stat -c %a -- "$managed_root")" == 700 ]] || {
    echo 'LAB_HDFS_MANAGED_DIR must be an absolute, private attempt directory owned by the runner' >&2
    exit 2
  }
  runtime="$managed_root/tunnel"
  mkdir -- "$runtime"
  trap cleanup EXIT
  trap terminate_command INT TERM HUP
fi

ci_dir="${LAB_HDFS_CI_DIR:-$HOME/.local/share/terrasync-hdfs-ci}"
[[ "$ci_dir" == /* ]] || ci_dir="$PWD/$ci_dir"
nss="$ci_dir/pkg/usr/lib/x86_64-linux-gnu/libnss_wrapper.so"
for file in "$ci_dir/tunnel_key" "$ci_dir/known_hosts" "$ci_dir/client.keytab" "$nss"; do
  [[ -r "$file" ]] || { echo "HDFS tunnel prerequisite unavailable: $file" >&2; exit 2; }
done
[[ $# -gt 0 ]] || { echo 'HDFS tunnel requires a command' >&2; exit 2; }
# The shared runner allows other OS users. Refuse to expose the forwarded ports
# unless the root-owned, narrow output rules are still installed. Jobs running
# as github-runner already share the same runner credentials and trust boundary.
[[ "$(id -u)" == 1000 ]] || { echo 'HDFS tunnel requires the CI uid 1000' >&2; exit 2; }
rules="$(timeout --kill-after=1s 5s sudo -n /usr/sbin/nft list table inet terrasync_hdfs)" || {
  echo 'HDFS tunnel firewall cannot be verified' >&2; exit 2;
}
normalized_rules="$(printf '%s' "$rules" | python3 -c 'import sys; print(" ".join(sys.stdin.read().split()))')"
primary_gateway=10.128.135.164
primary_kdc=10.30.3.164:88
replica_kdc=10.30.3.161:88
primary_kdc_forward=127.0.0.164:10088
replica_kdc_forward=127.0.0.161:10088
gateways=("$primary_gateway")
forwards=(
  127.0.0.160:8020:10.30.3.160:8020
  127.0.0.162:8020:10.30.3.162:8020
  127.0.0.161:9866:10.30.3.161:9866
  127.0.0.163:9866:10.30.3.163:9866
  127.0.0.164:9866:10.30.3.164:9866
  "$primary_kdc_forward:$primary_kdc"
)
single_rules='table inet terrasync_hdfs { chain output { type filter hook output priority filter; policy accept; ip daddr { 127.0.0.160, 127.0.0.162 } tcp dport 8020 meta skuid != 1000 reject with icmp port-unreachable ip daddr { 127.0.0.161, 127.0.0.163, 127.0.0.164 } tcp dport 9866 meta skuid != 1000 reject with icmp port-unreachable ip daddr 127.0.0.164 tcp dport 10088 meta skuid != 1000 reject with icmp port-unreachable } }'
dual_kdc_rule='ip daddr { 127.0.0.161, 127.0.0.164 } tcp dport 10088'
dual_rules="${single_rules/ip daddr 127.0.0.164 tcp dport 10088/$dual_kdc_rule}"
if [[ "$normalized_rules" == "$dual_rules" ]]; then
  gateways+=(10.128.135.161)
  forwards+=("$replica_kdc_forward:$replica_kdc")
  if [[ "$after_gateway" == "$primary_gateway" ]]; then
    gateways=("${gateways[1]}" "${gateways[0]}")
  fi
elif [[ "$normalized_rules" == "$single_rules" ]]; then
  echo 'HDFS backup gateway and KDC require the updated runner firewall' >&2
else
  echo 'HDFS tunnel firewall configuration differs from the approved rules' >&2
  exit 2
fi
if [[ "$certify_kdcs" == true ]]; then
  (( ${#gateways[@]} == 2 )) || { echo 'HDFS KDC certification requires the dual-KDC runner firewall' >&2; exit 2; }
  command -v kinit >/dev/null || { echo 'HDFS KDC certification requires kinit' >&2; exit 2; }
fi
ssh_forwards=()
targets=()
for forward in "${forwards[@]}"; do
  targets+=("${forward#*:*:}")
  if [[ "$client_faults" == true && "$forward" =~ :(8020|9866)$ ]]; then
    continue
  fi
  ssh_forwards+=(-L "$forward")
done
if [[ "$managed" == false ]]; then
  # 故障控制端需要从工作进程访问绝对路径，避免超过 Unix socket 路径上限。
  runtime_parent="${RUNNER_TEMP:-/tmp}"
  if [[ "$client_faults" == true ]]; then runtime_parent=/tmp; fi
  runtime="$(mktemp -d "$runtime_parent/deepsync-hdfs-tunnel.XXXXXXXX")"
  trap terminate_command INT TERM HUP
  trap cleanup EXIT
fi

# Only these processes resolve the data-network hostnames to loopback forwards.
# Keep existing host entries for the other lab backends; strip comments because
# libnss-wrapper rejects them in NSS_WRAPPER_HOSTS.
sed -E '/^[[:space:]]*(#|$)/d; s/[[:space:]]+#.*$//' /etc/hosts > "$runtime/hosts"
cat >> "$runtime/hosts" <<'HOSTS'
127.0.0.160 rocky97-no2-01.hdfs.internal rocky97-no2-01
127.0.0.161 rocky97-no2-02.hdfs.internal rocky97-no2-02
127.0.0.162 rocky97-no3-01.hdfs.internal rocky97-no3-01
127.0.0.163 rocky97-no3-02.hdfs.internal rocky97-no3-02
127.0.0.164 rocky97-no4-01.hdfs.internal rocky97-no4-01
HOSTS
write_krb5_config() {
  local output="$1" kdc
  shift
  {
    cat <<'KRB'
[libdefaults]
 default_realm = HDFS.INTERNAL
 dns_lookup_kdc = false
 rdns = false
 dns_canonicalize_hostname = false
 udp_preference_limit = 1
[realms]
 HDFS.INTERNAL = {
KRB
    for kdc in "$@"; do printf '  kdc = %s\n' "$kdc"; done
    cat <<'KRB'
 }
[domain_realm]
 .hdfs.internal = HDFS.INTERNAL
KRB
  } > "$output"
}
cat > "$runtime/core-site.xml" <<'XML'
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://hdfscluster</value></property>
  <property><name>hadoop.security.authentication</name><value>kerberos</value></property>
  <property><name>hadoop.rpc.protection</name><value>authentication</value></property>
</configuration>
XML
cat > "$runtime/hdfs-site.xml" <<'XML'
<configuration>
  <property><name>dfs.nameservices</name><value>hdfscluster</value></property>
  <property><name>dfs.ha.namenodes.hdfscluster</name><value>nn1,nn2</value></property>
  <property><name>dfs.namenode.rpc-address.hdfscluster.nn1</name><value>rocky97-no2-01.hdfs.internal:8020</value></property>
  <property><name>dfs.namenode.rpc-address.hdfscluster.nn2</name><value>rocky97-no3-01.hdfs.internal:8020</value></property>
  <property><name>dfs.client.failover.proxy.provider.hdfscluster</name><value>org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider</value></property>
  <property><name>dfs.client.use.datanode.hostname</name><value>true</value></property>
  <property><name>dfs.data.transfer.protection</name><value>authentication</value></property>
</configuration>
XML
start_tunnel() {
  local gateway="$1" socket="./ready-${1##*.}" probe_status=0
  launching=true
  (
    cd -- "$runtime" || exit 1
    # 私有 Unix socket 通过同一 SSH 会话确认远端 TCP 路由。
    # 网关 SSH 账号由独立环境提供，不随仓库名称改动。
    exec ssh -F /dev/null -N -T -D "$socket" -i "$ci_dir/tunnel_key" \
      -o BatchMode=yes -o IdentitiesOnly=yes -o IdentityAgent=none -o ConnectTimeout=10 -o ExitOnForwardFailure=yes \
      -o ServerAliveInterval=10 -o ServerAliveCountMax=3 -o StrictHostKeyChecking=yes \
      -o "UserKnownHostsFile=$ci_dir/known_hosts" -o GlobalKnownHostsFile=/dev/null \
      "${ssh_forwards[@]}" "terrasync-fwd@$gateway"
  ) </dev/null &
  tunnel_pid=$!
  (
    cd -- "$runtime" || exit 1
    # 托管验收只暂存这个入口。探测随隧道运行，避免依赖 Runner 安装目录外的代码。
    exec python3 - "$socket" 10 "${targets[@]}" > reachable-targets <<'PY_PROBE'
import socket
import struct
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# TCP 无法辨别 active 和 standby，两个 NameNode 路由都必须可达。
MINIMUM_ROUTES = (("NameNode", "8020", 2), ("DataNode", "9866", 2), ("KDC", "88", 1))


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("readiness budget exhausted")
    return seconds


def read_exactly(stream, size, deadline):
    reply = bytearray()
    while len(reply) < size:
        stream.settimeout(remaining(deadline))
        chunk = stream.recv(size - len(reply))
        if not chunk:
            raise ConnectionError("gateway closed SOCKS connection")
        reply.extend(chunk)
    return reply


def check_destination(stream, address, port, deadline):
    # SOCKS4 CONNECT 仅发送 IPv4 地址和端口，不向目标服务发送应用数据。
    request = struct.pack("!BBH4sx", 4, 1, port, socket.inet_aton(address))
    stream.settimeout(remaining(deadline))
    stream.sendall(request)
    if read_exactly(stream, 8, deadline)[:2] != b"\x00\x5a":
        raise ConnectionError("gateway refused the TCP connection")


def check_route(path, endpoint, deadline):
    address, port = endpoint.split(":")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
            while True:
                stream.settimeout(remaining(deadline))
                try:
                    stream.connect(path)
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    time.sleep(min(0.05, remaining(deadline)))
            check_destination(stream, address, int(port), deadline)
    except OSError as error:
        return f"HDFS forwarded target {endpoint} unavailable ({error})"
    return None


def main():
    path, budget, *endpoints = sys.argv[1:]
    deadline = time.monotonic() + int(budget)
    # 等待监听和所有目标共用同一个截止时间。
    while not Path(path).is_socket():
        if time.monotonic() >= deadline:
            print("HDFS SSH readiness socket did not appear", file=sys.stderr)
            return 1
        time.sleep(0.05)
    unique_endpoints = dict.fromkeys(endpoints)
    reachable = []
    with ThreadPoolExecutor(max_workers=max(1, len(unique_endpoints))) as pool:
        checks = {
            endpoint: pool.submit(check_route, path, endpoint, deadline)
            for endpoint in unique_endpoints
        }
        for endpoint, check in checks.items():
            if error := check.result():
                print(error, file=sys.stderr)
            else:
                reachable.append(endpoint)

    counts = Counter(endpoint.rsplit(":", 1)[1] for endpoint in reachable)
    ready = True
    for role, port, required in MINIMUM_ROUTES:
        if counts[port] < required:
            print(
                f"HDFS {role} routes: {counts[port]} reachable, need {required}",
                file=sys.stderr,
            )
            ready = False
    if not ready:
        return 1
    for endpoint in reachable:
        print(endpoint)
    return 0


sys.exit(main())
PY_PROBE
  ) </dev/null &
  probe_pid=$!
  launching=false
  [[ "$cancel_pending" == false ]] || terminate_command
  while kill -0 "$probe_pid" 2>/dev/null && kill -0 "$tunnel_pid" 2>/dev/null; do
    sleep 0.1
  done
  if ! kill -0 "$tunnel_pid" 2>/dev/null; then
    kill "$probe_pid" 2>/dev/null || true
  fi
  wait "$probe_pid" || probe_status=$?
  probe_pid=""
  if [[ "$client_faults" == false ]]; then
    rm -f -- "$runtime/$socket" || return 1
  fi
  (( probe_status == 0 )) && kill -0 "$tunnel_pid" 2>/dev/null
}

selected_gateway=""
for gateway in "${gateways[@]}"; do
  if start_tunnel "$gateway"; then
    selected_gateway="$gateway"
    break
  fi
  echo "HDFS tunnel did not become ready via $gateway" >&2
  stop_tunnel
done
[[ -n "$selected_gateway" ]] || exit 1
if (( ${#gateways[@]} == 1 )); then
  write_krb5_config "$runtime/krb5.conf" "$primary_kdc_forward"
elif grep -Fxq -- "$primary_kdc" "$runtime/reachable-targets"; then
  write_krb5_config "$runtime/krb5.conf" "$primary_kdc_forward" "$replica_kdc_forward"
else
  grep -Fxq -- "$replica_kdc" "$runtime/reachable-targets" || exit 1
  write_krb5_config "$runtime/krb5.conf" "$replica_kdc_forward" "$primary_kdc_forward"
fi
check_forwards() {
  if ! kill -0 "$tunnel_pid" 2>/dev/null ||
     { [[ -n "$fault_proxy_pid" ]] && ! kill -0 "$fault_proxy_pid" 2>/dev/null; }; then
    echo 'HDFS tunnel or fault proxy exited' >&2
    terminate_command 1
  fi
}
check_forwards
echo "HDFS tunnel ready via $selected_gateway" >&2
if [[ "$client_faults" == true ]]; then
  export LAB_HDFS_CLIENT_FAULT_SOCKET="$runtime/fault"
  export LAB_HDFS_CLIENT_FAULT_PROXY="$script_dir/hdfs-client-fault-proxy.py"
  launching=true
  (
    cd -- "$runtime" || exit 1
    exec python3 "$LAB_HDFS_CLIENT_FAULT_PROXY" serve "./ready-${selected_gateway##*.}" ./fault
  ) &
  fault_proxy_pid=$!
  launching=false
  [[ "$cancel_pending" == false ]] || terminate_command
  for _ in {1..100}; do
    [[ -S "$LAB_HDFS_CLIENT_FAULT_SOCKET" ]] && break
    check_forwards
    sleep 0.05
  done
  [[ -S "$LAB_HDFS_CLIENT_FAULT_SOCKET" ]] || { echo 'HDFS client fault proxy did not start' >&2; exit 1; }
fi
export LD_PRELOAD="$nss${LD_PRELOAD:+:$LD_PRELOAD}" NSS_WRAPPER_HOSTS="$runtime/hosts"
export NSS_WRAPPER_PASSWD=/etc/passwd NSS_WRAPPER_GROUP=/etc/group KRB5_CONFIG="$runtime/krb5.conf"
export LAB_HDFS_LOCATION='hdfs://terrasync-lab-ci%40HDFS.INTERNAL@hdfscluster/'
export LAB_HDFS_ADMIN_USER='terrasync-lab-ci@HDFS.INTERNAL' LAB_HDFS_CONFIG_DIR="$runtime"
export LAB_HDFS_KEYTAB="$ci_dir/client.keytab" LAB_HDFS_BASE_PATH='/tmp/terrasync-nightly/terrasync-lab-ci'
export LAB_HDFS_FINGERPRINT="hdfscluster-kerberos/10.30.3.160+10.30.3.162/ssh-gateway-$selected_gateway"
export LAB_HDFS_TUNNEL_GATEWAY="$selected_gateway"
check_forwards
if [[ "$certify_kdcs" == true ]]; then
  certify_kdc() {
    local role="$1" forward="$2" config="$runtime/krb5-$1.conf"
    write_krb5_config "$config" "$forward" || return 1
    # 单 KDC 配置和进程内票据让两个结果独立于回退路由及调用者的缓存。
    if KRB5_CONFIG="$config" KRB5CCNAME=MEMORY:deepsync-kdc-check KRB5_TRACE=/dev/null \
      timeout --foreground --kill-after=1s 5s kinit -k -t "$LAB_HDFS_KEYTAB" "$LAB_HDFS_ADMIN_USER" \
      </dev/null >/dev/null 2>&1; then
      echo "HDFS $role KDC ticket: passed" >&2
    else
      echo "HDFS $role KDC ticket: failed" >&2
      return 1
    fi
  }
  kdc_status=0
  certify_kdc primary "$primary_kdc_forward" || kdc_status=1
  check_forwards
  certify_kdc replica "$replica_kdc_forward" || kdc_status=1
  check_forwards
  (( kdc_status == 0 )) || exit "$kdc_status"
fi
launching=true
setsid "$@" &
command_pid=$!
launching=false
[[ "$cancel_pending" == false ]] || terminate_command
command_status=0
# wait -n 会跳过登记前已退出的子进程。启动交接和运行期间都要检查转发进程。
while kill -0 "$command_pid" 2>/dev/null; do
  check_forwards
  sleep 0.2
done
wait "$command_pid" || command_status=$?
if [[ "$managed" == true ]]; then
  kill -KILL -- "-$command_pid" 2>/dev/null || true
fi
command_pid=""
(( command_status == 0 )) || exit "$command_status"
check_forwards
