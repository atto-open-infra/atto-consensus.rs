#!/usr/bin/env bash
set -euo pipefail
umask 077
work=$(mktemp -d)
export ATTO_FIXTURES=$work
declare -A pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait || true
  rm -rf "$work"
}
trap cleanup EXIT
(
 cd "$work"
 apt-get download etcd-server etcd-client
 for package in ./*.deb; do dpkg-deb -x "$package" bin; done
 for group in client peer; do
   openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=$group-ca" -keyout "$group-ca.key" -out "$group-ca.pem" 2>/dev/null
 done
 issue() {
   local name=$1 group=$2 usage=$3
   openssl req -newkey rsa:2048 -nodes -subj "/CN=$name" -keyout "$name.key" -out "$name.csr" 2>/dev/null
   printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=%s\n' "$usage" > extension
   openssl x509 -req -in "$name.csr" -CA "$group-ca.pem" -CAkey "$group-ca.key" -CAcreateserial -days 1 -extfile extension -out "$name.pem"
 }
 issue probe client clientAuth
 for i in 1 2 3; do
   issue "node$i" client serverAuth
   issue "peer$i" peer serverAuth,clientAuth
 done
)
export PATH="$work/bin/usr/bin:$PATH"
export ETCDCTL_API=3
cluster=n1=https://127.0.0.1:12381,n2=https://127.0.0.1:12382,n3=https://127.0.0.1:12383
start() {
 local i=$1 c="https://127.0.0.1:1237$1" p="https://127.0.0.1:1238$1"
 etcd --name "n$i" --data-dir "$work/db$i" --initial-cluster "$cluster" \
   --listen-client-urls "$c" --advertise-client-urls "$c" --listen-peer-urls "$p" --initial-advertise-peer-urls "$p" \
   --client-cert-auth --trusted-ca-file "$work/client-ca.pem" --cert-file "$work/node$i.pem" --key-file "$work/node$i.key" \
   --peer-client-cert-auth --peer-trusted-ca-file "$work/peer-ca.pem" --peer-cert-file "$work/peer$i.pem" --peer-key-file "$work/peer$i.key" >"$work/n$i.log" 2>&1 &
 pids[$i]=$!
}
stop() {
 kill -KILL "${pids[$1]}"
 wait "${pids[$1]}" || true
 unset "pids[$1]"
}
ctl() {
 local i=$1
 shift
 etcdctl --endpoints="https://127.0.0.1:1237$i" --cacert="$work/client-ca.pem" --cert="$work/probe.pem" --key="$work/probe.key" --dial-timeout=2s --command-timeout=3s "$@"
}
ready() {
 for attempt in {1..20}; do
   if ctl "$1" endpoint health >/dev/null 2>&1; then return; fi
   sleep 1
 done
 tail -20 "$work/n$1.log"
 return 1
}
probe() {
 ATTO_NODE=$1 ATTO_PHASE=$2 cargo test --features etcd --test cluster -- --ignored --nocapture
}
for i in 1 2 3; do start "$i"; done
for i in 1 2 3; do ready "$i"; done
if etcdctl --endpoints=https://127.0.0.1:12371 --cacert="$work/client-ca.pem" --command-timeout=3s get unauthorized; then exit 1; fi
for i in 1 2 3; do
 status=$(ctl "$i" endpoint status -w json)
 export ATTO_CLUSTER_ID=$(echo "$status" | grep -oE '"cluster_id":[0-9]+' | cut -d: -f2)
 member=$(echo "$status" | grep -oE '"member_id":[0-9]+' | cut -d: -f2)
 elected=$(echo "$status" | grep -oE '"leader":[0-9]+' | cut -d: -f2)
 if [[ "$member" == "$elected" ]]; then leader=$i; fi
done
if [[ -n "${ATTO_ACTOR_HOST:-}" ]]; then
  timeout 75 node tests/actor-host.mjs
fi
probe "$leader" create
echo "Stopping elected leader n$leader"
stop "$leader"
left=("${!pids[@]}")
ready "${left[0]}"
probe "${left[0]}" majority
stop "${left[1]}"
sleep 3
if ctl "${left[0]}" put "/atto/v1/$ATTO_CLUSTER_ID/qualification/forbidden" invalid; then exit 1; fi
probe "${left[0]}" minority
start "$leader"
ready "$leader"
probe "$leader" recover
start "${left[1]}"
ready "${left[1]}"
probe "${left[1]}" recover
