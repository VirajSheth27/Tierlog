#!/usr/bin/env bash
# Writes ~/.cache/tierlog-aws/ssh_config for an env: loadgen-1 is the jump host (alias lg1),
# every other machine is reached through it by its role name (node-1, broker-3, ...).
set -euo pipefail
ENV="${1:?env}"; ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
C="${TIERLOG_AWS_CACHE:-$HOME/.cache/tierlog-aws}"
bash "$ROOT/aws/scripts/tf.sh" "$ENV" output -json > "$C/$ENV-outputs.json"
python3 -I - "$C" "$ENV" <<'PY'
import json,sys
c,env=sys.argv[1],sys.argv[2]; o=json.load(open(f"{c}/{env}-outputs.json"))
lines=[f"Host lg1 loadgen-1\n  HostName {o['loadgen1_public_ip']['value']}\n  User ec2-user"]
for k,ip in o["private_ips"]["value"].items():
    if k!="loadgen-1": lines.append(f"Host {k}\n  HostName {ip}\n  User ec2-user\n  ProxyJump lg1")
lines.append(f"""Host *
  IdentityFile {c}/ssh/id_ed25519
  StrictHostKeyChecking no
  UserKnownHostsFile /dev/null
  LogLevel ERROR
  ConnectTimeout 10
  ControlMaster auto
  ControlPath {c}/ssh/cm-%r@%h:%p
  ControlPersist 10m
  ServerAliveInterval 15""")
open(f"{c}/ssh_config","w").write("\n".join(lines)+"\n")
PY
echo "$C/ssh_config"
