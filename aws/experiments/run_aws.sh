#!/usr/bin/env bash
# Runs one AWS test from the Mac and saves evidence under aws/results/<env>/<test>/<timestamp>/.
#   aws/experiments/run_aws.sh basic|scaled smoke|B1|B2|B3|B9|B10|E3
# Load always comes from both loadgens, R/2 each. CloudWatch evidence and the
# loadgen-CPU validity check are added afterwards by evidence.sh (metrics lag 2-3 min).
set -euo pipefail
ENV="${1:?env}"; TEST="${2:?test}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
C="${TIERLOG_AWS_CACHE:-$HOME/.cache/tierlog-aws}"
export AWS_REGION=us-east-1
OUTS="$C/$ENV-outputs.json"
[[ -f "$OUTS" ]] || bash "$ROOT/aws/scripts/tf.sh" "$ENV" output -json > "$OUTS"
out() { python3 -I -c "import json,sys;v=json.load(open('$OUTS'))[sys.argv[1]]['value'];print(v if isinstance(v,str) else json.dumps(v))" "$1"; }
ipof() { python3 -I -c "import json,sys;print(json.load(open('$OUTS'))['private_ips']['value'][sys.argv[1]])" "$1"; }
idof() { python3 -I -c "import json,sys;print(json.load(open('$OUTS'))['instance_ids']['value'][sys.argv[1]])" "$1"; }
BOOT="$(out bootstrap_servers)"; CTRL="$(out controller_addrs)"
SSH=(ssh -n -F "$C/ssh_config")
on() { local h="$1"; shift; "${SSH[@]}" "$h" "$@"; }
TS="$(date -u +%Y%m%dT%H%M%SZ)"
DIR="$ROOT/aws/results/$ENV/$TEST/$TS"; mkdir -p "$DIR"
log() { echo "[$(date -u +%T)] $*" | tee -a "$DIR/run.log"; }
now_ms() { python3 -I -c 'import time;print(int(time.time()*1000))'; }

# Refuse to start a test that can't finish 15 min before the self-destruct.
deadline=$(on lg1 cat /etc/tierlog/terminate_at)
if (( $(date +%s) + ${MAX_MIN:-15} * 60 + 900 > deadline )); then
  log "REFUSED: less than ${MAX_MIN:-15}+15 min before terminate_at"; exit 1
fi

# bench <name> <total_rate> <duration> <size> <topic> [extra produce flags...]
# Runs on both loadgens in parallel (rate/2 each), copies results to $DIR/<name>/lgN/.
bench() {
  local name="$1" rate="$2" dur="$3" size="$4" topic="$5"; shift 5
  local half; half=$(python3 -I -c "print(round($rate/2, 1))")
  log "bench $name: total rate=$rate dur=$dur size=$size topic=$topic $*"
  ( while sleep 5; do
      for h in $(python3 -I -c "import json;print(' '.join(k for k in json.load(open('$OUTS'))['private_ips']['value'] if not k.startswith('loadgen')))"); do
        u=$(on "$h" "df --output=pcent / | tail -1 | tr -dc 0-9" 2>/dev/null || echo 0)
        if (( u > 80 )); then echo "[$(date -u +%T)] DISK GUARD: $h at ${u}% > 80%, stopping load" >> "$DIR/run.log"; on lg1 "pkill -INT tierlog-bench" || true; on loadgen-2 "pkill -INT tierlog-bench" || true; exit 0; fi
      done; done ) & local guard=$!
  local pids=()
  # Start the bench detached (setsid + nohup) so an SSH drop can't kill it, then poll for its exit marker.
  for lg in lg1 loadgen-2; do
    on "$lg" "rm -rf ~/runs/$name ~/runs/$name.exit; mkdir -p ~/runs; nohup setsid bash -c 'TIERLOG_BOOTSTRAP=$BOOT tierlog-bench produce --topic $topic --rate $half --duration $dur --size $size --run $name-$lg --out ~/runs/$name $* > ~/runs/$name.log 2>&1; echo done > ~/runs/$name.exit' >/dev/null 2>&1 < /dev/null &"
  done
  for lg in lg1 loadgen-2; do
    until on "$lg" "test -f ~/runs/$name.exit" 2>/dev/null; do sleep 3; done
  done
  kill $guard 2>/dev/null || true
  for lg in lg1 loadgen-2; do
    mkdir -p "$DIR/$name/$lg"
    "${SSH[@]}" "$lg" "cd ~/runs && tar cz --exclude=$name/acked.csv $name $name.log" | tar xz -C "$DIR/$name/$lg"
  done
}
# Sum acked/s and worst p99 over both loadgens.
summ() { python3 -I - "$DIR/$1" <<'PY'
import json,glob,sys
fs=glob.glob(sys.argv[1]+"/*/*/summary.json")
a=sum(json.load(open(f))["acked_per_s"] for f in fs); p=max(json.load(open(f))["latency"]["p99_ms"] for f in fs)
sk=sum(json.load(open(f))["skipped_client_backpressure"] for f in fs); fl=sum(json.load(open(f))["failed"] for f in fs)
print(f"{a:.0f} {p:.1f} {sk} {fl}")
PY
}
window() { echo "$1 $2" > "$DIR/window.txt"; }
nodes_logs() {
  for h in $(python3 -I -c "import json;print(' '.join(k for k in json.load(open('$OUTS'))['private_ips']['value'] if not k.startswith('loadgen')))"); do
    on "$h" "sudo journalctl -u 'tierlog-*' --since '-30 min' --no-pager | tail -400; echo; free -m; df -h /; sudo journalctl -k --no-pager | grep -i oom || true" > "$DIR/node-$h.log" 2>&1 || true
  done
}
C_FILE="$ROOT/aws/results/basic/C.txt"   # basic capacity, reused by scaled for like-for-like load

topic_ready() {  # create topic if missing: name partitions rf
  on lg1 "TIERLOG_BOOTSTRAP=$BOOT tierlog topic describe $1 >/dev/null 2>&1 || TIERLOG_BOOTSTRAP=$BOOT tierlog topic create $1 --partitions $2 --rf $3" | tee -a "$DIR/run.log"
}

case "$TEST" in
smoke)
  t0=$(now_ms); topic_ready smoke-$TS 12 "$([[ $ENV == basic ]] && echo 1 || echo 3)"
  on lg1 "TIERLOG_BOOTSTRAP=$BOOT tierlog cluster describe; TIERLOG_BOOTSTRAP=$BOOT tierlog topic describe smoke-$TS" > "$DIR/cluster.txt"
  bench smoke 1000 1m 1024 "smoke-$TS" --warmup 5s
  window "$t0" "$(now_ms)"; read -r a p sk fl <<<"$(summ smoke)"
  echo "smoke acked_per_s=$a p99_ms=$p failed=$fl -> $([[ $fl == 0 ]] && echo PASS || echo FAIL)" > "$DIR/verdict.txt" ;;

B1)  # capacity wall: fixed offered-rate steps of 1 min, 1 KB records (team's E1 size)
  # (A closed-loop probe hung loadgen-2 on the first attempt, so offered load is always capped.)
  topic_ready bench 12 1; t0=$(now_ms)
  if [[ $ENV == scaled && -f $C_FILE ]]; then Cb=$(cat "$C_FILE"); steps=$(python3 -I -c "print(' '.join(str(int($Cb*f)) for f in (0.5,1.0,2.0,3.0)))"); else steps="${B1_STEPS:-10000 20000 40000 60000 80000 100000}"; fi
  best=0; echo "offered,acked_per_s,p99_ms,skipped,failed" > "$DIR/steps.csv"
  for r in $steps; do
    bench "step-$r" "$r" 60s 1024 bench --warmup 10s --producers 2 --max-inflight 5000
    read -r a p sk fl <<<"$(summ step-$r)"; echo "$r,$a,$p,$sk,$fl" >> "$DIR/steps.csv"; log "step $r -> acked $a/s p99 ${p}ms skipped $sk"
    best=$(python3 -I -c "print(max($best,$a))")
  done
  window "$t0" "$(now_ms)"
  [[ $ENV == basic ]] && echo "$best" > "$C_FILE"
  echo "$TEST capacity: best=$best acked/s (1 KB, 12 partitions, RF 1). Steps in steps.csv" > "$DIR/verdict.txt" ;;

B2)  # overload at 1.3 x basic C
  Cb=$(cat "$C_FILE"); r=$(python3 -I -c "print(int($Cb*1.3))"); t0=$(now_ms)
  bench overload "$r" "${B2_DUR:-3m}" 1024 bench --warmup 10s --producers 2 --max-inflight 5000
  window "$t0" "$(now_ms)"; read -r a p sk fl <<<"$(summ overload)"
  v=$([[ $sk -gt 0 ]] && echo "PASS (back-pressure: skipped>0)" || echo "no back-pressure (keeps up)")
  echo "$TEST offered=$r acked_per_s=$a p99_ms=$p skipped=$sk failed=$fl -> $v" > "$DIR/verdict.txt" ;;

B3)  # network ceiling: 64 KB records, capped in-flight, closed loop, disk guard
  t0=$(now_ms)
  ( while sleep 5; do
      for h in $(python3 -I -c "import json;print(' '.join(k for k in json.load(open('$OUTS'))['private_ips']['value'] if not k.startswith('loadgen')))"); do
        u=$(on "$h" "df --output=pcent / | tail -1 | tr -dc 0-9" 2>/dev/null || echo 0)
        if (( u > 80 )); then echo "disk $h ${u}% > 80%: abort" >> "$DIR/run.log"; on lg1 "pkill -INT tierlog-bench" || true; on loadgen-2 "pkill -INT tierlog-bench" || true; exit 0; fi
      done; done ) & guard=$!
  bench net 0 "${B3_DUR:-90s}" 65536 bench --warmup 10s --producers 1 --max-inflight 200
  kill $guard 2>/dev/null || true
  window "$t0" "$(now_ms)"; read -r a p sk fl <<<"$(summ net)"
  mb=$(python3 -I -c "print(round($a*65536/1e6,1))")
  echo "$TEST acked_per_s=$a (~${mb} MB/s) p99_ms=$p failed=$fl; ceiling resource read from CloudWatch NetworkIn/EBSWriteBytes" > "$DIR/verdict.txt" ;;

B9)  # machine loss + recovery (B11): stop one TierLog instance under 0.5 C load
  Cb=$(cat "$C_FILE"); r=$(python3 -I -c "print(int($Cb*0.5))")
  if [[ $ENV == basic ]]; then victim=node-1; topic=bench; else victim=broker-4; topic=bench-r3; topic_ready bench-r3 12 3; fi
  vid=$(idof "$victim"); t0=$(now_ms)
  bench loss "$r" 420s 1024 "$topic" --warmup 5s --producers 2 --max-inflight 5000 &
  bp=$!; sleep 60
  ts_stop=$(now_ms); log "stop-instances $victim ($vid)"; aws ec2 stop-instances --instance-ids "$vid" >/dev/null
  aws ec2 wait instance-stopped --instance-ids "$vid"; ts_stopped=$(now_ms); log "stopped"
  sleep 120
  ts_start=$(now_ms); log "start-instances"; aws ec2 start-instances --instance-ids "$vid" >/dev/null
  aws ec2 wait instance-running --instance-ids "$vid"; ts_running=$(now_ms); log "running"
  wait $bp || true; window "$t0" "$(now_ms)"
  echo "stop_req=$ts_stop stopped=$ts_stopped start_req=$ts_start running=$ts_running" > "$DIR/events.txt"
  python3 -I - "$DIR" "$ts_stop" "$ts_start" <<'PY' > "$DIR/verdict.txt"
import csv,glob,sys
d,stop,start=sys.argv[1],int(sys.argv[2]),int(sys.argv[3])
acked={}
for f in glob.glob(d+"/loss/*/loss/timeseries.csv"):
    for r in csv.DictReader(open(f)):
        acked[int(r["unix_ms"])//1000]=acked.get(int(r["unix_ms"])//1000,0)+int(r["acked"])
secs=sorted(acked)
zero=[s for s in secs if s*1000>=stop and acked[s]==0]
first=next((s for s in secs if s*1000>=start and acked[s]>0),None)
out=f"zero_throughput_seconds={len(zero)}"
out+=f" recovery_s_from_start_req={first-start//1000 if first else 'none'}"
print("B9/B11 " + out)
PY
  ;;

B10)  # controller loss: stop the (leader) controller for 60 s
  Cb=$(cat "$C_FILE"); r=$(python3 -I -c "print(int($Cb*0.5))")
  if [[ $ENV == basic ]]; then victim=node-1; topic=bench; else
    topic=bench-r3; topic_ready bench-r3 12 3
    lead=$(on lg1 "TIERLOG_BOOTSTRAP=$BOOT tierlog controller status" | awk 'NR>1 && $3=="Leader"{print $1}' | cut -d: -f1)
    victim=$(python3 -I -c "import json;d=json.load(open('$OUTS'))['private_ips']['value'];print([k for k,v in d.items() if v=='$lead' and k.startswith('controller')][0])")
  fi
  t0=$(now_ms)
  bench ctl "$r" 150s 1024 "$topic" --warmup 5s --producers 2 --max-inflight 5000 --delivery-timeout 10s &
  bp=$!; sleep 30
  ts_stop=$(now_ms); log "systemctl stop tierlog-controller on $victim"; on "$victim" "sudo systemctl stop tierlog-controller"
  [[ $ENV == scaled ]] && { sleep 5; on lg1 "TIERLOG_BOOTSTRAP=$BOOT TIERLOG_CONTROLLERS=$CTRL tierlog controller status" >> "$DIR/run.log" 2>&1 || true; }
  sleep 55; ts_start=$(now_ms); log "systemctl start"; on "$victim" "sudo systemctl start tierlog-controller"
  wait $bp || true; window "$t0" "$(now_ms)"
  python3 -I - "$DIR" "$ts_stop" "$ts_start" <<'PY' > "$DIR/verdict.txt"
import csv,glob,sys
d,stop,start=sys.argv[1],int(sys.argv[2]),int(sys.argv[3])
ack={};fail={}
for f in glob.glob(d+"/ctl/*/ctl/timeseries.csv"):
    for r in csv.DictReader(open(f)):
        s=int(r["unix_ms"])//1000; ack[s]=ack.get(s,0)+int(r["acked"]); fail[s]=fail.get(s,0)+int(r["failed"])
during=[s for s in ack if stop//1000<=s<start//1000]
z=[s for s in during if ack[s]==0]
print(f"B10 seconds_with_zero_acks_while_controller_down={len(z)} of {len(during)}; failed_total={sum(fail.values())}")
PY
  ;;

E3)  # team E3 (crash recovery) on 3 brokers, N kills of the partition-0 leader
  [[ $ENV == scaled ]] || { echo "E3 runs on scaled only"; exit 1; }
  for b in broker-4 broker-5 broker-6; do on "$b" "sudo systemctl kill -s SIGKILL tierlog-broker" || true; done
  sleep 10; t=e3-$TS; topic_ready "$t" 3 3; t0=$(now_ms)
  bench e3 2000 "$(( ${KILLS:-3} * 25 + 30 ))s" 1024 "$t" --warmup 5s --delivery-timeout 60s &
  bp=$!; sleep 10
  echo "kill,leader_before,new_leader,new_leader_ms,rejoin_ms" > "$DIR/kills.csv"
  for k in $(seq 1 "${KILLS:-3}"); do
    ldr=$(on lg1 "TIERLOG_BOOTSTRAP=$BOOT tierlog topic describe $t" | awk '$1=="'$t'" && $2=="0"{print $3}')
    k0=$(now_ms); on "broker-$ldr" "sudo systemctl kill -s SIGKILL tierlog-broker"
    nl=""; while :; do nl=$(on lg1 "TIERLOG_BOOTSTRAP=$BOOT tierlog topic describe $t 2>/dev/null" | awk '$1=="'$t'" && $2=="0"{print $3}'); [[ -n "$nl" && "$nl" != "$ldr" ]] && break; (( $(now_ms) - k0 > 60000 )) && break; sleep 0.3; done
    k1=$(now_ms); sleep 10; on "broker-$ldr" "sudo systemctl start tierlog-broker"
    while :; do isr=$(on lg1 "TIERLOG_BOOTSTRAP=$BOOT tierlog topic describe $t 2>/dev/null" | awk '$1=="'$t'" && $2=="0"{print $7}'); [[ "$isr" == *"$ldr"* ]] && break; (( $(now_ms) - k0 > 120000 )) && break; sleep 0.5; done
    k2=$(now_ms); echo "$k,$ldr,$nl,$((k1-k0)),$((k2-k0))" >> "$DIR/kills.csv"; log "kill $k: leader $ldr -> $nl in $((k1-k0)) ms"
  done
  wait $bp || true; window "$t0" "$(now_ms)"
  python3 -I - "$DIR/kills.csv" <<'PY' > "$DIR/verdict.txt"
import csv,statistics,sys
r=list(csv.DictReader(open(sys.argv[1]))); x=[int(i["new_leader_ms"]) for i in r]
print(f"E3 kills={len(r)} new_leader_ms median={statistics.median(x):.0f} max={max(x)} (team local median 6460)")
PY
  ;;
*) echo "unknown test $TEST"; exit 1 ;;
esac
nodes_logs
cat "$DIR/verdict.txt"; log "evidence: $DIR (CloudWatch + validity via evidence.sh)"
