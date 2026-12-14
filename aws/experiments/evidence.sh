#!/usr/bin/env bash
# For every run of an env that has window.txt but no cloudwatch.csv: pull 1-minute CloudWatch
# metrics for all instances (CSV + PNG), then mark the run VALID/INVALID (loadgen CPU > 80%).
#   aws/experiments/evidence.sh basic|scaled
set -euo pipefail
ENV="${1:?env}"; ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
C="${TIERLOG_AWS_CACHE:-$HOME/.cache/tierlog-aws}"; export AWS_REGION=us-east-1
OUTS="$C/$ENV-outputs.json"
for w in "$ROOT"/aws/results/"$ENV"/*/*/window.txt; do
  d="$(dirname "$w")"; [[ -f "$d/cloudwatch.csv" ]] && continue
  read -r t0 t1 < "$w"
  python3 -I - "$OUTS" "$t0" "$t1" "$d" <<'PY'
import json,subprocess,sys,datetime as dt,csv
outs,t0,t1,d=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]),sys.argv[4]
ids=json.load(open(outs))["instance_ids"]["value"]
iso=lambda ms: dt.datetime.fromtimestamp(ms/1000,dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
start,end=iso(t0-60000),iso(t1+120000)
metrics=[("CPUUtilization","Average"),("NetworkIn","Sum"),("NetworkOut","Sum"),("EBSWriteBytes","Sum"),("EBSWriteOps","Sum"),("CPUCreditBalance","Average")]
q=[];names={}
for i,(name,iid) in enumerate(ids.items()):
    for j,(m,st) in enumerate(metrics):
        qid=f"m{i}_{j}"; names[qid]=(name,m)
        q.append({"Id":qid,"MetricStat":{"Metric":{"Namespace":"AWS/EC2","MetricName":m,"Dimensions":[{"Name":"InstanceId","Value":iid}]},"Period":60,"Stat":st}})
r=json.loads(subprocess.check_output(["aws","cloudwatch","get-metric-data","--start-time",start,"--end-time",end,"--metric-data-queries",json.dumps(q),"--output","json"]))
rows=[]
for res in r["MetricDataResults"]:
    n,m=names[res["Id"]]
    for t,v in zip(res["Timestamps"],res["Values"]): rows.append((t,n,m,v))
rows.sort()
with open(d+"/cloudwatch.csv","w",newline="") as f:
    w=csv.writer(f); w.writerow(["timestamp","instance","metric","value"]); w.writerows(rows)
lg=[v for t,n,m,v in rows if m=="CPUUtilization" and n.startswith("loadgen")]
peak={}
for t,n,m,v in rows:
    k=(n,m); peak[k]=max(peak.get(k,0),v)
with open(d+"/peaks.txt","w") as f:
    for (n,m),v in sorted(peak.items()):
        unit = "%" if m=="CPUUtilization" else ("MB/s" if "Bytes" in m or m.startswith("Network") else ("ops/s" if m=="EBSWriteOps" else ""))
        val = v if unit in ("%","") else (v/60/1e6 if unit=="MB/s" else v/60)
        f.write(f"{n:14s} {m:17s} peak {val:10.1f} {unit}\n")
mx=max(lg) if lg else None
valid = "UNKNOWN (no loadgen CPU data yet)" if mx is None else ("VALID" if mx<=80 else "INVALID")
with open(d+"/verdict.txt","a") as f: f.write(f"validity: {valid} (max loadgen CPU {mx if mx is None else round(mx,1)}%)\n")
for m,st in metrics[:5]:
    widget={"metrics":[["AWS/EC2",m,"InstanceId",iid,{"label":n}] for n,iid in ids.items()],"stat":st,"period":60,"start":start,"end":end,"title":f"{m} ({st}/min)","width":900,"height":350}
    png=subprocess.check_output(["aws","cloudwatch","get-metric-widget-image","--metric-widget",json.dumps(widget),"--output","text","--query","MetricWidgetImage"])
    import base64; open(f"{d}/cw-{m}.png","wb").write(base64.b64decode(png))
print(d, valid)
PY
done
