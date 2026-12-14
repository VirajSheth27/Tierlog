# TierLog on AWS (V2 experimental)

**V2 experimental: AWS deployment, not part of the submitted results.** The submitted project (V1) runs on one machine with Docker Compose and lives at the repo root. Nothing here changes it.

## Isolation from V1
- `aws/` is its own Go module (`aws/go.mod`), so V1's `go build ./...`, `go test ./...` and `go vet ./...` never see any Go file in here.
- No V1 file is edited. The one code change AWS needs (S3 login through the machine's IAM role) is a patched copy in `patches/`, swapped in only when `scripts/build.sh` builds the AWS binaries (`go build -overlay`).
- Build output and Terraform plugins go to `~/.cache/tierlog-aws/`, outside the repo, so V1's Docker builds stay as they were.

| Folder | What it holds |
|---|---|
| `scripts/` | `build.sh` (Linux binaries with the IAM patch), `overlay.sh`, `session-start.sh`, `session-end.sh` |
| `patches/` | Patched copies of V1 Go files, applied at build time only |
| `terraform/` | One Terraform root; `envs/basic.tfvars` (1-node monolith) and `envs/scaled.tfvars` (3 controllers + 6 brokers) |
| `monitoring/` | Grafana config for the load generator (Prometheus at `localhost:9090`) |
| `experiments/` | `run_aws.sh <env> <test>`, fault actions and evidence capture |
| `report/` | Charts for AWS results, reusing V1's `experiments/charts.py` unchanged |
| `results/` | Evidence per run: `<env>/<test>/<timestamp>/` |

## Run a session
```bash
export TF_DATA_DIR=~/.cache/tierlog-aws/terraform
bash aws/scripts/build.sh
bash aws/scripts/session-start.sh basic
terraform -chdir=aws/terraform init        # once
terraform -chdir=aws/terraform apply -var-file=envs/basic.tfvars -var detailed_monitoring=true
aws/experiments/run_aws.sh basic B1
bash aws/scripts/session-end.sh basic      # destroy + check nothing is left
```
Use `scaled` in place of `basic` for the 11-instance cluster. Never run both at once.
