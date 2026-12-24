# Batch 8: IaC, CI/CD, and Operations (Questions 71-80)

Staff-level scenarios on infrastructure as code, delivery pipelines, patching, policy, recovery, runtime config, and cost governance.

Notes: Terraform snippets target Terraform >= 1.10 and AWS provider 5.x. Numbers such as quotas, limits, and prices change; verify against current AWS and HashiCorp docs before quoting them in an interview.

---

## Question 71: Terraform vs CDK vs CloudFormation vs Pulumi

### 1. Scenario
You are the first Staff engineer at a 120-engineer company that grew from one AWS account to 40. Infra is a mix: 60 hand-written CloudFormation stacks (some 1,800-line YAML), a few engineers' personal Terraform repos, and two teams using CDK in TypeScript. Onboarding a new service takes 3 weeks, mostly waiting for the platform team. Leadership wants one paved road within two quarters. The company is AWS-only today, but an acquisition may bring a GCP footprint. You must pick the standard and justify it.

### 2. What the interviewer is testing
- Can you evaluate tools against constraints (team skills, multi-cloud, blast radius, hiring, lock-in) instead of picking a favorite?
- Do you understand the mechanical differences: state files vs CloudFormation-managed state, plan vs change sets, synth-time vs deploy-time resolution?
- Can you plan a migration without a big-bang rewrite?

### 3. Approach / Answer
**Step 1: Define evaluation criteria with weights.**
- Multi-cloud/SaaS provider coverage (Datadog, PagerDuty, GitHub, Cloudflare managed in the same plan).
- Preview fidelity: how trustworthy is the diff before apply?
- Rollback behavior: CloudFormation rolls back automatically on failure; Terraform leaves partial state and you roll forward.
- Day-0 AWS feature coverage: CloudFormation/CDK usually gets new AWS features first or same-day; Terraform AWS provider typically follows within days to weeks (varies; check changelogs).
- Abstraction power: CDK/Pulumi give real languages (loops, types, unit tests); HCL is declarative with limited logic.
- Operational model: Terraform needs you to host state (S3) and think about locking; CloudFormation state is managed by AWS.
- Hiring and community: Terraform/HCL has the largest talent pool and module ecosystem.
- Licensing: Terraform moved to BSL in August 2023; OpenTofu is the Linux Foundation fork with a compatible CLI. Check that your legal team is comfortable with BSL for internal use (generally yes for end-user use; restrictions target competing commercial offerings).

**Step 2: Understand how each really works.**
- **CloudFormation**: JSON/YAML templates, AWS-managed state per stack, change sets, automatic rollback, drift detection, StackSets for multi-account, 500 resources per stack limit (verify), no loops beyond macros/Fn::ForEach/LanguageExtensions transform.
- **CDK**: you write TypeScript/Python/Java/Go; `cdk synth` emits CloudFormation; deployment is CloudFormation. You inherit CFN's rollback and its limits. L2/L3 constructs encode best practices (e.g., a `ApplicationLoadBalancedFargateService`).
- **Terraform**: HCL, provider plugins, state file you own, `plan` computes diff from state + refreshed reality. Excellent for heterogeneous resources; partial failure leaves state partially applied.
- **Pulumi**: general-purpose languages, own state backend (service or self-hosted S3), can bridge Terraform providers. Smaller ecosystem.

**Step 3: Score for this company.**
- AWS-only today but GCP/SaaS likely: Terraform wins on provider breadth.
- Two teams already like CDK: keep CDK as an approved option for app-team-owned, AWS-only serverless stacks where L2 constructs shine, but make Terraform the platform standard for foundations (accounts, network, IAM, EKS, shared services).
- Existing CFN: do not rewrite working stacks. Freeze new CFN, migrate opportunistically when touched.

**Step 4: Migration plan.**
1. Publish a "golden path" repo: versioned Terraform modules (vpc, ecs-service, rds, iam-role) with tests and docs.
2. New services must use the modules; platform team reviews only module changes, not every service PR.
3. Import existing resources with `import` blocks (Terraform 1.5+) rather than recreating them.
4. Keep CFN stacks that are stable; wrap them with `aws_cloudformation_stack` only if you need transitional dependencies.
5. Measure onboarding time (target: 3 weeks to 2 days).

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| CloudFormation (raw) | No state to host, auto rollback, StackSets, first-day AWS coverage, no extra vendor | Verbose, weak logic, cryptic errors, 500-resource limit, AWS only | Regulated shops needing only AWS-native tooling; Service Catalog products |
| CDK | Real language, tests, high-level constructs, CFN rollback | Synthesizes to CFN (inherits limits), construct library churn, AWS only, harder to read the final diff | App teams building serverless/ECS on AWS with strong TypeScript/Python skills |
| Terraform / OpenTofu | Huge provider ecosystem, mature plan, big talent pool, modules | You manage state and locking, no auto rollback, BSL license consideration (Terraform) | Multi-cloud, SaaS+cloud in one graph, platform team standard |
| Pulumi | Real languages with multi-cloud, good testing story | Smaller community, backend choice matters, hiring | Teams that want CDK ergonomics beyond AWS |
| CDK for Terraform (CDKTF) | Language + Terraform providers | Smaller adoption; HashiCorp has signaled reduced investment (check current status) | Rare; avoid as a new standard |

### 5. Decision and trade-offs
**Decision:** Terraform (or OpenTofu) as the platform standard, with CDK allowed for AWS-only, app-team-owned serverless stacks. Freeze new raw CloudFormation.

Why: multi-cloud/SaaS likelihood, largest hiring pool, the ability to compose Datadog/PagerDuty/GitHub with AWS in one change.

Trade-offs accepted:
- We own state hygiene (see Q72) and lose automatic rollback; we mitigate with small blast radius states and canary applies.
- Two tools means two skill sets; mitigate by drawing a clear boundary and a decision record (ADR).
- BSL license: record a decision to track OpenTofu as a drop-in alternative.

### 6. Code
Same S3 bucket, three ways.

Terraform:
```hcl
resource "aws_s3_bucket" "assets" {
  bucket = "acme-prod-assets-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket_versioning" "assets" {
  bucket = aws_s3_bucket.assets.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_public_access_block" "assets" {
  bucket                  = aws_s3_bucket.assets.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
```

CDK (TypeScript):
```ts
import * as s3 from 'aws-cdk-lib/aws-s3';
import { Stack, StackProps, RemovalPolicy } from 'aws-cdk-lib';
import { Construct } from 'constructs';

export class AssetsStack extends Stack {
  constructor(scope: Construct, id: string, props?: StackProps) {
    super(scope, id, props);
    new s3.Bucket(this, 'Assets', {
      versioned: true,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      enforceSSL: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      removalPolicy: RemovalPolicy.RETAIN,
    });
  }
}
```

CloudFormation:
```yaml
Resources:
  Assets:
    Type: AWS::S3::Bucket
    DeletionPolicy: Retain
    Properties:
      VersioningConfiguration: { Status: Enabled }
      PublicAccessBlockConfiguration:
        BlockPublicAcls: true
        BlockPublicPolicy: true
        IgnorePublicAcls: true
        RestrictPublicBuckets: true
```

Importing an existing resource into Terraform (1.5+):
```hcl
import {
  to = aws_s3_bucket.assets
  id = "acme-legacy-assets"
}
```
Run `terraform plan -generate-config-out=generated.tf` to draft config, then clean it up.

Script to inventory which stacks are still raw CloudFormation (migration tracking):
```python
import boto3

def list_cfn_stacks(region="us-east-1"):
    cfn = boto3.client("cloudformation", region_name=region)
    paginator = cfn.get_paginator("describe_stacks")
    for page in paginator.paginate():
        for s in page["Stacks"]:
            tags = {t["Key"]: t["Value"] for t in s.get("Tags", [])}
            cdk = "aws:cdk:path" in str(s.get("Outputs", [])) or "CDKMetadata" in s["StackName"]
            yield s["StackName"], s["StackStatus"], tags.get("owner", "unowned"), cdk

if __name__ == "__main__":
    for name, status, owner, is_cdk in list_cfn_stacks():
        print(f"{name:50} {status:25} owner={owner:15} cdk={is_cdk}")
```

### 7. Infrastructure as Code (standard module consumption)
```hcl
module "orders_service" {
  source  = "git::https://github.com/acme/terraform-modules.git//ecs-service?ref=v3.4.1"

  name            = "orders"
  cluster_arn     = data.terraform_remote_state.platform.outputs.cluster_arn
  image           = "123456789012.dkr.ecr.us-east-1.amazonaws.com/orders:${var.image_tag}"
  cpu             = 512
  memory          = 1024
  desired_count   = 3
  vpc_id          = data.terraform_remote_state.network.outputs.vpc_id
  private_subnets = data.terraform_remote_state.network.outputs.private_subnet_ids
  alb_listener_arn = data.terraform_remote_state.platform.outputs.alb_https_listener_arn

  tags = local.required_tags
}
```
Module versions are pinned via git tag so a module change never silently alters 200 services.

### 8. Pitfalls and follow-ups
- **Pitfall:** mandating one tool for everything, then forcing awkward fits (e.g., Service Catalog products are CFN). Allow documented exceptions.
- **Pitfall:** CDK `cdk deploy` from laptops; require pipelines.
- **Pitfall:** unpinned providers or modules cause surprise diffs.
- **Follow-up:** "What if Terraform's license worries legal?" Answer: OpenTofu is CLI-compatible; keep `required_version`/provider constraints tool-agnostic and migrate by switching the binary and `.terraform.lock.hcl` regen.
- **Follow-up:** "How do you test IaC?" `terraform validate`, `tflint`, Checkov, `terraform test` (native, 1.6+), Terratest for integration, `cdk` assertions for CDK.
- **Follow-up:** "Why not just CDK everywhere?" Hard to manage non-AWS resources, and drift/rollback semantics are tied to CloudFormation limits.

---

## Question 72: Terraform State, Drift, Modules, and Environments at Scale

### 1. Scenario
Your monolithic Terraform root module manages VPC, EKS, 30 RDS instances, and IAM in one state file of 4,200 resources. `terraform plan` takes 14 minutes, two engineers collided last week (a lock held for 40 minutes, then a force-unlock led to a corrupted apply), and console "hotfixes" have caused undetected drift. There are three environments (dev, staging, prod) copy-pasted into three directories that have diverged. Fix this without downtime.

### 2. What the interviewer is testing
- State design: blast radius, locking, encryption, versioning, remote state sharing.
- Drift detection and reconciliation strategy.
- Module design: versioning, composition, avoiding "mega-modules".
- Safe refactoring (`moved`, `import`, `removed` blocks, `state mv`).

### 3. Approach / Answer
**Step 1: Split state by blast radius and change frequency.**
Rule of thumb: one state per (environment, region, component lifecycle).
```
live/
  prod/
    us-east-1/
      network/        # VPC, subnets, TGW attachments (changes monthly)
      data/           # RDS, ElastiCache (changes weekly)
      platform/       # EKS, ALB, shared IAM (changes weekly)
      services/
        orders/       # changes daily
        payments/
  staging/ ...
  dev/ ...
modules/              # versioned, in a separate repo or tagged path
```
Lower layers expose outputs; upper layers read them via `terraform_remote_state` or, better, SSM parameters / data sources (looser coupling, no read permission on the whole state file).

**Step 2: Harden the backend.**
- S3 bucket with versioning, SSE-KMS, block public access, access logging.
- Locking: Terraform 1.10+ supports S3-native locking (`use_lockfile = true`); older setups use a DynamoDB table. Check your version; the DynamoDB lock argument is deprecated in newer releases.
- Separate state buckets per environment/account, with IAM so dev engineers cannot read prod state (state can contain secrets).

**Step 3: Migrate without recreating resources.**
For each carve-out: use `terraform state mv -state-out=...` or, preferably, the declarative approach in the new root: write config, `import` blocks, then `removed` blocks (1.7+) with `lifecycle { destroy = false }` in the old root so Terraform forgets rather than destroys.

**Step 4: Drift detection.**
- Scheduled pipeline runs `terraform plan -detailed-exitcode -lock=false` per state nightly; exit code 2 means drift/changes.
- Post a summary to Slack; open a ticket for drift in prod.
- Reduce root cause: remove console write access via IAM/SCP for non-break-glass roles; use AWS Config/CloudTrail to find who changed what.
- Policy: either reconcile code to reality (if the hotfix was right) or apply code to overwrite.

**Step 5: Locking incident handling.**
Never `force-unlock` before confirming the holder's process is dead. Check the lock ID info (who/when/CI run URL). If the run crashed mid-apply, restore from the previous S3 state version if the state is inconsistent, run `terraform plan` to see the real delta, then apply.

**Step 6: Modules.**
- Small, opinionated modules with semantic versions (`ref=v2.1.0`).
- No `count`/`for_each` over module outputs that are unknown at plan time without care.
- Avoid wrapper modules that just re-expose every variable.
- Use the same module versions across environments, differing only in a small `terraform.tfvars`/`locals`. Promote by bumping the version through dev -> staging -> prod.

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Directory per env/component (plain Terraform) | Simple, explicit, easy to reason about, small states | Some duplication of backend/provider boilerplate | Most teams; our choice |
| Workspaces for environments | Little duplication | Same code, same backend config; easy to apply to wrong workspace; poor isolation of permissions | Ephemeral per-PR environments only |
| Terragrunt | DRY backend/config, dependency graph (`run-all`) | Extra tool, extra layer to debug | Many components (>50 states) with repeated config |
| Terraform Cloud / Spacelift / Atlantis | Managed state/locks, policy, PR-driven plan/apply, drift detection | Cost or ops burden, vendor dependency | Teams wanting PR automation and RBAC without building it |
| One giant state | Easy cross-resource refs | Slow plans, huge blast radius, lock contention | Never at this scale |

### 5. Decision and trade-offs
**Decision:** directory-per-environment-per-component with S3 backend (SSE-KMS, versioning, native locking), pinned module versions, nightly drift plans, Atlantis (or Spacelift) for PR-based plan/apply. Adopt Terragrunt only if boilerplate becomes painful.

Trade-offs:
- More states means more pipelines and cross-state dependencies; mitigated by consistent layout and a small dependency DAG documented in the repo.
- Cross-state reads create coupling; prefer SSM parameter outputs for stable interfaces.
- Splitting states requires careful import/removed sequencing; do it one component per change window.

### 6. Code
Backend configuration (per component):
```hcl
terraform {
  required_version = ">= 1.10.0"

  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.70" }
  }

  backend "s3" {
    bucket       = "acme-tfstate-prod-123456789012"
    key          = "prod/us-east-1/data/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    kms_key_id   = "alias/tfstate"
    use_lockfile = true
  }
}
```

Refactor without destroy: move RDS out of the monolith.

New root (`data/`):
```hcl
import {
  to = aws_db_instance.orders
  id = "orders-prod"
}

resource "aws_db_instance" "orders" {
  identifier = "orders-prod"
  # ... full config matching reality ...
}
```

Old root: forget it without destroying.
```hcl
removed {
  from = aws_db_instance.orders
  lifecycle { destroy = false }
}
```
Workflow: apply new root (import), confirm `plan` is empty, then apply the old root (state forgets the resource).

Moving within the same state:
```hcl
moved {
  from = module.vpc.aws_subnet.private
  to   = module.network.aws_subnet.private
}
```

Drift report script:
```bash
#!/usr/bin/env bash
# drift-check.sh <dir>; exit 0 clean, 2 drift
set -uo pipefail
dir="$1"
cd "$dir"
terraform init -input=false -lock=false >/dev/null
terraform plan -input=false -lock=false -detailed-exitcode -out=plan.bin >plan.txt 2>&1
code=$?
if [[ $code -eq 2 ]]; then
  terraform show -json plan.bin | jq -r '
    .resource_changes[]
    | select(.change.actions != ["no-op"])
    | "\(.change.actions|join(",")) \(.address)"' > drift.txt
  echo "DRIFT in $dir"; cat drift.txt
elif [[ $code -ne 0 ]]; then
  echo "PLAN ERROR in $dir"; tail -20 plan.txt
fi
exit $code
```

Python: restore a prior state version after a bad apply (do this only after confirming no one else is applying).
```python
import boto3, sys

s3 = boto3.client("s3")

def list_versions(bucket, key, n=5):
    resp = s3.list_object_versions(Bucket=bucket, Prefix=key, MaxKeys=n)
    for v in resp.get("Versions", []):
        print(v["VersionId"], v["LastModified"], v["Size"], "LATEST" if v["IsLatest"] else "")

def restore(bucket, key, version_id):
    s3.copy_object(
        Bucket=bucket, Key=key,
        CopySource={"Bucket": bucket, "Key": key, "VersionId": version_id},
        ServerSideEncryption="aws:kms",
    )

if __name__ == "__main__":
    bucket, key = sys.argv[1], sys.argv[2]
    if len(sys.argv) == 3:
        list_versions(bucket, key)
    else:
        restore(bucket, key, sys.argv[3])
```
After restoring, run `terraform plan` and reconcile; the restored state may not know about resources created after that version, which show up as orphans to import.

### 7. Infrastructure as Code
State bucket (bootstrap, applied once from a separate bootstrap root):
```hcl
resource "aws_kms_key" "tfstate" {
  description             = "Terraform state encryption"
  enable_key_rotation     = true
  deletion_window_in_days = 30
}

resource "aws_kms_alias" "tfstate" {
  name          = "alias/tfstate"
  target_key_id = aws_kms_key.tfstate.key_id
}

resource "aws_s3_bucket" "tfstate" {
  bucket = "acme-tfstate-prod-123456789012"
  lifecycle { prevent_destroy = true }
}

resource "aws_s3_bucket_versioning" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.tfstate.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "tfstate" {
  bucket                  = aws_s3_bucket.tfstate.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  rule {
    id     = "expire-old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = 180 }
  }
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** `terraform_remote_state` grants read access to the entire state (including secrets); prefer SSM/Parameter outputs or data sources.
- **Pitfall:** secrets in state. Use write-only/ephemeral values where supported (Terraform 1.10+ ephemeral resources; check provider support) or reference Secrets Manager at runtime; never rely on state being secret.
- **Pitfall:** plan/apply split; always apply the saved plan file from the reviewed plan to avoid applying something different.
- **Pitfall:** `-refresh=false` hides drift.
- **Follow-up:** "How do you handle provider upgrades?" Pin with `~>`, commit `.terraform.lock.hcl`, upgrade in dev first, read the changelog for `forces replacement` changes.
- **Follow-up:** "Stateful resource got `forces replacement` in plan." Add `prevent_destroy`, `lifecycle { ignore_changes }` only for fields managed elsewhere, and snapshot before apply.
- **Follow-up:** "How many resources per state?" No hard number; keep plan time under a few minutes (hundreds, not thousands, of resources).

---

## Question 73: CI/CD with GitHub Actions OIDC to AWS (No Static Keys)

### 1. Scenario
Your CI uses long-lived IAM user access keys stored as GitHub secrets in 85 repos. A security review found keys 14 months old, shared across repos, with `AdministratorAccess`. You must move to short-lived credentials, separate plan (read-only) from apply (write), and guarantee that only the `main` branch of the right repo, via a protected `production` environment with approvals, can deploy to prod. Pull requests from forks must never get AWS credentials.

### 2. What the interviewer is testing
- OIDC federation mechanics and trust policy conditions (`aud`, `sub`).
- Least privilege per pipeline stage and environment.
- Awareness of confused-deputy/forgery vectors (wildcard `sub`, `pull_request_target`).
- Pipeline design: plan on PR, apply on merge, approvals, artifacts.

### 3. Approach / Answer
**How it works:** GitHub's OIDC provider issues a JWT per job with claims (`sub`, `aud`, `repo`, `ref`, `environment`, `job_workflow_ref`). The workflow calls `sts:AssumeRoleWithWebIdentity` via `aws-actions/configure-aws-credentials`. AWS validates the token signature against GitHub's published keys and evaluates the role's trust policy conditions. Credentials last up to the role's max session duration (default 1 hour).

**Step 1: Create the IAM OIDC provider once per account**
URL `https://token.actions.githubusercontent.com`, audience `sts.amazonaws.com`. AWS now verifies GitHub's certificate via its trusted CA library, so thumbprint handling is less of a concern than it used to be (newer provider versions make `thumbprint_list` optional; verify with your provider version).

**Step 2: Roles by purpose, not by repo**
- `gha-terraform-plan` (read-only + state read), assumable from PRs.
- `gha-terraform-apply-prod`, assumable only by `repo:acme/infra:environment:production`.
- `gha-ecr-push`, `gha-deploy-service-x` with narrow permissions.

**Step 3: Trust policy with exact `sub`**
Subject claim formats:
- Branch: `repo:ORG/REPO:ref:refs/heads/main`
- Environment: `repo:ORG/REPO:environment:production`
- Pull request: `repo:ORG/REPO:pull_request`

Always use `StringEquals` on `sub` (not `StringLike` with `*`) for apply roles. A wildcard like `repo:acme/*` lets any repo in the org, including a freshly created one, assume prod.

**Step 4: Use GitHub Environments** with required reviewers and branch restrictions. The `environment:production` subject only appears if the job declares `environment: production`, and GitHub enforces the approval before issuing the token for that job.

**Step 5: Pipeline structure**
1. PR: `fmt`, `validate`, `tflint`, Checkov/Conftest, `plan` (plan role), comment the plan.
2. Merge to main: `plan` again, upload plan artifact.
3. Apply job, `needs: plan`, `environment: production`, downloads the same plan artifact and applies it.

**Step 6: Fork safety**
Workflows triggered from forks do not receive OIDC tokens with write permissions by default and secrets are withheld; never use `pull_request_target` with checkout of untrusted code plus credentials. Set `permissions: id-token: write` only on jobs that need AWS.

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| OIDC federation (chosen) | No stored secrets, short-lived creds, claim-based conditions, auditable via CloudTrail session names | Trust policy mistakes are dangerous; one provider setup per account | GitHub/GitLab/Bitbucket CI to AWS |
| IAM user access keys in secrets | Trivial | Long-lived, leak risk, rotation burden, shared | Never for new setups |
| Self-hosted runners on EC2/EKS with instance/IRSA roles | No external trust, network-local | You operate runners, patching, isolation between jobs; role covers all jobs on that runner | Private networks, heavy builds, compliance requiring private connectivity |
| Cross-account role chaining from a central CI account | Central control | Chaining limits session to 1 hour, complexity | Large orgs with a dedicated tooling account (can combine with OIDC) |
| AWS-native (CodeBuild/CodePipeline) | Native IAM roles, no OIDC | Less ergonomic than GitHub, separate UI | AWS-only shops without GitHub Actions |

### 5. Decision and trade-offs
**Decision:** GitHub OIDC with per-purpose roles, exact `sub` matching, protected `production` environment, plan on PR with read-only role, apply from saved plan.

Trade-offs:
- Dependence on GitHub's availability and token issuer; keep a break-glass path (SSO role with MFA) for emergencies.
- More roles to manage; generate them via a Terraform module.
- Environment approvals add latency to prod deploys; acceptable for infra, tune for app deploys.

### 6. Code
GitHub Actions workflow:
```yaml
name: terraform
on:
  pull_request:
    paths: ["live/prod/**"]
  push:
    branches: [main]
    paths: ["live/prod/**"]

permissions:
  contents: read

concurrency:
  group: tf-prod
  cancel-in-progress: false

jobs:
  plan:
    runs-on: ubuntu-latest
    permissions:
      id-token: write
      contents: read
      pull-requests: write
    defaults:
      run:
        working-directory: live/prod/us-east-1/platform
    steps:
      - uses: actions/checkout@v4
      - uses: hashicorp/setup-terraform@v3
        with:
          terraform_version: 1.10.5
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/gha-terraform-plan
          aws-region: us-east-1
          role-session-name: gha-${{ github.run_id }}
      - run: terraform fmt -check -recursive
      - run: terraform init -input=false
      - run: terraform validate
      - run: terraform plan -input=false -out=tfplan -lock-timeout=60s
      - run: terraform show -json tfplan > tfplan.json
      - name: Policy check
        run: |
          docker run --rm -v "$PWD:/w" openpolicyagent/conftest test /w/tfplan.json -p /w/../../../../policy
      - uses: actions/upload-artifact@v4
        with:
          name: tfplan
          path: live/prod/us-east-1/platform/tfplan

  apply:
    if: github.ref == 'refs/heads/main' && github.event_name == 'push'
    needs: plan
    runs-on: ubuntu-latest
    environment: production
    permissions:
      id-token: write
      contents: read
    defaults:
      run:
        working-directory: live/prod/us-east-1/platform
    steps:
      - uses: actions/checkout@v4
      - uses: hashicorp/setup-terraform@v3
        with:
          terraform_version: 1.10.5
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/gha-terraform-apply-prod
          aws-region: us-east-1
      - uses: actions/download-artifact@v4
        with:
          name: tfplan
          path: live/prod/us-east-1/platform
      - run: terraform init -input=false
      - run: terraform apply -input=false tfplan
```
Note: a plan produced by the plan role (read-only) can be applied by the apply role because the plan file embeds config and state references; if the plan job used a different backend lock or the state changed since, `apply` will reject a stale plan, which is the desired behavior.

Audit script: find IAM users that still have active access keys older than 90 days.
```python
import boto3, datetime as dt

iam = boto3.client("iam")
now = dt.datetime.now(dt.timezone.utc)

for page in iam.get_paginator("list_users").paginate():
    for u in page["Users"]:
        for k in iam.list_access_keys(UserName=u["UserName"])["AccessKeyMetadata"]:
            age = (now - k["CreateDate"]).days
            if k["Status"] == "Active" and age > 90:
                print(f'{u["UserName"]:30} {k["AccessKeyId"]} age={age}d')
```

### 7. Infrastructure as Code
```hcl
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
  # thumbprint_list is optional in recent provider versions; AWS validates via trusted CAs.
}

data "aws_iam_policy_document" "apply_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:acme/infra:environment:production"]
    }
  }
}

resource "aws_iam_role" "apply_prod" {
  name                 = "gha-terraform-apply-prod"
  assume_role_policy   = data.aws_iam_policy_document.apply_trust.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "plan_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringLike"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:acme/infra:pull_request", "repo:acme/infra:ref:refs/heads/main"]
    }
  }
}

resource "aws_iam_role" "plan" {
  name               = "gha-terraform-plan"
  assume_role_policy = data.aws_iam_policy_document.plan_trust.json
}

resource "aws_iam_role_policy_attachment" "plan_readonly" {
  role       = aws_iam_role.plan.name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}
```
The plan role also needs read/write on the state lock file (S3 `PutObject` on the `.tflock` key) and `kms:Decrypt` for the state key; add a scoped inline policy.

### 8. Pitfalls and follow-ups
- **Pitfall:** `sub` wildcards (`repo:acme/*`) or omitting `aud` conditions.
- **Pitfall:** `pull_request_target` plus checking out the PR head with credentials enables code from a fork to run with secrets.
- **Pitfall:** GitHub changed default `sub` claim customization; orgs can customize `sub` templates (e.g., include `job_workflow_ref`). Test claims by decoding a token in a throwaway job.
- **Pitfall:** role chaining caps session at 1 hour; long applies need a direct assume.
- **Follow-up:** "How do you prevent someone editing the workflow to assume the apply role?" Environment protection rules, CODEOWNERS on `.github/workflows`, branch protection, and trust restricted to `environment:production` plus `job_workflow_ref` pinned to a reusable workflow on a protected ref.
- **Follow-up:** "How do you audit?" CloudTrail `AssumeRoleWithWebIdentity` events include the subject; set `role-session-name` with run ID.
- **Follow-up:** "GitLab/Bitbucket?" Same pattern with their OIDC issuers.

---

## Question 74: GitOps with Argo CD vs CodePipeline/CodeDeploy

### 1. Scenario
You run 6 EKS clusters (dev, staging, 4 prod regional) hosting 140 microservices. Deploys are currently `kubectl apply` from Jenkins with cluster-admin kubeconfigs. Last month a Jenkins credential leak forced a rotation across all clusters, and a manual `kubectl edit` on prod drifted from Git for two weeks before it caused an incident. You need auditable, drift-correcting deployments, progressive delivery for the checkout service, and the ability to roll back in under a minute. A separate team deploys ECS Fargate services; leadership asks whether one tool can cover both.

### 2. What the interviewer is testing
- Push vs pull deployment models and their security implications.
- Multi-cluster management, promotion flows, secrets handling in GitOps.
- Progressive delivery (canary/blue-green), rollbacks.
- Honest comparison with AWS-native tooling, including ECS.

### 3. Approach / Answer
**Core GitOps principles:** declarative desired state in Git, versioned and immutable, pulled automatically by an agent in the cluster, with continuous reconciliation (drift correction).

**Why pull beats push for this scenario:**
- Argo CD runs inside (or manages) the cluster; CI no longer holds cluster credentials. A CI compromise can at worst alter Git, which is reviewed and protected.
- Drift (manual `kubectl edit`) is detected and optionally self-healed.
- Git history is the audit log; rollback is `git revert`.

**Architecture:**
- Config repo separate from application source repos (avoid image-tag commits triggering app CI).
- Layout with Kustomize overlays or Helm values per environment/cluster.
- One management cluster running Argo CD (hub-and-spoke) registering the others, or Argo CD per cluster (more isolation, more operational load). For 6 clusters, hub-and-spoke with HA Argo CD is reasonable; for strict regional isolation, per-cluster instances.
- `ApplicationSet` with a cluster generator and matrix generators to stamp out an Application per service per cluster.
- Promotion: CI builds image, pushes to ECR, then a bot (Argo CD Image Updater or a CI step) opens a PR updating the dev overlay; promotion to staging and prod are PRs (or automated after tests pass), giving approvals via CODEOWNERS.
- Progressive delivery: Argo Rollouts with canary steps and automated analysis from Prometheus/CloudWatch; abort on SLO violation.
- Secrets: never in Git in plaintext. Options: External Secrets Operator syncing from AWS Secrets Manager (preferred), or Sealed Secrets/SOPS.
- Sync waves and hooks for ordering (CRDs before CRs, migrations as PreSync hooks, carefully).

**ECS question:** Argo CD does not natively manage ECS. For ECS use CodeDeploy blue/green (ECS deployment controller `CODE_DEPLOY`) or ECS native rolling/blue-green (ECS added built-in blue/green deployments in 2025; verify availability and region support) driven from the same CI promotion flow. Be honest that one tool will not fit both orchestrators; standardize the promotion workflow and artifact, not the deployer.

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Argo CD (pull) | Drift correction, UI, multi-cluster, ApplicationSets, strong community, RBAC/SSO | Another control plane to run and secure; learning curve; secrets story needs extra tooling | Kubernetes-centric orgs, many clusters |
| Flux | Lightweight, Kubernetes-native CRDs, good Helm/Kustomize support, image automation | Less UI; some teams find multi-tenancy patterns harder to discover | Platform teams preferring controller-only, CLI-first workflow |
| CodePipeline + CodeBuild + `kubectl`/Helm (push) | AWS-native IAM, no extra control plane | CI holds deploy privileges, no continuous drift correction, more bespoke scripting | Small clusters, AWS-only, strict "use AWS services" policy |
| CodeDeploy (ECS blue/green, Lambda) | Native traffic shifting with alarms and automatic rollback | Not for Kubernetes | ECS/Lambda workloads |
| Spinnaker | Powerful pipelines, multi-cloud | Heavy to operate | Very large orgs with dedicated team |
| Helm from CI (`helm upgrade`) | Simple | Push model, drift unmanaged | Early stage |

### 5. Decision and trade-offs
**Decision:** Argo CD hub-and-spoke (HA, SSO via OIDC, AppProjects per team) with ApplicationSets, Argo Rollouts for canary on checkout/payments, External Secrets Operator for secrets, and CodeDeploy/ECS native blue/green for Fargate services.

Trade-offs:
- The hub cluster is a high-value target; harden with private endpoint, SSO, RBAC, network policies, and separate credentials per spoke (scoped service accounts, not admin).
- Self-heal can fight with HPA-managed `replicas`; use `ignoreDifferences` for fields controllers manage.
- Two deployment systems (Argo + CodeDeploy) mean two skill sets; unify at the promotion PR layer and dashboards.

### 6. Code
ApplicationSet generating one app per cluster for a service (cluster generator selects clusters by label):
```yaml
apiVersion: argoproj.io/v1alpha1
kind: ApplicationSet
metadata:
  name: orders
  namespace: argocd
spec:
  goTemplate: true
  goTemplateOptions: ["missingkey=error"]
  generators:
    - clusters:
        selector:
          matchLabels:
            env: prod
  template:
    metadata:
      name: "orders-{{ .name }}"
    spec:
      project: team-orders
      source:
        repoURL: https://github.com/acme/deploy-config.git
        targetRevision: main
        path: "services/orders/overlays/{{ .metadata.labels.env }}"
      destination:
        server: "{{ .server }}"
        namespace: orders
      syncPolicy:
        automated:
          prune: true
          selfHeal: true
        syncOptions:
          - CreateNamespace=true
          - ServerSideApply=true
      ignoreDifferences:
        - group: apps
          kind: Deployment
          jsonPointers: ["/spec/replicas"]
```

Argo Rollouts canary with analysis:
```yaml
apiVersion: argoproj.io/v1alpha1
kind: Rollout
metadata:
  name: checkout
spec:
  replicas: 12
  strategy:
    canary:
      canaryService: checkout-canary
      stableService: checkout-stable
      trafficRouting:
        alb:
          ingress: checkout
          servicePort: 80
      steps:
        - setWeight: 5
        - pause: { duration: 3m }
        - analysis:
            templates: [{ templateName: error-rate }]
        - setWeight: 25
        - pause: { duration: 5m }
        - setWeight: 50
        - pause: { duration: 5m }
  selector:
    matchLabels: { app: checkout }
  template:
    metadata:
      labels: { app: checkout }
    spec:
      containers:
        - name: checkout
          image: 123456789012.dkr.ecr.us-east-1.amazonaws.com/checkout:1.42.0
---
apiVersion: argoproj.io/v1alpha1
kind: AnalysisTemplate
metadata:
  name: error-rate
spec:
  metrics:
    - name: http-5xx-rate
      interval: 1m
      count: 5
      failureLimit: 1
      successCondition: result[0] < 0.01
      provider:
        prometheus:
          address: http://prometheus.monitoring:9090
          query: |
            sum(rate(http_requests_total{app="checkout",code=~"5.."}[2m]))
            / sum(rate(http_requests_total{app="checkout"}[2m]))
```

CI promotion step (bump image tag via PR):
```bash
#!/usr/bin/env bash
set -euo pipefail
svc="$1"; tag="$2"; env="${3:-dev}"
git clone https://github.com/acme/deploy-config.git && cd deploy-config
git checkout -b "promote/${svc}-${tag}-${env}"
(cd "services/${svc}/overlays/${env}" && kustomize edit set image "${svc}=123456789012.dkr.ecr.us-east-1.amazonaws.com/${svc}:${tag}")
git commit -am "promote ${svc} ${tag} to ${env}"
git push -u origin HEAD
gh pr create --title "Promote ${svc} ${tag} to ${env}" --body "Automated promotion" --label "auto-promote"
```

Drift report using the Argo CD API:
```python
import os, requests

ARGO = os.environ["ARGOCD_SERVER"]
TOKEN = os.environ["ARGOCD_TOKEN"]

r = requests.get(f"https://{ARGO}/api/v1/applications",
                 headers={"Authorization": f"Bearer {TOKEN}"}, timeout=30)
r.raise_for_status()
for app in r.json()["items"]:
    sync = app["status"]["sync"]["status"]
    health = app["status"]["health"]["status"]
    if sync != "Synced" or health != "Healthy":
        print(f'{app["metadata"]["name"]:40} sync={sync:10} health={health}')
```

### 7. Infrastructure as Code
Install Argo CD with Helm via Terraform:
```hcl
resource "helm_release" "argocd" {
  name             = "argocd"
  namespace        = "argocd"
  create_namespace = true
  repository       = "https://argoproj.github.io/argo-helm"
  chart            = "argo-cd"
  version          = "7.6.12" # pin; verify the current chart version

  values = [yamlencode({
    global = { domain = "argocd.platform.acme.io" }
    configs = {
      params = { "server.insecure" = false }
      cm = {
        "oidc.config" = yamlencode({
          name         = "Okta"
          issuer       = "https://acme.okta.com"
          clientID     = var.argocd_oidc_client_id
          clientSecret = "$oidc.okta.clientSecret"
          requestedScopes = ["openid", "profile", "email", "groups"]
        })
      }
      rbac = {
        "policy.default" = "role:readonly"
        "policy.csv"     = <<-CSV
          g, platform-admins, role:admin
          p, role:team-orders, applications, sync, team-orders/*, allow
          g, orders-devs, role:team-orders
        CSV
      }
    }
    controller = { replicas = 2 }
    server     = { replicas = 2 }
    repoServer = { replicas = 2 }
    redis-ha   = { enabled = true }
  })]
}
```
External Secrets Operator with IRSA (the role must trust the cluster OIDC provider and allow `secretsmanager:GetSecretValue` on a prefix only).

### 8. Pitfalls and follow-ups
- **Pitfall:** storing the Argo CD admin password or cluster credentials unprotected; use SSO and disable the `admin` user.
- **Pitfall:** auto-prune with a wrong path deletes production resources; use `Prune=false` annotations on critical resources (PVCs, CRDs) and AppProject resource whitelists.
- **Pitfall:** sync loops with mutating webhooks or HPA; use `ignoreDifferences`.
- **Pitfall:** one giant Application for a whole cluster hides failures; one app per service.
- **Follow-up:** "How do you roll back?" `git revert` the promotion PR (audited), or `argocd app rollback` for emergencies (temporarily disables auto-sync; remember to reconcile Git after).
- **Follow-up:** "DB migrations?" PreSync hook jobs only for backward-compatible expand migrations (see Q76); never block rollback.
- **Follow-up:** "What if Argo CD is down?" Workloads keep running; you lose deploys and drift correction only. Design runbooks accordingly.

---

## Question 75: Patching and AMI Pipelines (Image Builder, Immutable Infra, SSM Patch Manager)

### 1. Scenario
A critical OpenSSL CVE is published (CVSS 9.8, exploit in the wild). Your fleet: 900 EC2 instances across 14 ASGs (ECS EC2 capacity providers, Kafka, and legacy app servers), plus 60 long-lived "snowflake" instances (build agents, bastions) patched by hand. Auditors require critical patches in production within 72 hours and evidence of compliance. The last patching round took three weeks and caused one outage when a patch broke a kernel module. Design the steady-state process and the emergency path.

### 2. What the interviewer is testing
- Mutable vs immutable patching trade-offs.
- Golden AMI pipelines, testing, promotion, rollout (instance refresh).
- SSM Patch Manager for what cannot be immutable; compliance reporting.
- Safe rollout mechanics: batches, health checks, rollback, stateful workloads.

### 3. Approach / Answer
**Principle:** prefer immutable. Replace instances with new AMIs rather than patching in place; patch in place only for pets you cannot yet replace.

**Pipeline stages (EC2 Image Builder or Packer):**
1. **Base:** latest Amazon Linux 2023 (or your hardened base). Subscribe to AMI update notifications via SSM Parameter Store public parameters (e.g., `/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64`).
2. **Build:** install agents (SSM, CloudWatch, security agent), apply CIS hardening, patch to latest.
3. **Test:** launch a test instance, run InSpec/goss/Inspector scans, boot tests; fail build on critical findings.
4. **Distribute:** share to workload accounts/regions, encrypt with a KMS key, tag with version/date, publish AMI ID to an SSM parameter (e.g., `/golden-ami/al2023/latest`).
5. **Roll out:** Launch Templates reference `resolve:ssm:/golden-ami/al2023/latest` (or pinned version parameters per environment for controlled promotion). Trigger ASG Instance Refresh with `MinHealthyPercentage` and warm-up, with checkpoints (pause at 10% then 50%) and CloudWatch alarm-based auto rollback.
6. **Cadence:** weekly scheduled rebuild (routine), event-driven rebuild on critical CVE (emergency), with a 72-hour SLA tracked.

**Emergency path:** pipeline rebuild (about 30-60 minutes), promote to dev ASGs, canary a prod ASG, then fleet-wide instance refresh in waves. For immediate mitigation of the 60 snowflakes, use SSM Patch Manager with a patch baseline auto-approving critical security updates after 0 days, run via Maintenance Window or `AWS-RunPatchBaseline` with `Operation=Install`, in rate-controlled batches (`MaxConcurrency` 10%, `MaxErrors` 5%).

**Stateful considerations:**
- Kafka: refresh one broker at a time, wait for under-replicated partitions = 0 before the next (use lifecycle hooks plus a script, or instance refresh with `InstanceWarmup` and a custom health check). Do not exceed replication-factor-minus-min.insync-replicas tolerance.
- Instances with local state: attach data on EBS volumes that reattach to the replacement, or rebuild from replicas.

**Compliance evidence:** SSM Patch Manager compliance (`list-compliance-summaries`), Inspector findings for EC2 (agentless scanning is available in addition to agent-based; verify current features), AWS Config managed rule `ec2-managedinstance-patch-compliance-status-check`, and exporting to Security Hub.

**Root cause of the kernel-module outage:** patches applied directly to prod with no test stage. The pipeline's test stage plus canary-first rollout prevents this; keep the previous AMI version available for instant rollback (launch template version revert plus instance refresh).

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Golden AMI + Instance Refresh (immutable) | Consistent, testable, fast rollback, no config drift | Longer rollout for stateful services, AMI sprawl to manage | Stateless ASG fleets (our default) |
| SSM Patch Manager (in-place) | Works for pets, no replacement, built-in compliance reports | Drift, reboot coordination, patch-induced failures hit prod directly | Snowflakes, vendor appliances, short-term bridge |
| Containers + rebuild base images | Smallest OS surface on nodes, quick rebuild/redeploy | Node OS (kubelet host) still needs patching; use Bottlerocket or managed node group AMI rotation | EKS/ECS where nodes are cattle |
| Bottlerocket / Fargate | Minimal OS or AWS-managed patching | Less flexibility (no SSH by default, custom agents harder), Fargate limits | Container-only workloads |
| Packer in CI | Cloud-agnostic, familiar HCL | You build the scheduling, distribution, and test orchestration | Multi-cloud image builds |
| Vendor tools (Ansible tower, Chef) | Rich config management | Mutable drift, slower | Legacy estates |

### 5. Decision and trade-offs
**Decision:** immutable by default via Image Builder pipeline with automated tests and SSM-parameter-driven promotion; instance refresh for rollout; SSM Patch Manager for the remaining pets with a plan to retire them; Inspector and Config for continuous evidence.

Trade-offs:
- Fleet-wide rollouts take hours (warm-up, health checks) versus minutes for in-place patching. Mitigate with parallel ASGs and higher `MaxHealthyPercentage` where capacity allows.
- Instance refresh replaces instances, which is costly for stateful nodes; those use rolling, controlled procedures.
- More pipeline infrastructure to own.

### 6. Code
Trigger and monitor an instance refresh across ASGs by tag, with safe defaults:
```python
import boto3, time

asg = boto3.client("autoscaling")

def groups_with_tag(key, value):
    for page in asg.get_paginator("describe_auto_scaling_groups").paginate(
        Filters=[{"Name": f"tag:{key}", "Values": [value]}]
    ):
        for g in page["AutoScalingGroups"]:
            yield g["AutoScalingGroupName"]

def start_refresh(name):
    resp = asg.start_instance_refresh(
        AutoScalingGroupName=name,
        Strategy="Rolling",
        Preferences={
            "MinHealthyPercentage": 90,
            "InstanceWarmup": 180,
            "CheckpointPercentages": [10, 50, 100],
            "CheckpointDelay": 300,
            "AutoRollback": True,
            "AlarmSpecification": {"Alarms": ["prod-5xx-rate-high"]},
        },
    )
    return resp["InstanceRefreshId"]

def wait(name, refresh_id, poll=30):
    while True:
        r = asg.describe_instance_refreshes(
            AutoScalingGroupName=name, InstanceRefreshIds=[refresh_id]
        )["InstanceRefreshes"][0]
        print(name, r["Status"], r.get("PercentageComplete"))
        if r["Status"] in ("Successful", "Failed", "Cancelled", "RollbackSuccessful", "RollbackFailed"):
            return r["Status"]
        time.sleep(poll)

if __name__ == "__main__":
    for g in groups_with_tag("patch-wave", "1"):
        rid = start_refresh(g)
        status = wait(g, rid)
        if status != "Successful":
            raise SystemExit(f"{g} refresh ended {status}; stopping waves")
```
Alarm-based rollback in instance refresh requires the alarms to exist and the launch template/version to be rollback-capable; check current API field support in your SDK version.

Emergency in-place patch for pets via SSM:
```bash
aws ssm send-command \
  --document-name "AWS-RunPatchBaseline" \
  --targets "Key=tag:patch-group,Values=snowflakes" \
  --parameters "Operation=Install,RebootOption=RebootIfNeeded" \
  --max-concurrency "10%" --max-errors "5%" \
  --comment "CVE emergency patch" \
  --cloud-watch-output-config CloudWatchOutputEnabled=true,CloudWatchLogGroupName=/ssm/patching
```

Compliance summary:
```bash
aws ssm list-compliance-summaries \
  --filters "Key=ComplianceType,Values=Patch,Type=EQUAL" \
  --query 'ComplianceSummaryItems[].[ComplianceType,CompliantSummary.CompliantCount,NonCompliantSummary.NonCompliantCount]' \
  --output table
```

### 7. Infrastructure as Code
Image Builder pipeline:
```hcl
resource "aws_imagebuilder_component" "harden" {
  name     = "harden-al2023"
  platform = "Linux"
  version  = "1.0.0"
  data = yamlencode({
    name          = "harden"
    schemaVersion = 1.0
    phases = [{
      name = "build"
      steps = [
        { name = "UpdateAll", action = "ExecuteBash", inputs = { commands = ["dnf -y update --security"] } },
        { name = "InstallAgents", action = "ExecuteBash", inputs = { commands = [
          "dnf -y install amazon-cloudwatch-agent amazon-ssm-agent",
          "systemctl enable amazon-ssm-agent"
        ] } },
      ]
    }]
  })
}

resource "aws_imagebuilder_image_recipe" "al2023" {
  name         = "golden-al2023"
  version      = "1.0.${var.recipe_patch}"
  parent_image = "arn:aws:imagebuilder:us-east-1:aws:image/amazon-linux-2023-x86/x.x.x"

  component { component_arn = aws_imagebuilder_component.harden.arn }
  component { component_arn = "arn:aws:imagebuilder:us-east-1:aws:component/inspector-test-linux/x.x.x" }

  block_device_mapping {
    device_name = "/dev/xvda"
    ebs {
      volume_size           = 30
      volume_type           = "gp3"
      encrypted             = true
      kms_key_id            = var.ebs_kms_key_arn
      delete_on_termination = true
    }
  }
}

resource "aws_imagebuilder_infrastructure_configuration" "main" {
  name                          = "golden-ami-infra"
  instance_profile_name         = aws_iam_instance_profile.imagebuilder.name
  instance_types                = ["m6i.large"]
  subnet_id                     = var.build_subnet_id
  security_group_ids            = [aws_security_group.imagebuilder.id]
  terminate_instance_on_failure = true
}

resource "aws_imagebuilder_distribution_configuration" "main" {
  name = "golden-ami-dist"
  distribution {
    region = "us-east-1"
    ami_distribution_configuration {
      name               = "golden-al2023-{{ imagebuilder:buildDate }}"
      ami_tags           = { Role = "golden", Source = "image-builder" }
      target_account_ids = var.workload_account_ids
      kms_key_id         = var.ebs_kms_key_arn
    }
  }
}

resource "aws_imagebuilder_image_pipeline" "weekly" {
  name                             = "golden-al2023-weekly"
  image_recipe_arn                 = aws_imagebuilder_image_recipe.al2023.arn
  infrastructure_configuration_arn = aws_imagebuilder_infrastructure_configuration.main.arn
  distribution_configuration_arn   = aws_imagebuilder_distribution_configuration.main.arn

  schedule {
    schedule_expression                = "cron(0 3 ? * SUN *)"
    pipeline_execution_start_condition = "EXPRESSION_MATCH_AND_DEPENDENCY_UPDATES_AVAILABLE"
  }
  image_tests_configuration {
    image_tests_enabled = true
    timeout_minutes     = 60
  }
}
```
Launch template using an SSM-resolved AMI plus ASG instance refresh settings:
```hcl
resource "aws_launch_template" "app" {
  name_prefix   = "app-"
  image_id      = "resolve:ssm:/golden-ami/al2023/prod/current"
  instance_type = "m6i.large"
  metadata_options {
    http_tokens                 = "required" # IMDSv2
    http_put_response_hop_limit = 1
  }
}

resource "aws_autoscaling_group" "app" {
  name                = "app-prod"
  min_size            = 6
  max_size            = 30
  vpc_zone_identifier = var.private_subnet_ids
  health_check_type   = "ELB"
  target_group_arns   = [aws_lb_target_group.app.arn]

  launch_template {
    id      = aws_launch_template.app.id
    version = "$Latest"
  }

  instance_refresh {
    strategy = "Rolling"
    preferences {
      min_healthy_percentage = 90
      instance_warmup        = 180
      checkpoint_percentages = [10, 50, 100]
      checkpoint_delay       = 300
    }
  }
}
```
Caveat: `resolve:ssm:` is evaluated when the instance launches, not when the template changes, so updating the SSM parameter alone does not trigger a refresh; trigger the refresh explicitly (script above) or version the parameter (`.../v2025-01-15`) in the launch template to make changes visible in Git.

SSM patch baseline:
```hcl
resource "aws_ssm_patch_baseline" "critical" {
  name             = "al2023-critical-0day"
  operating_system = "AMAZON_LINUX_2023"
  approval_rule {
    approve_after_days  = 0
    compliance_level    = "CRITICAL"
    patch_filter {
      key    = "CLASSIFICATION"
      values = ["Security"]
    }
    patch_filter {
      key    = "SEVERITY"
      values = ["Critical", "Important"]
    }
  }
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** `$Latest` launch template with unpinned AMI means unreviewed images enter prod on any scale-out; pin production to an explicit promoted version.
- **Pitfall:** instance refresh with warmup too short marks instances healthy before the app is ready; tune with real startup times and ELB health checks.
- **Pitfall:** forgetting IMDSv2 enforcement and SSM connectivity (VPC endpoints for private subnets).
- **Pitfall:** old AMIs and snapshots accumulate cost; add lifecycle policy (Data Lifecycle Manager or Image Builder lifecycle policies) to deprecate and delete.
- **Follow-up:** "How do you handle a bad AMI that passed tests?" Revert the SSM parameter / launch template version and run instance refresh; AMI deprecation (`aws ec2 enable-image-deprecation`) prevents new use.
- **Follow-up:** "Do you patch containers?" Rebuild base images on a schedule, scan in CI and in ECR (enhanced scanning via Inspector), redeploy; nodes follow the AMI pipeline.
- **Follow-up:** "What about zero-day with no patch yet?" Compensating controls: WAF rule, security group restriction, disable vulnerable module/feature, isolate; track via risk-acceptance record.

---

## Question 76: Database Migrations Inside CI/CD Safely

### 1. Scenario
Your Postgres 15 Aurora cluster backs the orders service (1.8 TB, 4,000 TPS peak, 12 app instances, deployed 15 times a day). Last Tuesday a migration that added a `NOT NULL` column with a default and an index on a 600M-row table ran in the deploy pipeline. It held an `ACCESS EXCLUSIVE` lock for 90 seconds, the connection pool saturated, and the site returned 503s for 4 minutes. The deploy also could not be rolled back because the old code crashed on the new schema. Redesign how migrations run in CI/CD.

### 2. What the interviewer is testing
- Lock behavior of DDL, online schema change techniques.
- Expand/contract (parallel change) and backward/forward compatibility between code and schema.
- Pipeline mechanics: where migrations run, who owns credentials, ordering with deploys, concurrency control.
- Rollback realism: you roll back code, not data.

### 3. Approach / Answer
**Rule 1: Schema changes must be backward compatible with the currently running code and the next code (N and N+1 both work).** That enables rolling deploys and rollback.

**Expand/contract in phases (each phase is its own deploy):**
1. **Expand:** add new nullable column / new table / new index (concurrently). Old code ignores it.
2. **Dual-write / backfill:** new code writes both old and new; backfill historical rows in batches (small transactions, throttled).
3. **Switch reads:** new code reads from new column; verify with metrics/shadow reads.
4. **Contract:** after a soak period and at least one release without rollback, stop writing old, then drop old column in a later release.

**Postgres lock hygiene:**
- `CREATE INDEX CONCURRENTLY` (cannot run inside a transaction block; failed attempts leave an `INVALID` index to drop).
- Add columns as nullable; since Postgres 11, adding a column with a constant default is a metadata-only change, but volatile defaults (`now()` is stable; `random()` volatile) still rewrite the table. Verify per version.
- Add `NOT NULL` safely: add a `CHECK (col IS NOT NULL) NOT VALID`, then `VALIDATE CONSTRAINT` (takes a weaker lock), then `SET NOT NULL` (PG12+ uses the validated constraint to skip the scan), then drop the check.
- Foreign keys: `ADD CONSTRAINT ... NOT VALID` then `VALIDATE`.
- Always set `lock_timeout` (e.g., 3s) and `statement_timeout` in migration sessions, and retry on lock timeout. A DDL waiting for a lock blocks all subsequent queries behind it (lock queue), so a short timeout is critical even if the DDL itself is fast.
- Avoid long-running transactions on the table during migration; check `pg_stat_activity` first.

**Pipeline design:**
- Migrations run as a separate pipeline job before the app rollout (not at app startup in every replica: 12 instances racing, the first slow start blocks readiness, and rollbacks re-run).
- One runner at a time (advisory lock; Flyway/Liquibase/Alembic have their own lock tables).
- Credentials: a dedicated migration role (DDL privileges) fetched from Secrets Manager by an IAM-authenticated job; the app role has only DML.
- Pre-flight checks in CI: lint migrations (e.g., `squawk` for Postgres, `strong_migrations` for Rails, custom rules), run against a production-sized snapshot clone to measure duration and locks.
- Large backfills run as controlled jobs outside the deploy path (ECS task/Step Functions/Lambda loop) with rate limiting, pause/resume, and replica lag awareness.
- Feature flags decouple deploy from release for the read switch.

**Rollback:** roll back code (compatible with schema). Never "down-migrate" data in an emergency; down migrations are for dev environments. Contract steps are irreversible, so gate them behind explicit approval and backups (Aurora snapshot or backtrack on MySQL-compatible; PITR for Postgres).

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Expand/contract with migration job pre-deploy (chosen) | Safe rolling deploys and rollbacks, minimal locks | Multiple releases per change, discipline needed | Any zero-downtime service |
| Migrate on app startup | Simple, no extra job | Race between replicas, slow starts, rollback re-runs, app role needs DDL | Small apps, single instance |
| Blue/green database (Aurora blue/green deployments) | Test major changes on a clone, quick switchover (typically under a minute) | Replication constraints (logical), not for every change; cost of duplicate cluster | Major version upgrades, big structural changes |
| Online schema change tools (gh-ost/pt-osc for MySQL, pg_repack, pgroll) | Rewrite tables without long locks | Extra tooling, triggers/replication overhead, edge cases | Very large tables on MySQL or special Postgres rewrites |
| Maintenance window downtime | Simplest correctness | Business impact | Internal tools, true batch systems |

### 5. Decision and trade-offs
**Decision:** expand/contract policy enforced by linting, migrations as a separate pipeline job with `lock_timeout` and a dedicated role, backfills as throttled jobs, blue/green only for major upgrades.

Trade-offs:
- Slower feature delivery for schema-changing work (2-4 releases) in exchange for safety.
- More code (dual writes) and temporary data duplication.
- Linting can produce false positives; allow a documented override with approval.

### 6. Code
Safe migration (Alembic-style raw SQL for Postgres):
```sql
-- 20250110_add_order_channel.sql  (runs in autocommit for CONCURRENTLY)
SET lock_timeout = '3s';
SET statement_timeout = '15min';

-- Phase 1 (expand): nullable column, metadata-only
ALTER TABLE orders ADD COLUMN channel text;

-- Index without blocking writes
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_orders_channel ON orders (channel);

-- Later release, after backfill: enforce NOT NULL without a long lock
ALTER TABLE orders ADD CONSTRAINT orders_channel_nn CHECK (channel IS NOT NULL) NOT VALID;
ALTER TABLE orders VALIDATE CONSTRAINT orders_channel_nn;
ALTER TABLE orders ALTER COLUMN channel SET NOT NULL;
ALTER TABLE orders DROP CONSTRAINT orders_channel_nn;
```

Throttled backfill in Python (batched, replica-lag aware):
```python
import time, psycopg2, boto3

BATCH = 5000
SLEEP = 0.2
MAX_REPLICA_LAG_S = 5

conn = psycopg2.connect(dsn_from_secret("orders/migration"))
conn.autocommit = True
cw = boto3.client("cloudwatch")

def replica_lag(cluster="orders-prod"):
    m = cw.get_metric_statistics(
        Namespace="AWS/RDS", MetricName="AuroraReplicaLagMaximum",
        Dimensions=[{"Name": "DBClusterIdentifier", "Value": cluster}],
        StartTime=__import__("datetime").datetime.utcnow() - __import__("datetime").timedelta(minutes=2),
        EndTime=__import__("datetime").datetime.utcnow(), Period=60, Statistics=["Maximum"])
    pts = sorted(m["Datapoints"], key=lambda p: p["Timestamp"])
    return (pts[-1]["Maximum"] / 1000.0) if pts else 0.0  # ms -> s

last_id = 0
while True:
    with conn.cursor() as cur:
        cur.execute("""
            WITH batch AS (
              SELECT id FROM orders
              WHERE id > %s AND channel IS NULL
              ORDER BY id LIMIT %s
            )
            UPDATE orders o SET channel = 'web'
            FROM batch WHERE o.id = batch.id
            RETURNING o.id
        """, (last_id, BATCH))
        rows = cur.fetchall()
    if not rows:
        break
    last_id = max(r[0] for r in rows)
    while replica_lag() > MAX_REPLICA_LAG_S:
        time.sleep(2)
    time.sleep(SLEEP)
```
(`dsn_from_secret` fetches credentials from Secrets Manager; implement it with `boto3.client("secretsmanager")`.)

Migration linter step (blocks risky DDL; custom example):
```python
import re, sys, pathlib

RULES = [
    (r"CREATE\s+INDEX\s+(?!CONCURRENTLY)", "Use CREATE INDEX CONCURRENTLY"),
    (r"ALTER\s+TABLE\s+\w+\s+ADD\s+COLUMN\s+\w+\s+\w+.*NOT\s+NULL(?!.*DEFAULT)", "NOT NULL without default rewrites/fails; use expand/contract"),
    (r"DROP\s+(TABLE|COLUMN)", "Contract step requires 'migration-approved' label"),
    (r"ALTER\s+COLUMN\s+\w+\s+TYPE", "Type change rewrites table; use new column"),
]
bad = 0
for f in pathlib.Path("migrations").glob("*.sql"):
    sql = f.read_text()
    if "-- lint:allow" in sql:
        continue
    for pat, msg in RULES:
        if re.search(pat, sql, re.I | re.S):
            print(f"{f}: {msg}")
            bad += 1
sys.exit(1 if bad else 0)
```
Prefer an established linter (`squawk`) in real pipelines; this is a minimal illustration.

Pipeline job (GitHub Actions) running the migration once, before deploy:
```yaml
  migrate:
    runs-on: ubuntu-latest
    environment: production
    permissions: { id-token: write, contents: read }
    steps:
      - uses: actions/checkout@v4
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/gha-migrate-orders
          aws-region: us-east-1
      - name: Run migrations as one-off ECS task
        run: |
          TASK=$(aws ecs run-task --cluster platform --launch-type FARGATE \
            --task-definition orders-migrate:${{ vars.MIGRATE_TD_REV }} \
            --network-configuration "awsvpcConfiguration={subnets=[${{ vars.SUBNETS }}],securityGroups=[${{ vars.SG }}]}" \
            --query 'tasks[0].taskArn' --output text)
          aws ecs wait tasks-stopped --cluster platform --tasks "$TASK"
          CODE=$(aws ecs describe-tasks --cluster platform --tasks "$TASK" \
            --query 'tasks[0].containers[0].exitCode' --output text)
          test "$CODE" = "0"
  deploy:
    needs: migrate
    runs-on: ubuntu-latest
    steps:
      - run: echo "deploy app (see Q8 / Q74)"
```

### 7. Infrastructure as Code
Separate DB roles and a migration task definition:
```hcl
resource "aws_ecs_task_definition" "migrate" {
  family                   = "orders-migrate"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.migrate_task.arn

  container_definitions = jsonencode([{
    name      = "migrate"
    image     = "123456789012.dkr.ecr.us-east-1.amazonaws.com/orders-migrate:${var.image_tag}"
    essential = true
    secrets = [{
      name      = "DB_DSN"
      valueFrom = aws_secretsmanager_secret.migration_dsn.arn
    }]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.migrate.name
        awslogs-region        = "us-east-1"
        awslogs-stream-prefix = "migrate"
      }
    }
  }])
}

# Pre-migration safety: automated snapshot taken by the pipeline before contract steps
resource "aws_backup_plan" "pre_contract" {
  name = "orders-on-demand"
  rule {
    rule_name         = "on-demand"
    target_vault_name = aws_backup_vault.main.name
    lifecycle { delete_after = 35 }
  }
}
```
Database role separation (via the `cyrilgdn/postgresql` provider):
```hcl
resource "postgresql_role" "app" {
  name     = "orders_app"
  login    = true
  password = random_password.app.result
}
resource "postgresql_grant" "app_dml" {
  database    = "orders"
  role        = postgresql_role.app.name
  schema      = "public"
  object_type = "table"
  privileges  = ["SELECT", "INSERT", "UPDATE", "DELETE"]
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** `CREATE INDEX CONCURRENTLY` in a framework that wraps migrations in a transaction fails; configure the tool to run that migration non-transactionally.
- **Pitfall:** renames (`RENAME COLUMN`) break old code instantly; use add new, copy, switch, drop.
- **Pitfall:** long-running reports hold snapshots and block DDL lock acquisition; check `pg_stat_activity` before running and use `lock_timeout` with retry/backoff.
- **Pitfall:** migrations that pass in staging (10 GB) behave differently at 1.8 TB; rehearse on a recent snapshot clone.
- **Follow-up:** "How do you roll back a bad backfill?" Backfills are idempotent and additive (new column); stop job, fix, resume. Keep old column authoritative until verification.
- **Follow-up:** "MySQL?" Use `gh-ost`/`pt-online-schema-change` or `ALGORITHM=INPLACE/INSTANT` DDL (verify version support).
- **Follow-up:** "Multi-tenant schema-per-tenant?" Run migrations per tenant in waves with a canary tenant and a progress ledger.

---

## Question 77: Policy as Code (OPA/Conftest, Checkov, cfn-guard, SCP Testing)

### 1. Scenario
Your security team reviews every Terraform PR manually, creating a 3-day queue. Past incidents: a public S3 bucket, an RDS instance without encryption, a security group open to 0.0.0.0/0 on port 22, and an untagged $9K/month GPU cluster. You have 220 Terraform states and 35 CDK stacks. Design automated guardrails that give developers fast feedback, are enforceable (not advisory), and have an exception process. Also, you want confidence that new SCPs won't break production before rollout.

### 2. What the interviewer is testing
- Layered guardrail model: preventive (SCP, IAM boundaries), detective (Config, Security Hub), and shift-left (CI policy).
- Practical policy authoring (Rego on plan JSON), tool selection, false-positive handling.
- Exception governance and measuring policy effectiveness.
- SCP testing and rollout safety.

### 3. Approach / Answer
**Defense in depth, three layers:**
1. **Shift-left (CI):** evaluate the Terraform plan JSON (more accurate than static HCL because values are resolved) with Conftest/OPA; run Checkov/tfsec-like scanners for broad coverage; `cdk-nag` for CDK; `cfn-guard` for CloudFormation.
2. **Preventive (cloud):** SCPs at the Organization level for non-negotiables (deny disabling CloudTrail, deny non-approved regions, deny public S3 via `s3:PutBucketPublicAccessBlock` removal, require IMDSv2, deny leaving the org). IAM permission boundaries for delegated role creation.
3. **Detective (runtime):** AWS Config managed/custom rules, Security Hub standards (CIS, AWS Foundational), auto-remediation via SSM Automation for low-risk items; EventBridge to ticketing.

**Policy-as-code practices:**
- Policies live in a versioned repo with unit tests (`opa test`), semantic versions, and a changelog. Consumers pin versions; platform team rolls out new rules in `warn` mode for 2 weeks before `deny`.
- Severity tiers: `deny` (block), `warn` (comment), `info`.
- Exceptions: annotation in code (`# policy-exception: CKV_AWS_xxx reason=... ticket=SEC-123 expires=2025-06-30`) validated by CI; the exception list is reviewed by security via CODEOWNERS, expiring automatically.
- Provide developer-friendly messages with fix hints and links.

**SCP testing:**
- Use the IAM policy simulator or `iam:SimulatePrincipalPolicy` (note: simulator accounts for SCPs only in limited ways; verify behavior) and, more reliably, test in a sandbox OU with representative workloads.
- Use CloudTrail Lake/Athena to find API calls that the new SCP would have denied over the last 30-90 days (query for the denied actions by principal and account) before attaching.
- Roll out OU by OU: sandbox, dev, staging, then prod, with a break-glass role exempted (via `aws:PrincipalArn` condition) to prevent lockout.
- Keep the root/management account considerations: SCPs do not affect the management account.

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| OPA/Conftest on plan JSON | Flexible Rego, evaluates resolved values, reusable across K8s/Terraform/CI | Rego learning curve | Custom org rules, mixed IaC |
| Checkov | Huge built-in rule library, supports Terraform/CFN/K8s/Dockerfile, quick start | Less flexible custom logic (though Python/YAML custom checks exist), noise | Broad baseline quickly |
| cfn-guard | Declarative DSL for CloudFormation (and CDK output) | Narrower ecosystem | CloudFormation-heavy shops |
| cdk-nag | Aspects-based checks in CDK, suppression with reasons | CDK only | CDK stacks |
| Sentinel / Terraform Cloud policies | Native in HCP Terraform, enforcement levels | Paid tier, vendor lock | Teams already on HCP Terraform |
| Config rules + auto remediation | Catches console-created resources and drift | After the fact (detective) | Runtime coverage |
| SCPs | Hard prevention regardless of tooling | Coarse, can break workflows, no testing built in | Non-negotiable guardrails |

### 5. Decision and trade-offs
**Decision:** Checkov for baseline coverage, Conftest/Rego for org-specific rules on plan JSON, cdk-nag for CDK, SCPs for hard guardrails, Config/Security Hub for detection and auto-remediation of low-risk issues. Policies versioned and tested; `warn` before `deny`.

Trade-offs:
- Multiple tools overlap; maintain a rule-ownership matrix to avoid duplicate failures.
- Strict `deny` slows delivery when rules are wrong; exception workflow and SLA for policy fixes mitigate.
- SCP complexity grows; document intent per SCP and keep them few and coarse.

### 6. Code
Rego policy on Terraform plan JSON (`policy/s3.rego`):
```rego
package terraform.s3

import rego.v1

deny contains msg if {
  some rc in input.resource_changes
  rc.type == "aws_s3_bucket"
  rc.change.actions[_] in {"create", "update"}
  not has_public_access_block(rc.address)
  msg := sprintf("%s: S3 bucket must have a public access block (add aws_s3_bucket_public_access_block)", [rc.address])
}

has_public_access_block(bucket_addr) if {
  some rc in input.resource_changes
  rc.type == "aws_s3_bucket_public_access_block"
  rc.change.after.block_public_acls == true
  rc.change.after.block_public_policy == true
  rc.change.after.ignore_public_acls == true
  rc.change.after.restrict_public_buckets == true
}

# Note: matching the block to a specific bucket requires comparing bucket IDs from
# plan configuration references; production policies should resolve configuration.resources
# references. This example checks that at least one fully-blocking PAB exists in the plan.
```

Rego for required tags and open SSH:
```rego
package terraform.baseline

import rego.v1

required_tags := {"owner", "cost-center", "env"}

deny contains msg if {
  some rc in input.resource_changes
  rc.change.actions[_] in {"create", "update"}
  startswith(rc.type, "aws_")
  tags := object.get(rc.change.after, "tags", {})
  taggable(rc.type)
  missing := required_tags - {k | tags[k]}
  count(missing) > 0
  msg := sprintf("%s missing required tags: %v", [rc.address, missing])
}

taggable(t) if t in {"aws_instance", "aws_db_instance", "aws_s3_bucket", "aws_eks_cluster", "aws_lb"}

deny contains msg if {
  some rc in input.resource_changes
  rc.type == "aws_security_group_rule"
  rc.change.after.type == "ingress"
  rc.change.after.from_port <= 22
  rc.change.after.to_port >= 22
  "0.0.0.0/0" in rc.change.after.cidr_blocks
  msg := sprintf("%s: SSH open to the world", [rc.address])
}
```

Rego unit test:
```rego
package terraform.baseline_test

import rego.v1
import data.terraform.baseline

test_open_ssh_denied if {
  inp := {"resource_changes": [{
    "address": "aws_security_group_rule.ssh", "type": "aws_security_group_rule",
    "change": {"actions": ["create"], "after": {"type": "ingress", "from_port": 22, "to_port": 22, "cidr_blocks": ["0.0.0.0/0"]}}
  }]}
  count(baseline.deny) == 1 with input as inp
}
```
Run: `opa test policy/ -v` and `conftest test tfplan.json -p policy/ --all-namespaces`.

cfn-guard rule:
```
let s3 = Resources.*[ Type == 'AWS::S3::Bucket' ]
rule s3_encrypted when %s3 !empty {
  %s3.Properties.BucketEncryption exists
  <<Bucket must define BucketEncryption>>
}
```

Query CloudTrail Lake to see what a proposed SCP would have blocked (example: deny use of regions outside us-east-1/eu-west-1):
```sql
SELECT userIdentity.arn, eventSource, eventName, awsRegion, COUNT(*) AS calls
FROM <event_data_store_id>
WHERE eventTime > timestamp '2025-01-01 00:00:00'
  AND awsRegion NOT IN ('us-east-1', 'eu-west-1', 'us-east-2')
  AND eventSource NOT IN ('iam.amazonaws.com', 'sts.amazonaws.com', 'cloudfront.amazonaws.com', 'route53.amazonaws.com')
GROUP BY userIdentity.arn, eventSource, eventName, awsRegion
ORDER BY calls DESC
LIMIT 100
```

Python: validate policy exceptions have tickets and are not expired.
```python
import re, sys, datetime as dt, pathlib

PATTERN = re.compile(r"policy-exception:\s*(?P<rule>\S+)\s+reason=(?P<reason>.+?)\s+ticket=(?P<ticket>[A-Z]+-\d+)\s+expires=(?P<exp>\d{4}-\d{2}-\d{2})")
today = dt.date.today()
bad = 0
for f in pathlib.Path(".").rglob("*.tf"):
    for i, line in enumerate(f.read_text().splitlines(), 1):
        if "policy-exception" in line:
            m = PATTERN.search(line)
            if not m:
                print(f"{f}:{i} malformed exception"); bad += 1; continue
            if dt.date.fromisoformat(m["exp"]) < today:
                print(f"{f}:{i} exception for {m['rule']} expired {m['exp']}"); bad += 1
sys.exit(1 if bad else 0)
```

### 7. Infrastructure as Code
Preventive SCPs:
```hcl
data "aws_iam_policy_document" "guardrails" {
  statement {
    sid       = "DenyDisableCloudTrail"
    effect    = "Deny"
    actions   = ["cloudtrail:StopLogging", "cloudtrail:DeleteTrail", "cloudtrail:UpdateTrail"]
    resources = ["*"]
    condition {
      test     = "ArnNotLike"
      variable = "aws:PrincipalArn"
      values   = ["arn:aws:iam::*:role/security-break-glass"]
    }
  }

  statement {
    sid       = "DenyNonApprovedRegions"
    effect    = "Deny"
    not_actions = ["iam:*", "sts:*", "cloudfront:*", "route53:*", "support:*", "organizations:*"]
    resources = ["*"]
    condition {
      test     = "StringNotEquals"
      variable = "aws:RequestedRegion"
      values   = ["us-east-1", "us-east-2", "eu-west-1"]
    }
  }

  statement {
    sid       = "RequireIMDSv2"
    effect    = "Deny"
    actions   = ["ec2:RunInstances"]
    resources = ["arn:aws:ec2:*:*:instance/*"]
    condition {
      test     = "StringNotEquals"
      variable = "ec2:MetadataHttpTokens"
      values   = ["required"]
    }
  }

  statement {
    sid       = "ProtectPublicAccessBlock"
    effect    = "Deny"
    actions   = ["s3:PutAccountPublicAccessBlock", "s3:PutBucketPublicAccessBlock"]
    resources = ["*"]
    condition {
      test     = "ArnNotLike"
      variable = "aws:PrincipalArn"
      values   = ["arn:aws:iam::*:role/security-break-glass"]
    }
  }
}

resource "aws_organizations_policy" "guardrails" {
  name    = "org-guardrails"
  type    = "SERVICE_CONTROL_POLICY"
  content = data.aws_iam_policy_document.guardrails.json
}

resource "aws_organizations_policy_attachment" "sandbox_first" {
  policy_id = aws_organizations_policy.guardrails.id
  target_id = var.sandbox_ou_id # roll out OU by OU
}
```
The "RequireIMDSv2" SCP may block services/tools launching instances; test it in sandbox first. SCP size limit is 5,120 characters (verify current limit) so keep policies compact.

Detective rule with auto-remediation:
```hcl
resource "aws_config_config_rule" "s3_public_read" {
  name = "s3-bucket-public-read-prohibited"
  source {
    owner             = "AWS"
    source_identifier = "S3_BUCKET_PUBLIC_READ_PROHIBITED"
  }
}

resource "aws_config_remediation_configuration" "s3_public_read" {
  config_rule_name = aws_config_config_rule.s3_public_read.name
  target_type      = "SSM_DOCUMENT"
  target_id        = "AWS-DisableS3BucketPublicReadWrite"
  automatic        = true
  maximum_automatic_attempts = 3
  retry_attempt_seconds      = 60
  parameter {
    name           = "S3BucketName"
    resource_value = "RESOURCE_ID"
  }
  parameter {
    name         = "AutomationAssumeRole"
    static_value = aws_iam_role.config_remediation.arn
  }
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** policies on HCL source miss values from variables/modules; evaluate plan JSON.
- **Pitfall:** SCP `Deny` with `NotAction` and global services creates lockouts; always test and keep a break-glass path.
- **Pitfall:** alert fatigue from noisy detective rules; tune and prioritize.
- **Pitfall:** scanner suppressions copy-pasted forever; expire exceptions.
- **Follow-up:** "How do you handle brownfield violations?" Baseline file (accept existing, block new), plus a burn-down dashboard by team.
- **Follow-up:** "Who owns policies?" Security owns intent, platform owns tooling, service teams propose exceptions; policy changes go through PR with tests.
- **Follow-up:** "How do you measure success?" Violations per PR, mean time to remediate drift, exception count/age, PR cycle time for security review (target: near zero manual reviews).

---

## Question 78: Terraform Destroy Accident and State Corruption Recovery

### 1. Scenario
At 14:20 on a Thursday, an engineer ran `terraform destroy` intending to clear a personal dev workspace but their shell had `AWS_PROFILE=prod` and the working directory was `live/prod/us-east-1/data`. The command prompted for confirmation, they typed `yes`, and 3 minutes later the RDS instance (no deletion protection, final snapshot skipped by config), an ElastiCache cluster, and an S3 bucket (empty, force_destroy) were gone. In the same hour the incident team ran `terraform force-unlock` and applied again, and the state file now disagrees with reality. You are the incident lead. Recover and then make sure it cannot happen again.

### 2. What the interviewer is testing
- Calm, ordered incident response: contain, assess, restore, verify.
- Backup/restore knowledge for RDS (PITR, snapshots, retained automated backups), S3 versioning, state recovery.
- Terraform state manipulation: import, `state rm`, restore state versions, `refresh-only`.
- Preventive controls: `prevent_destroy`, deletion protection, SCPs, approvals, separate credentials.

### 3. Approach / Answer
**Phase 0: Stop the bleeding (first 5 minutes).**
- Freeze all Terraform runs for the affected states (disable pipelines, revoke apply role session temporarily).
- Declare SEV1, assign roles (commander, scribe, comms).
- Do not run `terraform apply` again until you understand state.
- Snapshot current state file versions (S3 versioning keeps them; copy the key and version IDs into the incident doc).

**Phase 1: Assess damage (15 minutes).**
- CloudTrail: `DeleteDBInstance`, `DeleteCacheCluster`, `DeleteBucket` events with principal and request parameters (did `SkipFinalSnapshot=true`?).
- Check what remains: `aws rds describe-db-snapshots`, `describe-db-cluster-snapshots`, and importantly **retained automated backups** (`aws rds describe-db-instance-automated-backups`), which RDS can retain after deletion if "retain automated backups" was enabled on delete (default when deleting via console is a choice; via API `--delete-automated-backups` defaults to true meaning backups are deleted; verify). Also AWS Backup recovery points (independent of the instance), cross-region snapshot copies, and read replicas in other regions.
- Business impact: data written since the last recoverable point (RPO).

**Phase 2: Restore data.**
- RDS: restore from the best source:
  1. AWS Backup recovery point or manual snapshot (fast, known time).
  2. Retained automated backup with point-in-time restore to just before 14:20 (`restore-db-instance-to-point-in-time --source-db-instance-automated-backups-arn ...`), minimizing data loss.
  3. Cross-region copy or replica promotion if nothing else.
- Restore to a new instance with the same identifier if possible (identifier is freed after deletion), or a new name then update endpoints (use a CNAME in Route 53 so apps don't change).
- Restore the same parameter group, subnet group, security groups, KMS key.
- ElastiCache: restore from latest snapshot or rebuild cache (cache is rebuildable; warm it gradually to avoid thundering herd on the database).
- S3: if versioning was enabled, restore delete markers/versions; if bucket was deleted, contents are gone unless replicated; recreate and restore from replication/backup.

**Phase 3: Reconcile Terraform state.**
Goal: code and state describe reality again without recreating resources.
1. Restore the pre-incident state version from S3 (copy previous version to current) OR start from current state.
2. Run `terraform plan -refresh-only` to see what Terraform believes changed; do not apply create/destroy yet.
3. For the restored RDS instance: `terraform import aws_db_instance.orders <identifier>` (or `import` block), then plan until no diff (adjust config for differences like parameter group, restored storage settings).
4. If state still holds entries for resources that no longer exist, `terraform state rm <addr>` then import the new ones.
5. Verify with `terraform plan` showing no changes (or only intentional ones) before re-enabling pipelines.

**Phase 4: Post-incident prevention (see code).**
- `lifecycle { prevent_destroy = true }` on stateful resources (note: it blocks destroy in Terraform, but removing the block and applying still destroys; combine with cloud-side protection).
- `deletion_protection = true` on RDS/Aurora and ElastiCache where supported; `skip_final_snapshot = false` with a named final snapshot.
- S3: versioning, MFA delete (root only, rarely practical), Object Lock for critical buckets, replication, bucket policy denying `s3:DeleteBucket` except for a specific role.
- SCP denying `rds:DeleteDBInstance` / `rds:DeleteDBCluster` on resources tagged `protected=true` unless the principal is a break-glass role; or deny `ModifyDBInstance` that disables deletion protection.
- Human guardrails: separate AWS profiles with distinct credentials, prompts/shell prompt showing account/profile, no prod credentials on laptops (SSO with read-only default role, elevation via approvals), `TF_CLI_ARGS` safeguards, and forbidding `destroy` in prod pipelines (the apply role lacks `rds:DeleteDBInstance`).
- AWS Backup with vault lock for tamper-resistant backups, cross-account copies.

### 4. Alternatives table (recovery source selection)

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Retained automated backup PITR | Minimal data loss (seconds-minutes) | Only exists if retention on delete was set | Fresh deletion with retained backups |
| AWS Backup recovery point / manual snapshot | Reliable, independent of instance lifecycle | Data loss since last snapshot (hours) | Standard backup plan in place |
| Cross-region/cross-account snapshot copy | Survives account-level or region problems | Possibly older, restore time and cost | Ransomware/compromise scenarios |
| Promote cross-region read replica | Fast, near-current data | Replica might have been deleted too; may lag | Multi-region replica exists |
| Rebuild from application events/logs | Last resort for gap filling | Complex, partial | Gap between snapshot and deletion |

State recovery options:

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Restore previous S3 state version | Fast, exact historical view | Loses knowledge of resources created since | State corrupted/overwritten |
| `terraform import` into current state | Precise, auditable | Manual per resource | Few resources recreated |
| Rebuild state from scratch | Clean | Slow, high risk of mistakes | Catastrophic corruption |
| `state rm` + re-apply | Quick for orphan entries | Can recreate/destroy real resources if config differs | Only after reviewing plan |

### 5. Decision and trade-offs
**Decision:** freeze automation, restore data first from the least-lossy source (retained automated backup PITR if present, else latest AWS Backup point), then reconcile Terraform via import with `plan` verification. Afterwards implement layered protection: Terraform `prevent_destroy`, cloud deletion protection, SCP/permissions removing delete capability from automation roles, and tested restore runbooks.

Trade-offs:
- `prevent_destroy` makes legitimate decommissioning require a two-step change (remove flag, then destroy) which is desired friction.
- Deletion protection requires a deliberate modify-then-delete workflow; acceptable.
- Stronger separation of duties slows break-glass use; mitigate with a documented, audited emergency path.

### 6. Code
Find CloudTrail evidence and what backups exist:
```bash
# Who deleted what
aws cloudtrail lookup-events \
  --lookup-attributes AttributeKey=EventName,AttributeValue=DeleteDBInstance \
  --start-time "$(date -u -d '-3 hours' +%FT%TZ)" \
  --query 'Events[].{time:EventTime,user:Username,event:CloudTrailEvent}' --output json \
  | jq -r '.[] | [.time,.user,(.event|fromjson|.requestParameters|tostring)] | @tsv'

# Retained automated backups of deleted instances
aws rds describe-db-instance-automated-backups \
  --query 'DBInstanceAutomatedBackups[?Status==`retained`].[DBInstanceIdentifier,DBInstanceAutomatedBackupsArn,RestoreWindow.LatestTime]' \
  --output table

# Manual snapshots and AWS Backup points
aws rds describe-db-snapshots --snapshot-type manual \
  --query 'DBSnapshots[?DBInstanceIdentifier==`orders-prod`].[DBSnapshotIdentifier,SnapshotCreateTime]' --output table
aws backup list-recovery-points-by-resource \
  --resource-arn arn:aws:rds:us-east-1:123456789012:db:orders-prod \
  --query 'RecoveryPoints[].[RecoveryPointArn,CreationDate,Status]' --output table
```

Point-in-time restore from a retained automated backup:
```bash
aws rds restore-db-instance-to-point-in-time \
  --source-db-instance-automated-backups-arn "arn:aws:rds:us-east-1:123456789012:auto-backup:ab-EXAMPLE" \
  --target-db-instance-identifier orders-prod \
  --restore-time 2025-02-13T14:19:30Z \
  --db-subnet-group-name orders-private \
  --vpc-security-group-ids sg-0abc123 \
  --db-parameter-group-name orders-pg15 \
  --deletion-protection \
  --no-publicly-accessible
```
Check the exact flag names with `aws rds restore-db-instance-to-point-in-time help` for your CLI version.

Terraform reconciliation:
```bash
cd live/prod/us-east-1/data
terraform init
terraform state pull > state.before.json          # evidence
terraform plan -refresh-only -out=refresh.plan
terraform show refresh.plan | less                 # read carefully, do not apply blindly

terraform state rm aws_db_instance.orders         # only if the stale entry remains
terraform import aws_db_instance.orders orders-prod
terraform plan                                     # iterate on config until clean
```

Restore a state version and list history:
```python
import boto3, sys
s3 = boto3.client("s3")
bucket, key = "acme-tfstate-prod-123456789012", "prod/us-east-1/data/terraform.tfstate"

versions = s3.list_object_versions(Bucket=bucket, Prefix=key)["Versions"]
for v in sorted(versions, key=lambda x: x["LastModified"], reverse=True)[:10]:
    print(v["VersionId"], v["LastModified"], v["Size"], "LATEST" if v["IsLatest"] else "")

if len(sys.argv) > 1:   # restore: python restore.py <VersionId>
    s3.copy_object(Bucket=bucket, Key=key,
                   CopySource={"Bucket": bucket, "Key": key, "VersionId": sys.argv[1]},
                   ServerSideEncryption="aws:kms")
    print("restored", sys.argv[1])
```

### 7. Infrastructure as Code
Protection in code:
```hcl
resource "aws_db_instance" "orders" {
  identifier                = "orders-prod"
  engine                    = "postgres"
  engine_version            = "15.7"
  instance_class            = "db.r6g.2xlarge"
  allocated_storage         = 1800
  storage_encrypted         = true
  kms_key_id                = aws_kms_key.rds.arn
  backup_retention_period   = 14
  deletion_protection       = true
  skip_final_snapshot       = false
  final_snapshot_identifier = "orders-prod-final"
  delete_automated_backups  = false  # keep PITR window after deletion (verify argument support in your provider)

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_backup_vault" "locked" {
  name        = "orders-vault"
  kms_key_arn = aws_kms_key.backup.arn
}

resource "aws_backup_vault_lock_configuration" "locked" {
  backup_vault_name   = aws_backup_vault.locked.name
  min_retention_days  = 7
  max_retention_days  = 365
  changeable_for_days = 3 # compliance mode after this cooling-off period; irreversible, plan carefully
}

resource "aws_backup_plan" "daily_with_copy" {
  name = "orders-daily"
  rule {
    rule_name         = "daily"
    target_vault_name = aws_backup_vault.locked.name
    schedule          = "cron(0 5 * * ? *)"
    lifecycle { delete_after = 35 }
    copy_action {
      destination_vault_arn = var.dr_account_vault_arn # cross-account/region copy
      lifecycle { delete_after = 90 }
    }
  }
}
```
SCP protecting tagged resources from deletion by anyone except break-glass:
```hcl
data "aws_iam_policy_document" "protect_data" {
  statement {
    sid       = "DenyDeleteProtectedData"
    effect    = "Deny"
    actions   = ["rds:DeleteDBInstance", "rds:DeleteDBCluster", "elasticache:DeleteReplicationGroup",
                 "rds:ModifyDBInstance", "s3:DeleteBucket"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/protected"
      values   = ["true"]
    }
    condition {
      test     = "ArnNotLike"
      variable = "aws:PrincipalArn"
      values   = ["arn:aws:iam::*:role/data-break-glass"]
    }
  }
}
```
Note: tag-based condition keys (`aws:ResourceTag`) are not supported by every API/action; verify per action in the Service Authorization Reference. Also note denying `rds:ModifyDBInstance` blocks legitimate modifications; scope more narrowly with condition keys if needed.

### 8. Pitfalls and follow-ups
- **Pitfall:** `force-unlock` without verifying the lock holder; it can allow two concurrent applies and corrupt state.
- **Pitfall:** applying to "fix" before reading the plan; Terraform may recreate resources with new empty data and mask the data-loss window.
- **Pitfall:** automated backups deleted along with the instance by default on API deletion; configure retention explicitly.
- **Pitfall:** `prevent_destroy` is code-level only; it does not stop console/CLI deletion.
- **Pitfall:** restored RDS comes with a new endpoint and possibly default security groups/parameter groups.
- **Follow-up:** "What if state is lost entirely?" Rebuild via import blocks, using `terraform plan -generate-config-out` and AWS resource inventory (Resource Explorer, AWS Config) to enumerate; consider `terraformer`/`aws2tf` for bulk generation, then review.
- **Follow-up:** "How do you prove recovery works?" Quarterly restore drills with timed RTO/RPO, automated restore testing (AWS Backup restore testing feature; verify availability).
- **Follow-up:** "Postmortem content?" Contributing factors (shared profile, no deletion protection, destroy allowed), not blame; action items with owners and dates.

---

## Question 79: Runtime Config and Feature Flags (AppConfig vs LaunchDarkly vs Home-Grown)

### 1. Scenario
Your e-commerce platform has 60 services. Currently, behavior toggles live in environment variables (requires redeploys, 12 minutes each), a Postgres `settings` table polled every 5 seconds by 40 services (causing 480 QPS of useless load), and ad hoc code. Last quarter a new recommendation algorithm shipped to 100% and caused a 12% conversion drop; rollback took 25 minutes because it required a deploy. Product also wants percentage rollouts by customer segment and an audit trail. Security wants flags to be authorization-aware and changes to be approved. Choose an approach and design it, including failure behavior when the flag service is unavailable.

### 2. What the interviewer is testing
- Separation of deploy from release, kill switches, progressive exposure.
- Distinguishing config (operational values) from feature flags (user-targeted rollouts) from experiments.
- Build vs buy trade-offs, SDK design (local evaluation, caching, streaming), failure modes.
- Governance: audit, approvals, flag lifecycle (flag debt).

### 3. Approach / Answer
**Categorize use cases:**
1. **Operational/kill switches** (disable recommendations, switch to read-only mode, change timeouts): must work during incidents, even if the vendor is down.
2. **Release flags** (progressive rollout: 1%, 10%, 50%): targeting by user/tenant attributes.
3. **Experiments** (A/B with statistical analysis): needs assignment consistency and metrics integration.
4. **Permission/entitlement flags:** these belong in the authorization system, not the flag system.

**Design principles:**
- **Evaluate locally, cache aggressively.** The SDK fetches full rule sets and evaluates in-process (microseconds, no network on the hot path). Streaming or polling updates arrive in seconds.
- **Fail static:** if the control plane is down, serve last-known-good from memory; on cold start with no cache, use bundled defaults compiled into the code (safe default = old behavior/off).
- **Defaults in code are mandatory** for every flag, documenting safe fallback.
- **Gradual config deployment with automatic rollback:** AppConfig supports deployment strategies (linear/exponential rollout over minutes, bake time) with CloudWatch alarms that trigger automatic rollback. This is very valuable for operational config.
- **Consistent bucketing:** hash(flag_key + user_id) mod 100 so a user stays in the same bucket; changing percentages monotonically expands cohorts.
- **Governance:** changes via PR (config in Git, validated with JSON Schema or Lambda validators in AppConfig) or UI with approval workflow; audit logs to CloudTrail/vendor audit; flags carry owner, ticket, expiry date; weekly job reports stale flags.
- **Observability:** emit the flag variation in logs/traces and attach to metrics (so a conversion drop can be correlated to the flag), plus guardrail metrics for automatic rollback.

**Choosing between tools:**
- **AWS AppConfig (Feature Flags and freeform configuration):** AWS-native, IAM-controlled, cheap, deployment strategies with alarm rollback, validators, Lambda extension/agent for local caching. Weak at advanced targeting/experimentation UI, though feature flag support includes simple attribute-based rules/multi-variants (verify current capabilities).
- **LaunchDarkly (or Unleash, Flagsmith, Statsig):** rich targeting, experimentation, approvals, SDKs with streaming; vendor cost per seat/MAU and external dependency; data residency review.
- **Home-grown (DynamoDB/S3 + SDK):** full control, cheap at first; you will rebuild targeting, audit, UI, SDKs, and staleness handling, and own the on-call. Rarely worth it unless extreme constraints.

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| AWS AppConfig | IAM integration, deployment strategies with auto-rollback, validators, low cost, local caching agent/extension | Limited targeting/experimentation UX, you build tooling around it | Operational config, kill switches, AWS-centric teams |
| LaunchDarkly / Statsig | Mature targeting, experimentation, approvals, streaming SDKs | Cost, vendor dependency, data sharing considerations | Product-led rollouts and experiments at scale |
| Unleash / Flagsmith (self-hosted OSS) | Control, no per-seat cost, decent feature set | You run and secure it, HA and scaling on you | Data residency constraints, cost sensitivity with ops capacity |
| SSM Parameter Store polling | Simple, cheap | No targeting, polling overhead, throttling limits, no gradual rollout | Static config, few services |
| DB table + polling | Familiar | Load, no audit/approval, race conditions, SPOF | Tiny systems only |
| Env vars + redeploy | Simple, versioned | Slow, couples release to deploy | Truly static config |

### 5. Decision and trade-offs
**Decision (hybrid):** AppConfig for operational config and kill switches (alarm-based automatic rollback, IAM-based approvals, in-VPC delivery via extension), plus a product flag platform (LaunchDarkly or Unleash) for targeted rollouts/experiments, with a thin internal wrapper so call sites use a single interface and defaults are required. Flags have expiry and owners.

Trade-offs:
- Two systems add cognitive load; the wrapper and a decision guide (config vs flag vs experiment) limit confusion.
- Vendor cost and dependency are mitigated via local evaluation and last-known-good caching.
- Strict "default required, expiry required" adds friction but prevents flag debt.

### 6. Code
Python wrapper with local caching, safe defaults, and consistent bucketing:
```python
import hashlib, json, os, threading, time, urllib.request
from dataclasses import dataclass

APPCONFIG_URL = "http://localhost:2772/applications/shop/environments/prod/configurations/flags"  # AppConfig agent/extension

@dataclass(frozen=True)
class Flag:
    key: str
    default: bool

class Flags:
    def __init__(self, refresh_s=15):
        self._data = {}
        self._lock = threading.RLock()
        self._refresh_s = refresh_s
        self._last_ok = 0.0
        threading.Thread(target=self._loop, daemon=True).start()

    def _fetch(self):
        with urllib.request.urlopen(APPCONFIG_URL, timeout=1.0) as r:
            return json.loads(r.read())

    def _loop(self):
        while True:
            try:
                data = self._fetch()
                with self._lock:
                    self._data = data
                    self._last_ok = time.time()
            except Exception:
                pass  # keep last-known-good
            time.sleep(self._refresh_s)

    @staticmethod
    def _bucket(flag_key: str, unit_id: str) -> int:
        h = hashlib.sha256(f"{flag_key}:{unit_id}".encode()).hexdigest()
        return int(h[:8], 16) % 100

    def enabled(self, flag: Flag, user_id: str = "", tenant: str = "") -> bool:
        with self._lock:
            cfg = self._data.get(flag.key)
        if cfg is None:
            return flag.default
        if not cfg.get("enabled", False):
            return False
        if tenant and tenant in cfg.get("deny_tenants", []):
            return False
        if tenant and tenant in cfg.get("allow_tenants", []):
            return True
        pct = cfg.get("rollout_percent", 100)
        return self._bucket(flag.key, user_id or tenant or "anon") < pct

flags = Flags()
NEW_RECS = Flag("new_recommendations", default=False)

def get_recommendations(user_id):
    if flags.enabled(NEW_RECS, user_id=user_id):
        return new_algo(user_id)
    return old_algo(user_id)
```
(The AppConfig Lambda extension/agent exposes a local HTTP endpoint on port 2772 by default and handles session/token polling and caching; for ECS/EC2 run the AppConfig Agent as a sidecar. Verify the current agent setup.)

Flag with rules (AppConfig freeform JSON validated by schema):
```json
{
  "new_recommendations": {
    "enabled": true,
    "rollout_percent": 10,
    "allow_tenants": ["internal-dogfood"],
    "deny_tenants": ["enterprise-frozen"],
    "owner": "recs-team",
    "ticket": "RECS-912",
    "expires": "2025-04-01"
  }
}
```

Stale flag report:
```python
import boto3, json, datetime as dt

appconfig = boto3.client("appconfigdata")
# Fetch current config via a session, then report flags past 'expires'.
sess = appconfig.start_configuration_session(
    ApplicationIdentifier="shop", EnvironmentIdentifier="prod",
    ConfigurationProfileIdentifier="flags")
cfg = json.loads(appconfig.get_latest_configuration(
    ConfigurationToken=sess["InitialConfigurationToken"])["Configuration"].read())
today = dt.date.today()
for k, v in cfg.items():
    exp = dt.date.fromisoformat(v["expires"])
    if exp < today:
        print(f"STALE: {k} owner={v['owner']} ticket={v['ticket']} expired={exp}")
```

### 7. Infrastructure as Code
AppConfig with alarm-based rollback and validation:
```hcl
resource "aws_appconfig_application" "shop" {
  name = "shop"
}

resource "aws_appconfig_environment" "prod" {
  name           = "prod"
  application_id = aws_appconfig_application.shop.id

  monitor {
    alarm_arn      = aws_cloudwatch_metric_alarm.checkout_errors.arn
    alarm_role_arn = aws_iam_role.appconfig_monitor.arn
  }
}

resource "aws_appconfig_configuration_profile" "flags" {
  application_id = aws_appconfig_application.shop.id
  name           = "flags"
  location_uri   = "hosted"

  validator {
    type    = "JSON_SCHEMA"
    content = file("${path.module}/flags.schema.json")
  }
}

resource "aws_appconfig_deployment_strategy" "gradual" {
  name                           = "linear-20pct-per-5min"
  deployment_duration_in_minutes = 20
  growth_factor                  = 20
  growth_type                    = "LINEAR"
  final_bake_time_in_minutes     = 10
  replicate_to                   = "NONE"
}

resource "aws_appconfig_hosted_configuration_version" "v" {
  application_id           = aws_appconfig_application.shop.id
  configuration_profile_id = aws_appconfig_configuration_profile.flags.configuration_profile_id
  content_type             = "application/json"
  content                  = file("${path.module}/flags.json")
}

resource "aws_appconfig_deployment" "prod" {
  application_id           = aws_appconfig_application.shop.id
  environment_id           = aws_appconfig_environment.prod.environment_id
  configuration_profile_id = aws_appconfig_configuration_profile.flags.configuration_profile_id
  configuration_version    = aws_appconfig_hosted_configuration_version.v.version_number
  deployment_strategy_id   = aws_appconfig_deployment_strategy.gradual.id
}

resource "aws_cloudwatch_metric_alarm" "checkout_errors" {
  alarm_name          = "checkout-5xx-rate"
  namespace           = "AWS/ApplicationELB"
  metric_name         = "HTTPCode_Target_5XX_Count"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 3
  threshold           = 50
  comparison_operator = "GreaterThanThreshold"
  dimensions          = { LoadBalancer = var.alb_arn_suffix }
}
```
Kill switches that must act immediately can use a deployment strategy `AppConfig.AllAtOnce` (predefined), with IAM restricting who can deploy it.

CDK equivalent snippet (TypeScript) for the Lambda extension layer and IAM:
```ts
fn.addLayers(lambda.LayerVersion.fromLayerVersionArn(this, 'AppConfigExt',
  'arn:aws:lambda:us-east-1:027255383542:layer:AWS-AppConfig-Extension:128')); // verify current account/version in AWS docs
fn.addToRolePolicy(new iam.PolicyStatement({
  actions: ['appconfig:StartConfigurationSession', 'appconfig:GetLatestConfiguration'],
  resources: [`arn:aws:appconfig:${this.region}:${this.account}:application/${appId}/environment/${envId}/configuration/${profileId}`],
}));
```

### 8. Pitfalls and follow-ups
- **Pitfall:** flag evaluation in a hot loop making network calls; evaluate locally.
- **Pitfall:** nested/interdependent flags creating untestable combinations; limit dependencies and delete flags after rollout.
- **Pitfall:** sticky bucketing breaks if you change the hash inputs; version your bucketing algorithm.
- **Pitfall:** treating flags as authorization; never gate security-sensitive access solely by a client-visible flag.
- **Pitfall:** flag changes bypassing change management; require approvals and link to incident process.
- **Follow-up:** "What if the flag service is down at cold start?" Bundled defaults and snapshot baked into the image (periodically refreshed) so new instances don't start blind.
- **Follow-up:** "How do you test flags?" Test both variations in CI; contract tests for default behavior; chaos test by blocking the flag endpoint.
- **Follow-up:** "How do you clean up flag debt?" Expiry dates, ownership, weekly report, bots opening removal PRs, and a limit on active flags per service.

---

## Question 80: FinOps (Tagging, Budgets, Anomaly Detection, Unit Economics)

### 1. Scenario
Your AWS bill went from $310K to $480K per month over two quarters while revenue grew 18%. Finance cannot attribute 35% of spend to any team because resources are untagged or inconsistently tagged. Engineering leaders each claim they are efficient. There are 70 accounts, EKS shared clusters, a data platform with S3 + Athena + EMR, and data transfer charges nobody understands. You are asked to implement a FinOps practice: allocation, accountability, guardrails, anomaly detection, and unit economics (cost per order, cost per 1,000 requests, cost per active tenant) in 90 days without slowing delivery.

### 2. What the interviewer is testing
- Cost allocation mechanics (tags, accounts, cost categories, Kubernetes allocation, shared costs).
- Practical tooling (Cost Explorer, CUR 2.0/Data Exports, Budgets, Cost Anomaly Detection, Compute Optimizer).
- Unit economics and engineering incentives, not just cutting.
- Commitment management (Savings Plans, RIs) and the biggest cost drivers (data transfer, NAT, idle resources, over-provisioning, logs).

### 3. Approach / Answer
**Phase 1 (weeks 1-3): Visibility and allocation.**
- **Account structure is the most reliable allocation**: one account per team/environment/workload is the strongest boundary (no tag needed). Use Organizations OUs.
- **Tag taxonomy** (small and enforced): `owner` (team), `service`, `env`, `cost-center`, optionally `data-classification`. Activate them as **cost allocation tags** in Billing (takes up to 24 hours to appear and is not retroactive; verify current behavior).
- **Enforce** via: Tag Policies (standardize keys/values), SCP/IAM conditions requiring tags on create for key services (`aws:RequestTag/owner`), Terraform `default_tags` in the provider, CI policy checks (Q77), Config rule `required-tags`, and automated tag-propagation (e.g., from CloudFormation stacks/Terraform).
- **Backfill** untagged resources: Tag Editor / Resource Groups Tagging API using account-to-team mapping and resource naming; unallocatable remainder goes to a "shared/unallocated" bucket with a target to reduce under 5%.
- **AWS Cost Categories** to map accounts/tags to business units and to create allocation rules (split shared costs proportionally).
- **Kubernetes**: EKS split cost allocation data in CUR (enables pod-level cost by namespace/label; verify current availability) or tools like OpenCost/Kubecost.
- **CUR 2.0 / Data Exports** to S3, queried in Athena (or QuickSight/Grafana dashboards). Cost Explorer for quick investigation.

**Phase 2 (weeks 3-6): Guardrails and accountability.**
- **AWS Budgets** per account/team/service with alerts at 50/80/100% forecasted and actual; action-based budgets to apply SCP/IAM deny on dev accounts when exceeded (careful in prod).
- **Cost Anomaly Detection** monitors (by service, linked account, cost category) with SNS/Slack alerts and thresholds (e.g., > $500 and > 20%).
- Weekly cost review with engineering leads using a team scorecard (spend, unit cost trend, waste identified/realized).
- Showback first (visibility), chargeback later (finance policy) once data quality is trusted.

**Phase 3 (weeks 6-12): Optimization with unit economics.**
- **Unit metrics:** cost per order = (tagged cost for checkout services + attributable share of shared platform) / orders completed. Combine CUR cost with business metrics from the data warehouse/CloudWatch. Track trend, not just absolute.
- **Top levers (typical ordering, validate with your data):**
  1. Idle/over-provisioned compute: Compute Optimizer, Graviton migration, right-size, schedule non-prod off-hours, Karpenter consolidation.
  2. Commitments: Compute Savings Plans for stable baseline (cover roughly 60-80% of steady usage, not peak), RDS/ElastiCache/OpenSearch Reserved options; avoid over-commit.
  3. Data transfer: cross-AZ traffic (chatty microservices, Kafka consumers, ALB cross-zone), NAT gateway processing ($/GB), S3-to-internet egress, replicate less; use VPC endpoints (gateway endpoints for S3/DynamoDB are free), PrivateLink where cheaper, topology-aware routing in Kubernetes.
  4. Storage: S3 lifecycle and Intelligent-Tiering, delete orphaned EBS volumes/snapshots, gp2 to gp3, incomplete multipart uploads cleanup.
  5. Observability/log costs (Q46): retention, sampling, cardinality.
  6. Architectural: Spot for fault-tolerant workloads, serverless where utilization is low, caching to cut DB size.
- **Incentives:** share savings with teams, include cost in architecture review (ADR template), include cost impact in PR for infra changes (Infracost in CI).

### 4. Alternatives table

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Native AWS (Cost Explorer, CUR, Budgets, Anomaly Detection, Cost Categories) | No extra vendor, granular, free tooling (CUR storage and Athena cost aside) | Build dashboards yourself, limited multi-cloud | AWS-only, engineering capacity available |
| Third-party FinOps platforms (Vantage, CloudHealth, Apptio Cloudability, Datadog Cloud Cost) | Fast dashboards, multi-cloud, recommendations, K8s allocation | Cost (often % of spend), data sharing, still needs tagging discipline | Multi-cloud, limited internal data eng capacity |
| OpenCost/Kubecost for K8s | Pod/namespace allocation, idle cost visibility | Another system to run, accuracy depends on config | Heavy shared-cluster usage |
| Account-per-team allocation | Clean, no tag dependency | Account sprawl management, shared services need splitting | Foundation of allocation |
| Tag-only allocation | Flexible | Tag drift, non-taggable resources, delay | Supplement, never the sole mechanism |
| Chargeback (billing teams) | Strong accountability | Politics, needs trusted data, may discourage shared investment | Mature orgs after showback success |

### 5. Decision and trade-offs
**Decision:** account-per-workload structure plus enforced minimal tag taxonomy, CUR 2.0 in Athena with a weekly dashboard, Budgets and Anomaly Detection per team, EKS split cost allocation (or OpenCost), unit economics for the top 5 services, Infracost in CI, and commitments (Compute Savings Plans) sized at the stable baseline after rightsizing.

Trade-offs:
- Tag enforcement can block deployments if too strict; start with detect-and-report, then enforce on the top resource types.
- Commitments reduce flexibility; commit only after rightsizing and use 1-year no-upfront or partial-upfront to start; laddering purchases reduces risk.
- Showback transparency can create friction; frame as engineering efficiency with unit cost targets, not blame.
- Optimizing cost vs reliability: do not remove redundancy (multi-AZ, backups) blindly; agree on explicit cost-of-reliability tiers.

### 6. Code
Athena query on CUR: spend by team tag, last 30 days, with untagged share (column names depend on CUR version and tag activation; CUR 2.0 stores tags in a `resource_tags` map, legacy CUR uses `resource_tags_user_owner` columns; adjust accordingly):
```sql
-- Legacy CUR table example
SELECT
  COALESCE(NULLIF(resource_tags_user_owner, ''), 'UNALLOCATED') AS team,
  line_item_product_code AS service,
  ROUND(SUM(line_item_unblended_cost), 2) AS cost_usd
FROM cur_db.cur_table
WHERE line_item_usage_start_date >= date_add('day', -30, current_date)
  AND line_item_line_item_type IN ('Usage', 'DiscountedUsage', 'SavingsPlanCoveredUsage')
GROUP BY 1, 2
ORDER BY cost_usd DESC
LIMIT 50;
```
Top data transfer cost drivers:
```sql
SELECT line_item_usage_account_id, line_item_usage_type, product_from_location, product_to_location,
       ROUND(SUM(line_item_unblended_cost), 2) AS cost_usd,
       ROUND(SUM(line_item_usage_amount), 0) AS gb
FROM cur_db.cur_table
WHERE line_item_usage_type LIKE '%DataTransfer%' OR line_item_usage_type LIKE '%NatGateway-Bytes%'
  AND line_item_usage_start_date >= date_add('day', -30, current_date)
GROUP BY 1, 2, 3, 4
ORDER BY cost_usd DESC
LIMIT 30;
```

Unit economics job (cost per 1,000 orders), Python with Cost Explorer (note: each Cost Explorer API request carries a charge, historically about $0.01 per paginated request; verify current pricing; prefer CUR/Athena for scheduled jobs):
```python
import boto3, datetime as dt

ce = boto3.client("ce", region_name="us-east-1")
end = dt.date.today()
start = end - dt.timedelta(days=30)

resp = ce.get_cost_and_usage(
    TimePeriod={"Start": start.isoformat(), "End": end.isoformat()},
    Granularity="MONTHLY",
    Metrics=["UnblendedCost"],
    Filter={"Tags": {"Key": "service", "Values": ["checkout", "orders", "payments"]}},
)
cost = float(resp["ResultsByTime"][0]["Total"]["UnblendedCost"]["Amount"])

orders = get_completed_orders(start, end)   # from warehouse/metrics store
shared_share = 0.22                          # agreed allocation of shared platform cost
shared_cost = get_shared_platform_cost(start, end)  # from Cost Category "shared"
total = cost + shared_cost * shared_share

print(f"orders={orders:,}  cost=${total:,.0f}  cost_per_1k_orders=${total / orders * 1000:,.2f}")
```
(`get_completed_orders` and `get_shared_platform_cost` are your own data-access functions.)

Find common waste (unattached EBS, old snapshots, idle load balancers):
```python
import boto3, datetime as dt

ec2 = boto3.client("ec2")
cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=30)

vols = ec2.describe_volumes(Filters=[{"Name": "status", "Values": ["available"]}])["Volumes"]
for v in vols:
    if v["CreateTime"] < cutoff:
        print("UNATTACHED", v["VolumeId"], v["Size"], "GB", {t["Key"]: t["Value"] for t in v.get("Tags", [])}.get("owner", "none"))

for page in ec2.get_paginator("describe_snapshots").paginate(OwnerIds=["self"]):
    for s in page["Snapshots"]:
        if s["StartTime"] < cutoff - dt.timedelta(days=150):
            print("OLD SNAPSHOT", s["SnapshotId"], s["VolumeSize"], "GB")
```

### 7. Infrastructure as Code
Provider-level default tags, budgets, anomaly detection, and tag policy:
```hcl
provider "aws" {
  region = "us-east-1"
  default_tags {
    tags = {
      owner       = var.team
      service     = var.service
      env         = var.env
      cost-center = var.cost_center
      managed-by  = "terraform"
    }
  }
}

resource "aws_budgets_budget" "team_monthly" {
  name         = "team-${var.team}-monthly"
  budget_type  = "COST"
  limit_amount = "25000"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = ["user:owner$${var.team}"]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_sns_topic_arns  = [aws_sns_topic.finops.arn]
  }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_sns_topic_arns  = [aws_sns_topic.finops.arn]
  }
}

resource "aws_ce_anomaly_monitor" "by_service" {
  name              = "service-anomalies"
  monitor_type      = "DIMENSIONAL"
  monitor_dimension = "SERVICE"
}

resource "aws_ce_anomaly_subscription" "alerts" {
  name             = "finops-alerts"
  frequency        = "IMMEDIATE"
  monitor_arn_list = [aws_ce_anomaly_monitor.by_service.arn]

  subscriber {
    type    = "SNS"
    address = aws_sns_topic.finops.arn
  }

  threshold_expression {
    and {
      dimension {
        key           = "ANOMALY_TOTAL_IMPACT_ABSOLUTE"
        match_options = ["GREATER_THAN_OR_EQUAL"]
        values        = ["500"]
      }
    }
    and {
      dimension {
        key           = "ANOMALY_TOTAL_IMPACT_PERCENTAGE"
        match_options = ["GREATER_THAN_OR_EQUAL"]
        values        = ["20"]
      }
    }
  }
}
```
Verify the `cost_filter` tag value syntax (`user:owner$value`) and IMMEDIATE frequency requirements (SNS subscribers) against current provider docs; the `$$` above escapes the dollar sign inside Terraform string interpolation.

Tag policy at the org level, and a tag-required SCP for a few expensive services:
```hcl
resource "aws_organizations_policy" "tag_policy" {
  name = "standard-tags"
  type = "TAG_POLICY"
  content = jsonencode({
    tags = {
      owner = {
        tag_key = { "@@assign" = "owner" }
        enforced_for = { "@@assign" = ["ec2:instance", "rds:db", "s3:bucket"] }
      }
      env = {
        tag_key    = { "@@assign" = "env" }
        tag_value  = { "@@assign" = ["dev", "staging", "prod"] }
      }
    }
  })
}

data "aws_iam_policy_document" "require_owner_tag" {
  statement {
    sid       = "RequireOwnerTagOnCreate"
    effect    = "Deny"
    actions   = ["ec2:RunInstances", "rds:CreateDBInstance", "rds:CreateDBCluster"]
    resources = ["*"]
    condition {
      test     = "Null"
      variable = "aws:RequestTag/owner"
      values   = ["true"]
    }
  }
}
```
Tag-on-create enforcement via SCP works only for APIs that support request tags and when the tag is supplied at creation; test per service. Terraform `default_tags` satisfies it automatically for Terraform-created resources.

CUR/Data Exports delivery to S3:
```hcl
resource "aws_bcmdata_export" "cur2" {
  export {
    name = "cur2-daily"
    data_query {
      query_statement = "SELECT * FROM COST_AND_USAGE_REPORT"
      table_configurations = {
        COST_AND_USAGE_REPORT = {
          TIME_GRANULARITY                      = "DAILY"
          INCLUDE_RESOURCES                     = "TRUE"
          INCLUDE_SPLIT_COST_ALLOCATION_DATA    = "TRUE"
          INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY = "FALSE"
        }
      }
    }
    destination_configurations {
      s3_destination {
        s3_bucket = aws_s3_bucket.cur.bucket
        s3_prefix = "cur2"
        s3_region = "us-east-1"
        s3_output_configurations {
          overwrite   = "OVERWRITE_REPORT"
          format      = "PARQUET"
          compression = "PARQUET"
          output_type = "CUSTOM"
        }
      }
    }
    refresh_cadence { frequency = "SYNCHRONOUS" }
  }
}
```
Data Exports resources are newer in the provider (`aws_bcmdata_export`); check availability and argument names for your provider version, and note the Billing/CUR APIs are served from us-east-1.

### 8. Pitfalls and follow-ups
- **Pitfall:** cost allocation tags are not retroactive and take time to activate; plan lead time and use account/CUR resource ID mapping to backfill.
- **Pitfall:** blended vs unblended vs amortized cost: use amortized cost (spreads upfront Savings Plans/RI fees) for team accountability; understand which view each report uses.
- **Pitfall:** buying Savings Plans before rightsizing locks in waste; rightsize first.
- **Pitfall:** only chasing compute; in practice data transfer, NAT, logs, and idle databases often dominate surprises.
- **Pitfall:** Spot or aggressive consolidation hurting reliability; define SLO-aware cost targets.
- **Follow-up:** "How do you allocate shared costs (NAT, EKS control plane, observability)?" Proportional drivers (requests, CPU hours, bytes, namespace usage), agreed in advance through Cost Categories split charges; revisit quarterly.
- **Follow-up:** "How do you decide Savings Plan coverage?" Analyze minimum hourly usage over 3-6 months; cover the stable baseline (e.g., 60-80%), use Compute SPs for flexibility, keep a ladder of purchases; monitor utilization >95% and coverage.
- **Follow-up:** "How do you prevent regressions?" Infracost on PRs, budgets/anomaly alerts, unit-cost SLOs, monthly review, and cost owner on every service in the service catalog.
- **Follow-up:** "What if cost per order rises while total spend falls?" Investigate volume drop vs fixed costs; unit cost is the right lens, but also check whether the denominator is accurate.
