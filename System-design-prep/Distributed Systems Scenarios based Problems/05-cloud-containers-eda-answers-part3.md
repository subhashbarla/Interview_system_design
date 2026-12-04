# 05 — Answers, Part 3: Cloud, Containers & Event-Driven Architecture (C21–C30)

Staff-level reference answers for `05-cloud-containers-eda-questions.md`. Question IDs and follow-up numbers match the question sheet.

Version note: Kubernetes feature maturity quoted here was checked against the feature-gate pages on kubernetes.io in late 2026 (current release line 1.37). Where a default or maturity level changed between versions, the text says so. Check your own cluster's version before quoting a number in an interview or a runbook.

---

## C21 — "It worked yesterday": the same tag, a different image

### The 60-second answer

A tag is a mutable pointer in the registry; only a digest identifies content. `kubectl rollout undo` restored the old pod template, and that template contains the string `myapp:1.4`, not the bytes that ran last week, so the kubelet pulled whatever `1.4` points to today. The fix is to build once, record the digest, deploy by digest (`myapp@sha256:...`), and make tags immutable in the registry so the pointer cannot move even when a human uses it. The `exec format error` is an architecture problem: the image is a single-platform amd64 manifest and the ARM kernel cannot execute its binaries, so I build a multi-architecture image index and, until every image is multi-arch, constrain scheduling by `kubernetes.io/arch`. The rate-limit failure is a supply problem: production nodes were pulling from a public registry at run time, anonymously, from a few shared NAT addresses. Every external image should be mirrored into our own registry (pull-through cache or explicit copy), admission policy should reject anything else, and the registry is then a tier-0 dependency with replication, private endpoints and a tested failure plan.

### Mechanism from first principles

**What a reference resolves to.** An OCI (Open Container Initiative) registry stores blobs addressed by the SHA-256 of their content, and manifests that list blobs. A tag is a row in a table: name to manifest digest.

```
myapp:1.4  --(mutable pointer, changed by any push)-->  sha256:9f2c...   (image index / manifest list)
                                                          |- linux/amd64 -> sha256:a1b4...  (image manifest)
                                                          |                   |- config  sha256:77e0...
                                                          |                   |- layer   sha256:c3d1...  (base OS)
                                                          |                   |- layer   sha256:5be9...  (JRE)
                                                          |                   `- layer   sha256:e02a...  (app)
                                                          `- linux/arm64 -> sha256:d87f...  (image manifest)
myapp@sha256:9f2c...  --(content address, cannot change)--^
```

A digest is the hash of the manifest bytes. Change one layer and the manifest changes, so the digest changes. That is why a digest reference is a guarantee and a tag is a promise.

**Why the rollback ran different code.** Three things combined:

1. CI pushed `myapp:1.4` twice (a rebuild, a hotfix that reused the version, or a release branch rebuilt after a base-image update). The second push moved the pointer. The old manifest still exists in the registry, untagged.
2. A Deployment's revision history stores pod templates. `kubectl rollout undo` copies the previous template back. The template says `image: myapp:1.4`. Nothing in Kubernetes records the digest that tag resolved to last week, other than `status.containerStatuses[].imageID` on pods that no longer exist.
3. `imagePullPolicy` defaults to `IfNotPresent` for any tag other than `:latest` (and to `Always` for `:latest` or no tag). So a node that still has last week's `1.4` in its local store runs the old code, and a node that does not, or was replaced by the autoscaler, pulls the new one. The same ReplicaSet can run two different builds at once, which is the worst version of this bug because it looks intermittent.

**Why `exec format error`.** The kubelet asks the container runtime to pull; the runtime sends its platform (`linux/arm64`) and, if the tag points to an image index, picks the matching manifest. If the tag points directly to a single amd64 image manifest, there is nothing to select and the runtime pulls it anyway. The pull succeeds. `execve()` on the entrypoint then fails with `ENOEXEC` because the ELF header says x86-64 and the CPU is AArch64. The container exits immediately and the pod goes to `CrashLoopBackOff`. The scheduler did not prevent it because nothing in the pod spec said "amd64 only".

**Why the rate limit bit during an incident.** Docker Hub limits pulls per source for unauthenticated and free accounts: at the time of writing 100 pulls per 6 hours per IPv4 address (or IPv6 /64) for anonymous clients and 200 per 6 hours for an authenticated personal account; paid plans are not limited this way (verify current numbers, they have changed several times). Private subnets leave through NAT gateways, so the whole cluster shares one to three public addresses. Arithmetic: an incident scale-out that adds 40 nodes, each pulling 3 public images (a base-derived sidecar, a log shipper, a utility image), is 120 manifest requests from one address. That exceeds the budget of 100 by itself, before counting the normal churn of the previous six hours. Incidents are exactly when pull volume is highest: new nodes have empty caches.

### Diagnosis

1. **Prove the tag moved.** Compare what ran with what the tag points to now.

```bash
# What is actually running, per node (imageID is the resolved digest)
kubectl get pods -l app=myapp -o jsonpath='{range .items[*]}{.spec.nodeName}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}' | sort -k2

# What the tag points to now, and when it was pushed
aws ecr describe-images --repository-name myapp --image-ids imageTag=1.4 \
  --query 'imageDetails[].[imageDigest,imagePushedAt,imageTags]' --output text

# Untagged manifests are the previous targets of moved tags
aws ecr describe-images --repository-name myapp --filter tagStatus=UNTAGGED \
  --query 'sort_by(imageDetails,&imagePushedAt)[].[imagePushedAt,imageDigest]' --output text
```

Two different digests in the first command for one ReplicaSet confirms the mixed-fleet case. CloudTrail `PutImage` events on the repository show who pushed and when.

2. **Prove the architecture mismatch.**

```bash
kubectl logs myapp-7d9c-xk2lp --previous        # exec /usr/bin/java: exec format error
kubectl get nodes -L kubernetes.io/arch,node.kubernetes.io/instance-type
docker buildx imagetools inspect 123456789012.dkr.ecr.eu-west-1.amazonaws.com/myapp:1.4
```

A healthy multi-arch image prints `MediaType: application/vnd.oci.image.index.v1+json` and one `Platform:` line per architecture. A single-arch image prints an image manifest media type and no platform list.

3. **Prove the rate limit.** Pod events show `Failed to pull image ... 429 Too Many Requests ... toomanyrequests: You have reached your pull rate limit`. Docker documents a way to read the remaining budget from the egress address without consuming a pull:

```bash
TOKEN=$(curl -s "https://auth.docker.io/token?service=registry.docker.io&scope=repository:ratelimitpreview/test:pull" | jq -r .token)
curl -sI -H "Authorization: Bearer $TOKEN" https://registry-1.docker.io/v2/ratelimitpreview/test/manifests/latest | grep -i ratelimit
# ratelimit-limit: 100;w=21600
# ratelimit-remaining: 0;w=21600
```

4. **Inventory the exposure.** List every image in the cluster that is not from the internal registry or is not pinned by digest:

```bash
kubectl get pods -A -o jsonpath='{range .items[*]}{range .spec.containers[*]}{.image}{"\n"}{end}{end}' \
  | sort | uniq -c | sort -rn | grep -v -E '^ *[0-9]+ 123456789012\.dkr\.ecr\.[a-z0-9-]+\.amazonaws\.com/.+@sha256:'
```

### Fix

**Immediate.**

- Rollback: find the digest that really ran last week (the untagged manifest pushed on the old date, or `imageID` from a pod that still has the old build) and set it explicitly: `kubectl set image deployment/myapp app=123456789012.dkr.ecr.eu-west-1.amazonaws.com/myapp@sha256:<old>`.
- ARM: add `nodeSelector: {kubernetes.io/arch: amd64}` to workloads whose images are single-arch, or taint the ARM pool (`arch=arm64:NoSchedule`) so only workloads that opt in land there.
- Rate limit: authenticate pulls with a paid account through `imagePullSecrets` as a stop-gap, or switch the reference to a mirror that already has the image.

**Durable.**

1. Build once per commit, tag with the commit SHA, capture the digest, and promote that digest through environments. Never rebuild for production.

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  --tag "$REPO/myapp:$GIT_SHA" --provenance=true --sbom=true \
  --metadata-file build-meta.json --push .
DIGEST=$(jq -r '."containerimage.digest"' build-meta.json)
( cd deploy/overlays/prod && kustomize edit set image "myapp=$REPO/myapp@$DIGEST" )   # commit this
```

2. Make tags immutable in the registry, so a human-readable tag is also trustworthy:

```bash
aws ecr put-image-tag-mutability --repository-name myapp --image-tag-mutability IMMUTABLE
```

3. Pin base images by digest and let a bot (Renovate, Dependabot) raise the pull request that moves the pin:

```dockerfile
FROM 123456789012.dkr.ecr.eu-west-1.amazonaws.com/docker-hub/library/eclipse-temurin:21-jre@sha256:<digest>
```

4. Remove public registries from the run-time path with pull-through cache rules (Docker Hub as an upstream needs credentials stored in Secrets Manager under the `ecr-pullthroughcache/` prefix):

```bash
aws ecr create-pull-through-cache-rule --ecr-repository-prefix docker-hub \
  --upstream-registry-url registry-1.docker.io \
  --credential-arn arn:aws:secretsmanager:eu-west-1:123456789012:secret:ecr-pullthroughcache/docker-hub
```

5. Enforce both rules at admission. `ValidatingAdmissionPolicy` is built in (stable since Kubernetes 1.30):

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: internal-registry-by-digest
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - apiGroups: [""]
      apiVersions: ["v1"]
      operations: ["CREATE", "UPDATE"]
      resources: ["pods"]
  validations:
  - expression: >-
      object.spec.containers.all(c,
        c.image.startsWith('123456789012.dkr.ecr.eu-west-1.amazonaws.com/') && c.image.contains('@sha256:'))
      && (!has(object.spec.initContainers) || object.spec.initContainers.all(c,
        c.image.startsWith('123456789012.dkr.ecr.eu-west-1.amazonaws.com/') && c.image.contains('@sha256:')))
    message: "Images must come from the internal registry and be referenced by digest."
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: internal-registry-by-digest
spec:
  policyName: internal-registry-by-digest
  validationActions: ["Deny"]
  matchResources:
    namespaceSelector:
      matchExpressions:
      - {key: kubernetes.io/metadata.name, operator: NotIn, values: ["kube-system"]}
```

Roll it out with `validationActions: ["Warn", "Audit"]` first, fix what it reports, then switch to `Deny`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Deploy by digest | Exact reproducibility; rollback is the same bytes; no mixed fleets | Manifests are unreadable without tooling; the pipeline must write the digest back | Always for production |
| Immutable tags only (`myapp:1.4.0-3f9a2c1`) | Readable; cheap to adopt | Guarantee depends on a registry setting, per repository; cross-registry copies can still differ | Minimum bar; a step on the way to digests |
| Tag plus digest (`myapp:1.4@sha256:...`) | Readable and exact (the digest wins, the tag is a comment) | The tag part can lie and nobody notices | Good default for human-reviewed manifests |
| `imagePullPolicy: Always` with mutable tags | Every new pod gets the current pointer | Still not reproducible; every pod start needs the registry; rollback is still wrong | Development namespaces only |
| Pull-through cache | Zero effort per image; first pull populates | First pull still needs the upstream; cache contents are whatever upstream served | Broad coverage for third-party images |
| Explicit copy and scan (`crane copy`, `skopeo copy`) | Full control, scanning and signing before admission | A pipeline to maintain; lag behind upstream | Base images and anything in the critical path |

### How the fix itself can fail

- **Garbage collection deletes the rollback target.** If you deploy by digest and a lifecycle rule expires untagged images, a digest whose tag was removed is "untagged" and will be deleted while still referenced by a Deployment revision. Guardrail: keep an immutable tag on every released digest and expire by tag pattern and age, never "all untagged after N days" on release repositories.
- **Immutable tags break pipelines that re-push.** Retried CI jobs fail on the second push with `ImageTagAlreadyExistsException`. That is the setting working. Make the push step idempotent (skip if the tag exists with the same digest).
- **Pull-through cache hides upstream outages until a new image is needed.** A cached image keeps working; an uncached one fails at the worst moment. Guardrail: pre-warm the cache in CI for every image a manifest references.
- **Admission policy blocks an emergency fix.** Provide a documented break-glass namespace label with audit and alerting, not a habit of disabling the policy.
- **Index digest versus platform digest.** `imageID` may show the index digest or the platform manifest digest depending on runtime and version. Compare like with like, or your "drift detector" raises false alarms.
- **Multi-arch built under emulation is slow and occasionally wrong.** QEMU builds can take several times longer and hide architecture-specific bugs. Prefer cross-compilation or native runners per architecture, then join the results with `docker buildx imagetools create`.

### Follow-ups

**1.** Deployments should reference digests. A tag answers "which release is this meant to be"; a digest answers "which bytes". Only the second is safe for rollback, audit and incident forensics. In practice I keep both: CI tags the image with the commit SHA and a release version, the tags are immutable, and the manifest committed to the deployment repository carries the digest. The digest that goes to production is the same one that passed tests in staging; nothing is rebuilt between environments. Signature verification (C20) also binds to digests, so deploying by digest is a prerequisite for provenance checks to mean anything.

**2.** A multi-architecture image is an image index (Docker calls it a manifest list): a small JSON document listing one image manifest per platform (`os`, `architecture`, optional `variant`). The client resolves the tag to the index, selects the entry for its own platform and then pulls that manifest's layers. `docker buildx build --platform linux/amd64,linux/arm64 --push` builds each platform and pushes the index in one step. The Dockerfile must itself be architecture-neutral: base images must be multi-arch, downloaded binaries must use `TARGETARCH`, and compiled native dependencies must exist for both. For JVM services the application layers are identical across architectures; only the JRE and native libraries differ. Until every image is multi-arch, scheduling must carry the constraint (node selector or taint), because the scheduler does not inspect image manifests.

**3.** A build is non-reproducible when its inputs are not fixed: floating base tags (`FROM eclipse-temurin:21-jre`), `apt-get update && apt-get install` without versions, dependency ranges, `SNAPSHOT` or `latest` dependencies, downloads from URLs without checksums, build arguments from the environment, and the build host's architecture. Even with fixed inputs, outputs differ bit for bit because of timestamps in file metadata and archives and non-deterministic file ordering; BuildKit honours `SOURCE_DATE_EPOCH` to normalise timestamps, and build tools have reproducible-archive settings. I separate two goals. Bit-for-bit reproducibility is valuable for supply-chain verification and worth pursuing for base images. What operations needs is weaker and non-negotiable: build once, reference by digest, never rebuild to deploy or to roll back.

**4.** Every image that a node may pull must come from a registry we control. Mechanisms: pull-through cache rules for upstream registries; explicit mirroring for base images; container-runtime registry mirrors on nodes (containerd `hosts.toml` under `/etc/containerd/certs.d/<registry>/`) as a safety net for references that slipped through; and admission policy that rejects external references. Include the images people forget: DaemonSets, cluster add-ons, Helm chart defaults, init containers, the pause image, CI job images. Then test it: block egress to public registries from a staging cluster and scale it from zero.

**5.** The registry is needed whenever a node does not have an image: scale-out, node replacement, spot interruption, a new deploy. Running pods survive a registry outage; recovery and scaling do not, so it is tier 0. Plan: use the managed regional registry with cross-region replication and a documented way to repoint (the registry hostname contains the region, so manifests need an overlay or a mirror configuration per region); reach it through private endpoints (for ECR: the `ecr.api` and `ecr.dkr` interface endpoints plus the S3 gateway endpoint for layers) so a NAT problem does not block pulls; keep node image caches warm by pre-pulling critical images with a DaemonSet or baking them into the node image; keep the kubelet's image garbage collection from evicting them by sizing node disks; and alarm on pull errors and pull duration. Finally, rehearse: deny the registry endpoint in a game day and observe what cannot start.

### What a weak answer misses

- That `kubectl rollout undo` restores a template, not an image, so mutable tags break rollback specifically.
- The mixed-fleet effect of `IfNotPresent` with a moved tag: two builds in one ReplicaSet.
- That a wrong-architecture image pulls successfully and fails only at `exec`, and that the scheduler knows nothing about image platforms.
- The NAT address-sharing arithmetic behind registry rate limits, and that incidents are the peak of pull demand.
- Lifecycle policies deleting untagged digests that deployments still reference.

Related: C18 (image size and pull time), C20 (signing and provenance), C25 (rollback speed), C27 and C28 (image pulls in scale-out time), C15 (NAT and endpoints). Existing sheet: `System-design-prep/Interviews/13-solution-container-registry.md`.

---

## C22 — Pods are Pending while the cluster is 40% used

### The 60-second answer

The scheduler never looks at usage. It places a pod on a node only if the pod's resource **requests** fit into that node's allocatable capacity minus the requests of pods already there, and only if every hard constraint (affinity, taints, topology spread, volume topology) is satisfied on that same node. "40% used" and "full" are both true: usage is 40%, requests are probably above 90%, and what is free is scattered in pieces smaller than one pod. The three event messages are three separate populations of pending pods: over-requested CPU, a required anti-affinity rule that allows one replica per node, and zonal volumes pinned to a zone where there is no room. The node autoscaler added nodes that did not help because it simulates scheduling against a template of each node group, and the template did not match the constraints (wrong zone, wrong labels). I fix each cause: right-size requests continuously, replace required anti-affinity with topology spread, bind volumes after scheduling, and shape node groups (or use a provisioner that reads pod constraints) so that a new node is one the pending pods can use.

### Mechanism from first principles

**The scheduling cycle.** For each pod in the queue (ordered by priority, then age) the scheduler runs:

```
Pending pod
   |
   v
 Filter   : remove every node where the pod cannot run
            NodeResourcesFit   sum(requests on node) + pod.requests <= node.allocatable ?
            NodeAffinity / nodeSelector, TaintToleration
            InterPodAffinity   required (anti-)affinity terms
            PodTopologySpread  constraints with whenUnsatisfiable: DoNotSchedule
            VolumeBinding / VolumeZone   can the pod's volumes be used from this node?
   |
   v   feasible nodes (possibly none -> PostFilter: try preemption -> else Unschedulable)
 Score    : rank feasible nodes (least/most allocated, preferred affinity, spread with
            ScheduleAnyway, image locality, ...) and pick the highest
   |
   v
 Bind     : write spec.nodeName; the kubelet on that node starts the pod
```

Filtering is a logical AND on one node. A cluster can have free CPU on nodes in zone B and a free anti-affinity slot on a node in zone A and still have nowhere to put the pod.

**Requests, not usage: the arithmetic.** Take 40 nodes of 16 vCPU. Allocatable after system reservations is about 15.6 vCPU per node, 624 in total.

| Quantity | Value | Share of allocatable |
|---|---|---|
| Sum of CPU requests of running pods | 562 vCPU | 90% |
| Actual CPU usage (the dashboard) | 250 vCPU | 40% |
| Unrequested CPU | 62 vCPU | 10% |
| Average unrequested CPU per node | 1.55 vCPU | |
| Request of one new pod | 2 vCPU | |

There are 62 vCPU "free" and not one node with 2 vCPU free. The scheduler reports `Insufficient cpu` on every node. The 60% gap between requests and usage is capacity that has been paid for and reserved by pods that do not use it.

**Reading the event.** The message is a histogram of filter failures for one pod over all nodes:

```
0/40 nodes are available: 22 Insufficient cpu, 10 node(s) didn't match pod anti-affinity rules,
8 node(s) had volume node affinity conflict. preemption: 0/40 nodes are available: ...
```

Filtering normally stops at the first plugin that rejects a node, so the counts add up to roughly the node count (one node can report two insufficient resources). The counts say which constraint to relax and by how much.

**Required anti-affinity.** `requiredDuringSchedulingIgnoredDuringExecution` with `topologyKey: kubernetes.io/hostname` against the workload's own label means "at most one replica per node". Scaling that Deployment to 100 replicas on 40 nodes leaves exactly 60 pods Pending, no matter how empty the nodes are. With a zone topology key the ceiling is one replica per zone.

**Volume node affinity conflict.** A block volume (for example EBS) exists in one availability zone. Its PersistentVolume (PV) carries `nodeAffinity` for that zone, so a pod using it can run only on nodes in that zone. If the StorageClass uses `volumeBindingMode: Immediate`, the volume is created when the claim is created, in a zone chosen without knowledge of where the pod can run. If that zone's nodes are full, the pod is unschedulable even though other zones have room.

**Why the new nodes did not help.** Cluster Autoscaler does not ask "is the cluster busy". For each node group it builds a template node (from an existing node or from the group's launch configuration and tags) and simulates whether pending pods would pass the filters on it. It goes wrong when the template is not what actually arrives:

- A node group spans three zones. The autoscaler raises the desired count; the cloud's group decides the zone. The pod needs zone A; the node arrives in zone C.
- Labels or taints that pods select on are applied at boot but not declared to the autoscaler (for scale-from-zero on AWS these come from `k8s.io/cluster-autoscaler/node-template/label/...` and `.../taint/...` tags), so the simulation and reality differ.
- DaemonSet overhead on a new node leaves less room than the template suggests, so a pod that fits "an empty node" does not fit a real one.
- For the `Insufficient cpu` population new nodes do help; they were simply the wrong answer to the other two.

### Diagnosis

1. Group pending pods by reason before fixing anything.

```bash
kubectl get pods -A --field-selector=status.phase=Pending -o wide
kubectl get events -A --field-selector reason=FailedScheduling --sort-by=.lastTimestamp | tail -40
kubectl describe pod checkout-6c8f7-abcde | sed -n '/Events:/,$p'
```

2. Compare requests with allocatable and with usage.

```bash
kubectl describe node ip-10-0-12-34.eu-west-1.compute.internal | sed -n '/Allocated resources/,/Events/p'
#  Resource   Requests       Limits
#  cpu        14650m (93%)   21 (134%)
#  memory     41Gi (68%)     58Gi (96%)
```

```promql
# Cluster request ratio (expect about 0.9 here)
sum(kube_pod_container_resource_requests{resource="cpu"})
  / sum(kube_node_status_allocatable{resource="cpu"})

# Cluster usage ratio (the 40% on the dashboard)
sum(rate(container_cpu_usage_seconds_total{container!=""}[5m]))
  / sum(kube_node_status_allocatable{resource="cpu"})

# Worst offenders: requested but unused cores per workload
sum by (namespace, pod) (kube_pod_container_resource_requests{resource="cpu"})
  - sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{container!=""}[1h]))
```

3. Anti-affinity: `kubectl get deploy checkout -o jsonpath='{.spec.template.spec.affinity}'`, then compare replicas with the number of eligible nodes (or zones).

4. Volume: find the zone the volume is locked to and the free capacity there.

```bash
kubectl get pvc data-reports-0 -o jsonpath='{.spec.volumeName}{"\n"}'
kubectl get pv pvc-3b1f... -o jsonpath='{.spec.nodeAffinity.required.nodeSelectorTerms}{"\n"}'
kubectl get storageclass -o custom-columns=NAME:.metadata.name,BINDING:.volumeBindingMode
kubectl get nodes -L topology.kubernetes.io/zone
```

5. Autoscaler: read its own reasoning.

```bash
kubectl get events -A --field-selector reason=NotTriggerScaleUp | tail
#  pod didn't trigger scale-up: 2 node(s) had volume node affinity conflict, 1 max node group size reached
kubectl -n kube-system get configmap cluster-autoscaler-status -o yaml
kubectl -n kube-system logs deploy/cluster-autoscaler | grep -E "scale-up|unschedulable|Pod .* can't be scheduled"
```

### Fix

**Immediate.** For the CPU population, lower the most inflated requests on a few large workloads (the query above ranks them) or temporarily add nodes. For anti-affinity, change `required` to `preferred` on the blocked Deployment. For the volume, add capacity in the volume's zone specifically (scale the zone-A node group), not "the cluster".

**Durable.**

Spread without hard one-per-node limits. Hard at the zone level, soft at the node level:

```yaml
spec:
  template:
    spec:
      topologySpreadConstraints:
      - maxSkew: 1
        topologyKey: topology.kubernetes.io/zone
        whenUnsatisfiable: DoNotSchedule        # zones stay balanced within 1
        labelSelector: {matchLabels: {app: checkout}}
        matchLabelKeys: ["pod-template-hash"]   # count each ReplicaSet separately during rollouts
      - maxSkew: 2
        topologyKey: kubernetes.io/hostname
        whenUnsatisfiable: ScheduleAnyway       # prefer different nodes, never block
        labelSelector: {matchLabels: {app: checkout}}
```

Bind volumes after the scheduler has chosen a node:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: gp3-wffc
provisioner: ebs.csi.aws.com
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
parameters:
  type: gp3
```

Make node groups match constraints. With Cluster Autoscaler: one node group per zone for anything with zonal volumes, `--balance-similar-node-groups=true` so stateless load still spreads, and node-template tags for every label and taint that pods select on. With Karpenter the problem mostly disappears, because it computes the node from the pending pods' own requirements (zone from the volume, architecture, instance size) and creates a NodeClaim that fits.

Right-size requests as a process. Run the Vertical Pod Autoscaler (VPA) in recommendation mode and feed the numbers back through pull requests:

```yaml
apiVersion: autoscaling.k8s.io/v1
kind: VerticalPodAutoscaler
metadata:
  name: checkout
spec:
  targetRef: {apiVersion: apps/v1, kind: Deployment, name: checkout}
  updatePolicy:
    updateMode: "Off"          # recommend only; humans or a bot apply
```

`kubectl describe vpa checkout` then shows `Lower Bound`, `Target` and `Upper Bound` per container.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Required pod anti-affinity per node | Guaranteed one replica per node | Replica count capped by node count; blocks scale-out; expensive for the scheduler at scale | Small fixed sets (3 or 5 quorum members) |
| Topology spread, `DoNotSchedule` on zone | Even zone distribution; survives a zone loss | A full zone blocks scaling in all zones (skew limit) | Services that must tolerate a zone failure |
| Topology spread, `ScheduleAnyway` | Never blocks | Spread is best effort; can clump under pressure | Per-node spreading for most stateless services |
| `WaitForFirstConsumer` | Volume created where the pod can run | Once bound, the pod is still tied to that zone for life | Default for all zonal storage |
| One node group per zone | Autoscaler can add capacity in the needed zone | More groups to manage; needs balancing flag | Stateful workloads with Cluster Autoscaler |
| Karpenter-style provisioning | Nodes derived from pod constraints; flexible instance types | Another controller with its own disruption behaviour (C28) | Heterogeneous or fast-changing workloads |
| Lower requests toward usage | Recovers stranded capacity (here up to 50% of the bill) | Less headroom; more contention if the estimate is wrong (C23, C24) | Always, with percentiles and a safety margin |

### How the fix itself can fail

- **Requests cut too far.** CPU set at average usage means throttling or starvation at peak (C23); memory requests below real usage make pods the first eviction candidates (C24). Use a high percentile over at least a week that includes peak, and never lower memory requests below observed peak working set.
- **`ScheduleAnyway` hides a real imbalance.** All replicas can land in one zone after a zone outage and stay there, since spread constraints apply only at scheduling time. Guardrail: alert on replicas per zone; run the descheduler's topology-spread strategy if you need rebalancing.
- **`DoNotSchedule` with a zone that cannot grow.** If one zone is out of instance capacity, the skew limit blocks new replicas in the healthy zones too. Decide per service whether zone balance or capacity matters more; `minDomains` and `maxSkew` are the knobs.
- **Delayed binding does not rescue existing volumes.** Volumes already created in the wrong zone stay there. Either add nodes in that zone or migrate the data (snapshot and restore into the right zone).
- **VPA in an automatic mode fights the Horizontal Pod Autoscaler** if both act on CPU or memory (C27). Keep it in recommendation mode for horizontally scaled workloads.
- **Preemption surprises.** If the pending pods have a higher priority class, the scheduler evicts lower-priority pods to make room; without priorities assigned deliberately this picks victims you did not intend (C30).

### Follow-ups

**1.** For each resource, the scheduler compares `pod requests + sum of requests of pods already assigned to the node` with the node's **allocatable**, which is capacity minus `kube-reserved`, `system-reserved` and the hard eviction threshold. A pod's effective request is the sum over its containers, or the largest init container if that is higher, plus any pod overhead. Limits and live usage are not inputs. A pod with no requests counts as zero and always "fits", which is why BestEffort pods pile onto busy nodes. The scheduler also checks the pod-count limit of the node and extended resources such as GPUs.

**2.** Node affinity and node selectors restrict which nodes are eligible by node labels. Inter-pod affinity and anti-affinity restrict placement relative to other pods within a topology domain defined by `topologyKey`: "in the same zone as the cache", "not on a node that already has one of me". Each has a `required...` form, which is a filter, and a `preferred...` form, which only influences scoring. Topology spread constraints generalise anti-affinity from "at most one" to "difference between the fullest and emptiest domain at most `maxSkew`", with `DoNotSchedule` as a filter and `ScheduleAnyway` as a score. Spread constraints scale with replica count where required anti-affinity does not, so they are the default tool; required anti-affinity is for small fixed memberships. All of them are evaluated only at scheduling time ("IgnoredDuringExecution"): nothing moves a pod when the cluster changes later.

**3.** The pod references a PersistentVolumeClaim bound to a PV whose `nodeAffinity` names one zone, and no node in that zone passes the other filters. It is caused by early binding (the volume was provisioned before the pod was scheduled) or by a pod being rescheduled after its original zone lost capacity. Avoid it with `volumeBindingMode: WaitForFirstConsumer`, so the scheduler picks a node considering all constraints and the provisioner then creates the volume in that node's zone; with capacity that can grow in each zone independently; and, for data that must survive a zone outage, with replication at the application level rather than hoping to move a zonal disk (C32).

**4.** The autoscaler triggers on unschedulable pods and picks a node group by simulating the scheduler against a template. It added nodes where the template passed but the real node did not: a multi-zone group delivered the node to a different zone than the volume needed; labels or taints were missing from the template; or it correctly served the `Insufficient cpu` pods while the other two populations were never going to be helped by any node (a 41st node gives one more anti-affinity slot, not 60). The check is the `NotTriggerScaleUp` event and the autoscaler status ConfigMap, which state per node group why it was rejected. Alignment means: every scheduling constraint used by workloads must correspond to something the autoscaler can produce on purpose.

**5.** Treat it as a programme, not a clean-up. Measure: per workload, requests versus the 95th to 99th percentile of CPU usage and the peak memory working set over 7 to 14 days. Recommend: VPA recommender or an equivalent query, published per team (Goldilocks gives a per-namespace dashboard of VPA recommendations). Apply: automated pull requests with the recommended values, guarded by minimums and a maximum change per step. Create the incentive: show each team its requested-but-unused cores as cost. Protect: latency-critical services keep an explicit margin and are changed with a canary. Repeat: usage changes with every release, so the loop runs weekly. Typical first-pass result on a cluster like this one is recovering a third or more of requested CPU.

### What a weak answer misses

- That fragmentation makes "62 free cores" unusable when no single node has two.
- That each event reason is a different group of pods needing a different fix.
- That required anti-affinity puts a hard ceiling on replicas equal to the number of topology domains.
- That the autoscaler works on templates and cannot choose the zone inside a multi-zone node group.
- That right-sizing has two failure directions and needs to be continuous.

Related: C23 (what CPU requests guarantee), C24 (memory requests and eviction), C27 (pod autoscaling delays), C28 (node provisioning), C30 (priority and preemption), C17 (IP exhaustion as another cause of unschedulable pods), C32 (stateful workloads and zones).

---

## C23 — CPU throttling at 30% average utilisation

### The 60-second answer

Requests and limits are two different kernel mechanisms. A CPU request becomes a scheduling weight: it matters only when the node is contended, and then it guarantees a proportional share. A CPU limit becomes a Completely Fair Scheduler (CFS) quota: a hard budget of CPU time per 100 ms period, enforced whether or not the node is idle. With `limits.cpu: 1` the container may consume 100 ms of CPU time per 100 ms of wall time, summed over all its threads. Eight runnable threads spend that budget in 12.5 ms and the whole container is then frozen for the remaining 87.5 ms. That is the 80 ms spike. The average of 300m is computed over a scrape interval hundreds of periods long, so it cannot show bursts inside one period. The neighbouring team's experience is the other half of the lesson: without limits, protection comes only from requests, and theirs were too low to guarantee what they needed when a batch job saturated the node. My policy: requests set to real need for everything; no CPU limit (or a generous one) on trusted latency-sensitive services; limits always on batch and untrusted workloads; noisy workloads on separate node pools; runtime thread counts sized to the allocation; memory limits always.

### Mechanism from first principles

**How the two settings reach the kernel.**

| Pod field | cgroup v1 | cgroup v2 | Meaning |
|---|---|---|---|
| `requests.cpu: 500m` | `cpu.shares = 512` (1024 per core) | `cpu.weight` of about 20 (converted from shares; the formula has changed in recent runtimes, verify) | Relative weight among runnable cgroups, used only under contention |
| `limits.cpu: 1` | `cpu.cfs_quota_us = 100000`, `cpu.cfs_period_us = 100000` | `cpu.max = "100000 100000"` | Absolute cap: 100 ms of CPU time per 100 ms period |
| no limit | `cpu.cfs_quota_us = -1` | `cpu.max = "max 100000"` | No cap; bounded only by cores and by competing weights |

**Quota is consumed by threads in parallel.** The quota is CPU time, not wall time. On a 16-core node a container with 8 runnable threads burns 8 ms of quota per millisecond of wall time.

```
limit = 1 CPU  ->  100 ms quota per 100 ms period;  8 threads runnable at t=0

wall time  0        12.5 ms                                             100 ms
           |---------|---------------------------------------------------|
threads    ########   quota exhausted: every thread of the cgroup        | quota refilled
(8 run)    100 ms     is descheduled (throttled) for 87.5 ms             | threads run again
           of CPU

A request that arrives at t = 15 ms waits about 85 ms before any of its code runs.
```

The arithmetic for this service: a burst that needs 100 ms of CPU in total (a garbage-collection cycle with parallel workers, a just-in-time compilation burst, or ten concurrent requests of 10 ms each) finishes in 12.5 ms of wall time and then costs up to 87.5 ms of forced idleness. Observed spike: 80 ms. With a limit of 2, the same burst leaves 100 ms of quota unused and nothing is throttled.

**Why the average hides it.** Usage of 300m means 30 ms of CPU per period on average. Suppose one period in five has a 100 ms burst and the other four use 12.5 ms each: the average is (100 + 4 × 12.5) / 5 = 30 ms per period, exactly 300m, with one period in five fully throttled. Unused quota does not carry over to the next period (the kernel has a `cpu.cfs_burst_us` / `cpu.max.burst` setting for that, but Kubernetes does not expose it in the pod API). The throttling ratio in that example is 20% while "utilisation" is 30% of the limit.

**What a request guarantees.** Under contention CFS divides CPU among runnable cgroups in proportion to weight. On a node where the sum of requests does not exceed allocatable CPU, that proportion is at least the request: a 500m request yields at least half a core whenever the container wants it. It guarantees nothing more. When the node is idle the container can use far more (if no limit); when the node is saturated it falls back to its share.

**Why the neighbouring team was starved.** Take a 16-core node. Their service requested 500m but needed 3 cores at peak; the batch job requested 12 cores and ran 32 busy threads. With no limits anywhere and the node saturated, CPU divides by weight among those two and the other pods. The service is entitled to about 0.5 core, and that is what it got: one sixth of its need. Removing limits removed the cap but also exposed that their request was a guess. A request is a statement of need under contention; if it is wrong, contention reveals it.

**Quality of Service (QoS) classes** are derived from requests and limits and decide the cgroup parent, the out-of-memory score and eligibility for exclusive cores:

- Guaranteed: every container has CPU and memory requests equal to limits.
- Burstable: at least one request or limit set, not meeting the Guaranteed rule.
- BestEffort: no requests or limits at all. Minimum CPU weight, first to suffer.

### Diagnosis

1. **Throttling ratio per container** (cAdvisor metrics exposed by the kubelet). `periods` counts enforcement periods in which the container was runnable; `throttled_periods` counts those in which it hit the quota.

```promql
sum by (namespace, pod, container) (rate(container_cpu_cfs_throttled_periods_total{container!=""}[5m]))
  /
sum by (namespace, pod, container) (rate(container_cpu_cfs_periods_total{container!=""}[5m]))
```

Above a few percent on a latency-sensitive container is worth acting on; 20–40% with low average usage is the signature of this scenario.

2. **Time lost**, in seconds of throttling per second:

```promql
sum by (namespace, pod, container) (rate(container_cpu_cfs_throttled_seconds_total{container!=""}[5m]))
```

3. **Confirm on the container itself** (cgroup v2 paths; on v1 the file is `/sys/fs/cgroup/cpu/cpu.stat` and the time field is `throttled_time` in nanoseconds):

```bash
kubectl exec checkout-6c8f7-abcde -- cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/cpu.stat
# 100000 100000
# usage_usec 918273645
# nr_periods 412380
# nr_throttled 96211        <- 23% of periods
# throttled_usec 5123400000
```

4. **Correlate with latency.** Overlay p99 latency and throttled seconds; the spikes line up. Compare usage at one-second resolution if you have it (or from `cpu.stat` deltas) to see the bursts the 5-minute rate hides.

5. **Count runnable threads.** For a JVM: `jcmd 1 VM.flags | tr ' ' '\n' | grep -E 'ActiveProcessorCount|ParallelGCThreads|ConcGCThreads|CICompilerCount'` and `jcmd 1 Thread.print | grep -c '^"'`. A JVM that sized itself for 16 cores inside a 1-CPU quota is the multiplier (J20).

6. **For the starved neighbour**, check contention rather than throttling: node CPU saturation and the pod's share.

```promql
# node saturated?
1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))
# who holds the weight on that node
sum by (namespace, pod) (kube_pod_container_resource_requests{resource="cpu", node="ip-10-0-12-34.eu-west-1.compute.internal"})
```

Pressure stall information, where exposed (`container_pressure_cpu_waiting_seconds_total`), shows time spent runnable but not running.

### Fix

**Immediate.** Raise or remove the CPU limit on the throttled service. Since in-place pod resize became stable (Kubernetes 1.35) this can be done without a restart on recent clusters:

```bash
kubectl patch pod checkout-6c8f7-abcde --subresource resize --patch \
  '{"spec":{"containers":[{"name":"app","resources":{"limits":{"cpu":"3"}}}]}}'
```

Then make the same change in the Deployment so new pods get it. For the starved team: raise their request to real need, and move the batch job off those nodes.

**Durable: a resource policy by workload class.**

```yaml
# Latency-sensitive service: honest request, no CPU limit, memory request = limit
resources:
  requests: {cpu: "1", memory: 2Gi}      # p95-p99 of CPU need at peak, from measurement
  limits:   {memory: 2Gi}                # memory is incompressible: always limit it (C24)
```

```yaml
# Batch / untrusted: capped, lower priority, own node pool
spec:
  priorityClassName: batch-low
  nodeSelector: {workload-class: batch}
  tolerations:
  - {key: workload-class, operator: Equal, value: batch, effect: NoSchedule}
  containers:
  - name: job
    resources:
      requests: {cpu: "4", memory: 8Gi}
      limits:   {cpu: "4", memory: 8Gi}
```

```yaml
# Most latency-critical tier: Guaranteed QoS with whole cores, pinned by the CPU Manager
resources:
  requests: {cpu: "4", memory: 8Gi}
  limits:   {cpu: "4", memory: 8Gi}
---
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cpuManagerPolicy: static                 # exclusive cores for Guaranteed pods with integer CPU
reservedSystemCPUs: "0,1"
```

Align the runtime with the allocation so that it does not create more runnable threads than it has CPU for:

```yaml
env:
- name: JAVA_TOOL_OPTIONS
  value: "-XX:ActiveProcessorCount=2 -XX:+UseG1GC"
```

The JVM derives its processor count from the CFS quota when a limit is set; with no limit it sees every core of the node (it does not use CPU shares for this in current versions), so set `ActiveProcessorCount` explicitly. Go derives `GOMAXPROCS` from the cgroup CPU limit since Go 1.25; earlier versions need `GOMAXPROCS` set or the `automaxprocs` library.

Enforce defaults with a `LimitRange` (default requests, no default CPU limit) and reject pods without CPU and memory requests at admission.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| No CPU limit, accurate request | No throttling; uses idle capacity for bursts and start-up | Performance depends on neighbours; capacity tests can flatter the service | Trusted latency-sensitive services on nodes with honest requests |
| Limit well above request (for example 4×) | Stops runaway loops; rare throttling | Still throttles at extreme bursts; one more number to maintain | Default for general services |
| Limit = request, integer cores, static CPU Manager | Dedicated cores, no shared-core contention, predictable latency | Pays for peak all the time; no bursting; pool fragmentation | Trading, real-time and other tail-sensitive paths |
| Limit = request, shared cores | Predictable cost attribution and benchmarks | Throttling whenever threads exceed cores | Batch, multi-tenant billing, untrusted code |
| Separate node pools by class | Removes cross-class interference entirely | Lower bin-packing efficiency | When batch and serving share a cluster |
| Shorter CFS period (kubelet `cpuCFSQuotaPeriod`) | Shorter throttle stalls | More scheduler overhead; node-wide; behind an alpha feature gate (`CustomCPUCFSQuotaPeriod`) | Rarely; prefer the options above |

### How the fix itself can fail

- **Removing limits with dishonest requests** reproduces the neighbouring team's outage. Guardrail: requests reviewed against p95–p99 usage before limits come off, and an alert when usage exceeds request for sustained periods.
- **Hidden dependence on burst.** A service with a 500m request that routinely uses 2 cores works until the node fills up, then degrades with no change of its own. Load-test with a limit equal to the request to learn the guaranteed performance.
- **Start-up needs more CPU than steady state.** JVM start-up and warm-up can take several times longer under a tight limit, slowing scale-out (C27) and failing startup probes. No limit, or a higher one, helps here.
- **Losing Guaranteed QoS.** Dropping the CPU limit makes the pod Burstable. That changes its out-of-memory score and removes eligibility for exclusive cores. Usually acceptable; decide knowingly for critical pods (C24).
- **Static CPU Manager side effects.** Changing the policy on an existing node requires draining and removing the kubelet's CPU state file; exclusive cores are unavailable to others even when idle.
- **Namespace quotas on `limits.cpu`** force every pod to declare a CPU limit. If the platform has such quotas, removing limits is rejected at admission; change the quota to `requests.cpu`.

### Follow-ups

**1.** The limit is a CFS bandwidth quota on the container's cgroup: `quota` microseconds of CPU time per `period` (100 ms by default). The kernel hands out slices of the quota to per-CPU run queues; when the cgroup's total for the period is spent, its tasks are removed from the run queues until the period timer refills it. Throttling at low average usage happens because enforcement is per period while usage is reported over tens of seconds: any burst that needs more than `limit × 100 ms` of CPU inside one period is cut off, however idle the surrounding periods were. Bursts come from parallelism (many request threads, garbage collection and compiler threads), not from sustained load. Older kernels (before 5.4) also had a defect that expired unused per-CPU slices and caused throttling even below quota; modern node images are past that.

**2.** A request guarantees a weight, and because the scheduler does not overcommit requests on a node, that weight translates into at least the requested amount of CPU whenever the container is runnable and the node is contended. It does not reserve cores, it does not cap usage, and it says nothing about latency: the container still shares cores, caches and run queues with others. Unused share is given to whoever wants it. A container with no request gets the minimum weight and under contention receives almost nothing.

**3.** Guaranteed: every container in the pod has both CPU and memory limits, with requests equal to limits. Burstable: any pod with at least one request or limit that is not Guaranteed. BestEffort: no requests or limits on any container. The class sets the out-of-memory score adjustment (−997 for Guaranteed, 1000 for BestEffort, in between and inversely related to memory request for Burstable), the cgroup hierarchy the pod sits under, and eligibility for the static CPU Manager. It is often said to set eviction order; strictly, the kubelet ranks by usage over request and by priority, which correlates with QoS (C24).

**4.** My default is no CPU limit for latency-sensitive services, provided requests are accurate and enforced, because a limit converts spare capacity into latency for no benefit to anyone. The cases where I do set one: untrusted or multi-tenant workloads where one tenant must not consume another's burst capacity; the critical tier where I want Guaranteed QoS with pinned whole cores; environments where chargeback or benchmarks must be reproducible; and runtimes that size themselves from the limit and would otherwise assume the whole node. What I would not do is set limit equal to a fractional request on a multi-threaded service and then tune the application around the throttling.

**5.** The quota is shared by all threads, and a runtime that believes it has N cores creates N-proportional thread pools: garbage-collection workers, compiler threads, the common fork-join pool, event loops, I/O pools. With more runnable threads than quota-cores, each burst drains the budget in `1 / threads` of the period and then stalls everything, including threads holding locks, so latency amplifies well beyond the CPU actually needed. Stop-the-world pauses stretch because the collector's threads are throttled in the middle of a pause (J20). The remedy is to make the runtime's idea of CPU count match the allocation (`-XX:ActiveProcessorCount`, `GOMAXPROCS`, worker-pool sizes) and to prefer whole-core allocations for such runtimes.

### What a weak answer misses

- That quota is CPU time across all threads per 100 ms, so parallelism, not load, causes throttling.
- That averages over a scrape interval cannot show per-period bursts; the throttled-periods ratio is the metric.
- That requests are a guarantee only under contention and only if they are accurate, which explains the neighbour's starvation.
- That removing a limit changes the QoS class and what the runtime believes about core count.
- That the durable answer is a policy per workload class plus isolation, not one number for one service.

Related: J20 (JVM behaviour under a CPU limit), C22 (requests drive scheduling), C24 (memory enforcement and QoS), C27 (start-up CPU and autoscaling), C30 (isolating tenants).

---

## C24 — A memory leak in one pod evicted twenty others

### The 60-second answer

There are three different killers and they were confused here. A container that exceeds its own memory limit is killed by the kernel inside its cgroup: local, immediate, restarted in place. A node that runs low on memory is defended by the kubelet, which evicts whole pods, chosen first among those using more than they requested, then by priority, then by how far over request they are. If the kubelet is too slow, the kernel's global out-of-memory (OOM) killer picks a process by score. The leaking pod had no limit, so the first mechanism never applied and the leak became a node problem. The critical replicas had requests far below real usage, so in the kubelet's ranking they looked exactly like the offender: over request. And because the scheduler places pods by requests, the evicted pods were packed onto other nodes that were already fuller than their requests suggested, which spread the pressure. The fix is to make memory accounting honest and local: memory limits on everything (enforced by policy), requests equal to limits for critical workloads, priority classes, reserved memory and earlier eviction thresholds on nodes, and replicas spread so that one node cannot take out a service.

### Mechanism from first principles

**Three layers of memory enforcement.**

```
1. Container cgroup limit (kernel)       memory.max = limits.memory
   usage > limit and reclaim fails  ->  cgroup OOM kill of a process in THAT container
   result: exit code 137, reason OOMKilled, kubelet restarts the container on the same node

2. Node-pressure eviction (kubelet)      signal: memory.available < evictionHard (default 100Mi)
   kubelet ranks pods, kills one, re-evaluates  ->  pod phase Failed, reason Evicted
   result: pod is gone from this node; its controller creates a replacement elsewhere

3. System OOM (kernel, node-wide)        no memory left before the kubelet reacted
   kernel picks the process with the highest oom_score (usage share + oom_score_adj)
   result: any container on the node, biased against BestEffort and low-request Burstable
```

Memory is not compressible. CPU contention makes things slower; memory contention must end with something being killed. All policy follows from deciding in advance what that something is.

**Node arithmetic.** Take a 64 GiB node with `kube-reserved` 1 GiB, `system-reserved` 1 GiB and the default hard threshold of 100 MiB. Allocatable is 64 − 1 − 1 − 0.1 = 61.9 GiB; the scheduler will place pods until the sum of memory **requests** reaches that.

| Pods on the node | Request each | Real usage each | Sum of requests | Sum of usage |
|---|---|---|---|---|
| 12 critical-service replicas | 512 MiB | 3 GiB | 6 GiB | 36 GiB |
| 8 other pods | 1 GiB | 1.5 GiB | 8 GiB | 12 GiB |
| 1 leaking pod (no limit) | 256 MiB | growing | 0.25 GiB | 2 GiB → 14 GiB+ |
| Total | | | 14.25 GiB (23%) | 50 GiB → 62 GiB |

The scheduler thinks the node is 23% full. In reality it is at 78% before the leak, and the leak needs only 12 GiB more to reach the eviction threshold. The node was already overcommitted three to one on memory; the leak only exposed it.

**How the kubelet ranks.** When `memory.available` (computed from the root cgroup: capacity minus working set, where working set excludes inactive file cache) drops below the threshold, the kubelet first tries node-level reclaim, then evicts pods in this order:

1. Pods whose usage exceeds their request, ordered by pod priority (lowest first), then by how much usage exceeds request (largest first).
2. Pods whose usage is within their request (all Guaranteed pods and well-behaved Burstable pods), by priority. These go last.

In the table, the 12 critical replicas are each 2.5 GiB over request. They are in group 1 with the leaker. If all pods share the same priority, the leaker goes first once it is the furthest over; before that point, or if the leaker has a higher priority class than the others, critical replicas are evicted while the leaker survives and continues to grow. Hard-threshold evictions use no grace period, and node-pressure eviction does not consult PodDisruptionBudgets.

**Why it spread.** Every evicted pod is recreated by its controller and scheduled by request. Twenty pods with small requests fit anywhere, so they land on nodes that are also quietly overcommitted. The leaking pod is evicted too at some point, rescheduled, and starts leaking on a new node. Each affected node repeats the sequence: a moving leak plus dishonest requests is a cascade.

**System OOM scores.** The kubelet sets `oom_score_adj` per container: −997 for Guaranteed, 1000 for BestEffort, and `min(max(2, 1000 − 1000 × request / nodeCapacity), 999)` for Burstable. A critical replica with a 512 MiB request on a 64 GiB node gets 1000 − 8 = 992, nearly as killable as BestEffort.

### Diagnosis

1. **Separate the three mechanisms** by their fingerprints.

```bash
# Evictions (kubelet): pod phase Failed, reason Evicted
kubectl get events -A --field-selector reason=Evicted --sort-by=.lastTimestamp | tail -30
kubectl get pod orders-7d4b9-xyz12 -o jsonpath='{.status.reason}: {.status.message}{"\n"}'
# Evicted: The node was low on resource: memory. Threshold quantity: 100Mi, available: 61340Ki.
#          Container app was using 3145728Ki, request is 524288Ki, has larger consumption of memory.

# Container OOM kills (cgroup limit): container restarted in place
kubectl get pods -A -o json | jq -r '.items[] | .metadata.namespace as $n | .metadata.name as $p
  | .status.containerStatuses[]? | select(.lastState.terminated.reason=="OOMKilled")
  | "\($n)/\($p) \(.name) restarts=\(.restartCount)"'

# Node view
kubectl describe node ip-10-0-12-34.eu-west-1.compute.internal | grep -E 'MemoryPressure|EvictionThresholdMet|SystemOOM|NodeHasInsufficientMemory'
```

On the node, `dmesg -T | grep -i -E 'out of memory|oom-kill'` distinguishes `Memory cgroup out of memory` (a limit) from a global `Out of memory: Killed process`.

2. **Find the pod that grew.**

```promql
topk(5, deriv(container_memory_working_set_bytes{container!="", node="ip-10-0-12-34.eu-west-1.compute.internal"}[30m]))
```

3. **Find the overcommitment**: usage above request, per pod and per node.

```promql
# pods using more memory than they requested (ratio > 1)
sum by (namespace, pod) (container_memory_working_set_bytes{container!=""})
  / sum by (namespace, pod) (kube_pod_container_resource_requests{resource="memory"}) > 1

# real node fill versus what the scheduler believes
sum by (node) (container_memory_working_set_bytes{container!=""}) / sum by (node) (kube_node_status_allocatable{resource="memory"})
sum by (node) (kube_pod_container_resource_requests{resource="memory"}) / sum by (node) (kube_node_status_allocatable{resource="memory"})

# containers with no memory limit
count by (namespace) (kube_pod_container_info) - count by (namespace) (kube_pod_container_resource_limits{resource="memory"})
```

4. **Follow the cascade**: evictions per node over time (`kube_pod_status_reason{reason="Evicted"}` joined to node, or the event timeline). Sequential nodes going under pressure a few minutes apart is the spread.

### Fix

**Immediate.** Stop the source: scale the leaking Deployment to zero or patch a memory limit onto it so the leak is contained to its own container. Cordon nodes still under pressure. Raise the critical service's memory request to its real usage so replacements are scheduled onto nodes that have room. Delete the leftover `Evicted` pod objects once you have the evidence.

**Durable.**

Critical workload: memory request equal to limit, sized from observed peak, with a priority class and spread:

```yaml
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: business-critical}
value: 100000
globalDefault: false
description: "Customer-facing request path"
---
# in the Deployment pod template
priorityClassName: business-critical
topologySpreadConstraints:
- {maxSkew: 1, topologyKey: kubernetes.io/hostname, whenUnsatisfiable: DoNotSchedule,
   labelSelector: {matchLabels: {app: orders}}}
containers:
- name: app
  resources:
    requests: {cpu: "1", memory: 4Gi}     # observed peak 3Gi + margin
    limits:   {memory: 4Gi}               # add cpu limit = request if Guaranteed QoS is required
```

Namespace defaults and ceilings, so that "no limit" cannot exist:

```yaml
apiVersion: v1
kind: LimitRange
metadata: {name: defaults, namespace: team-a}
spec:
  limits:
  - type: Container
    defaultRequest: {cpu: 100m, memory: 256Mi}
    default:        {memory: 512Mi}          # default limit when none is given
    max:            {memory: 16Gi}
    maxLimitRequestRatio: {memory: "2"}      # limit at most 2x request
---
apiVersion: v1
kind: ResourceQuota
metadata: {name: compute, namespace: team-a}
spec:
  hard: {requests.memory: 200Gi, limits.memory: 300Gi, requests.cpu: "100"}
```

Node configuration: reserve memory for the system and evict earlier and more gently than at 100 MiB:

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
kubeReserved:   {cpu: 200m, memory: 1Gi}
systemReserved: {cpu: 200m, memory: 1Gi}
enforceNodeAllocatable: ["pods"]
evictionHard: {memory.available: "500Mi", nodefs.available: "10%"}
evictionSoft: {memory.available: "1500Mi"}
evictionSoftGracePeriod: {memory.available: "1m"}
evictionMaxPodGracePeriod: 60
evictionMinimumReclaim: {memory.available: "500Mi"}
```

Alerts: working set above 90% of limit for 15 minutes; usage above request for critical workloads; any `Evicted` or `SystemOOM` event; node real memory fill above 85%.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Memory request = limit (all workloads) | Scheduler sees real memory; no node overcommit; evictions become rare | Pays for peak; no density gain from idle memory | Default for production; mandatory for critical services |
| Limit above request (Burstable) | Higher density for spiky workloads | Node can be overcommitted; over-request pods are eviction candidates | Development, batch, low-priority services, with a capped ratio |
| Full Guaranteed QoS (CPU too) | Lowest OOM score; evicted last | CPU limit brings throttling (C23) | Small set of critical or stateful pods |
| PriorityClass tiers | Deterministic victim order under pressure and for preemption | Priority inflation unless governed by quota (C30) | Any shared cluster |
| Soft eviction thresholds | Graceful termination before the hard threshold | More evictions at the margin | Nodes with large, slow-to-stop pods |
| Larger reservations and hard threshold | Kubelet acts before the kernel's global OOM killer | Less allocatable memory per node | Always; size by node memory |

### How the fix itself can fail

- **Limits set too low turn a leak into a crash loop.** That is still containment, but a limit below normal peak kills healthy pods under load. Size limits from peak working set across a full traffic cycle, and for JVMs account for heap plus metaspace, thread stacks, direct buffers and code cache, not `-Xmx` alone.
- **Default limits from a LimitRange applied to existing workloads** take effect at the next pod creation, which may be a deploy during peak. Introduce defaults in audit mode first and report which pods would be affected.
- **`maxLimitRequestRatio` and quotas reject deployments** that were previously accepted. Communicate and stage per namespace.
- **Working set includes active file cache.** I/O-heavy pods can look close to their limit and can push the node toward eviction even though the kernel could reclaim the pages; the documentation calls this out. Do not treat working set as exact; watch OOM events too.
- **Guaranteed pods are not immune.** If system daemons outgrow their reservation, the kubelet evicts by priority even among pods within their requests. Monitor system and kubelet memory.
- **Graceful throttling near the limit** (cgroup v2 memory QoS, `memory.high`) can make a leaking container extremely slow instead of dead, which is harder to detect. The feature moved to beta only in Kubernetes 1.37 after years in alpha; verify its state and behaviour on your version before relying on it.

### Follow-ups

**1.** A container OOM kill is the kernel enforcing the container's own cgroup limit: the container tried to use more than `limits.memory`, reclaim failed, and a process in that cgroup was killed (on cgroup v2 the kubelet normally configures the whole container group to be killed together; verify for your version). The pod stays on its node, the container restarts with exit code 137 and `OOMKilled`, and nobody else is affected. A node-pressure eviction is the kubelet protecting the node: available memory fell below a threshold, so it terminates entire pods, which fail with reason `Evicted` and are not restarted on that node; their controllers create replacements wherever the scheduler finds room. The first is local and self-inflicted; the second is collateral and depends on what else is on the node. A third case, the global kernel OOM killer, appears when memory runs out faster than the kubelet's monitoring interval.

**2.** By three criteria in order: whether the pod's usage of the starved resource exceeds its request; pod priority; and usage relative to request. So the first victims are pods over their request, lowest priority first and, within a priority, the furthest over first. Pods within their requests are evicted only after that group is exhausted, again lowest priority first. The kubelet does not use the QoS class directly, though BestEffort pods (request zero) are always "over" and Guaranteed pods never are, so the outcome correlates. Static and mirror pods and anything with a critical system priority are protected. PodDisruptionBudgets are not honoured, and under a hard threshold neither is the termination grace period.

**3.** For critical workloads the memory request should equal the memory limit and both should be set from measured peak working set plus a margin (I use 15–25%, more for runtimes with off-heap growth). That makes the scheduler's picture true, keeps the pod in the "within request" group so it is evicted last, and gives a predictable ceiling. Add a high priority class, and if the pod must have the lowest OOM score, make CPU request equal limit as well to get Guaranteed QoS, accepting the throttling consideration from C23. The setting to avoid is the one in the scenario: a small request for cheap scheduling and real usage six times higher.

**4.** A `LimitRange` works per object inside a namespace: it injects default requests and limits into containers that omit them, and rejects containers outside minimum, maximum or limit-to-request ratio bounds. It is what makes "every container has a memory limit" true without editing every manifest. A `ResourceQuota` works on the namespace total: sum of requests, sum of limits, and object counts. It caps how much of the cluster one team can reserve, and when a quota covers a resource, pods that do not declare that resource are rejected, which forces declarations. Neither watches usage; they constrain declarations, which is why limits are needed for enforcement at run time.

**5.** Break each link of the chain. Contain the source: a memory limit means the leaking container is killed in place and never becomes a node problem or moves to another node. Make scheduling truthful: requests at real usage, so displaced pods are placed only where memory actually exists, and the node autoscaler adds nodes instead. Order the victims: priority classes so that low-value pods go first. Limit the blast radius: spread replicas across nodes and zones so one node holds at most one replica of a quorum. Keep headroom: reservations, earlier thresholds, and capacity for one node's worth of pods to be absorbed. Detect early: alert on memory growth rate and on the first eviction, not the twentieth.

### What a weak answer misses

- The distinction between cgroup OOM kill, kubelet eviction and global OOM kill, and how to tell them apart from events and kernel logs.
- That eviction ranking is "usage over request, then priority", which makes under-requested critical pods prime victims.
- That the scheduler's use of requests is what turns one node's problem into a cascade.
- That node-pressure eviction ignores PodDisruptionBudgets.
- That a limit on the leaker is containment even though the pod then crash-loops.

Related: C22 (requests and scheduling), C23 (CPU side of requests and limits, QoS), C26 (voluntary disruption and budgets), C30 (quotas and priority across tenants), J03 and J20 (JVM memory in containers).

---

## C25 — A bad release reached 100% of pods

### The 60-second answer

A Deployment's rolling update has exactly one gate: the readiness probe of each new pod. It has no idea what the error rate is, and it never rolls back by itself. Here the probe did not exercise the broken path, so every gate opened and the controller did what it was told: replace 80 pods at 25% surge and 25% unavailable, which takes four waves and about six minutes. To make a rollout stop itself I gate progress on the service-level indicators of the new version: send a small share of real traffic to a canary, compare its error rate and latency with thresholds (and with the stable version) for a bake period, promote in steps, and abort automatically by shifting traffic back to the old ReplicaSet, which is still running. Argo Rollouts or Flagger provide that loop. The second half of the answer is the migration: a schema change that the previous version cannot run against makes rollback impossible however good the tooling is. Schema changes must be separate, backward-compatible steps (expand, migrate, contract), so that every application release can be reverted.

### Mechanism from first principles

**What the Deployment controller does.** It owns two ReplicaSets during an update and moves replicas between them within two bounds:

- `maxSurge` (default 25%, rounded up): how many pods above the desired count may exist. For 80 replicas: 20, so up to 100 pods.
- `maxUnavailable` (default 25%, rounded down): how many of the desired count may be unavailable. For 80 replicas: 20, so at least 60 available.
- A new pod counts as available when it has been Ready for `minReadySeconds` (default 0, so immediately).
- `progressDeadlineSeconds` (default 600): if no progress is made for this long, the Deployment's `Progressing` condition becomes `False` with reason `ProgressDeadlineExceeded`. That is a status report. Nothing is rolled back.

```
t=0:00  new RS 0 -> 20 (surge) ; old RS 80 -> 60 (allowed: 20 unavailable)
t=0:20  new RS -> 40 as soon as old pods terminate (total stays <= 100)
t=1:30  first 40 new pods Ready -> immediately "available" (minReadySeconds=0)
        old RS 60 -> 20, new RS 40 -> 80
t=3:00  next wave Ready; old RS -> 0
t=6:00  80/80 new pods. Error rate 35%. Controller status: "successfully rolled out".
```

With the defaults, 40 of 80 pods (50% of traffic) were on the new version within about 90 seconds of the start. There was never a moment when a human could have looked at a graph and stopped it.

**Why readiness passed.** A readiness probe answers one question: should this pod receive traffic now? It typically checks that the process is up and its critical dependencies are reachable. It runs one synthetic request against one endpoint, with no real user data, on a pod that has served nothing yet. A handler that fails on rows produced by a migration, on one tenant's data, or only under concurrency is invisible to it.

**Why rollback took 12 minutes.** `kubectl rollout undo` is another rolling update with the same bounds: six minutes of mechanics, preceded by detection, diagnosis and the decision to roll back. And the cause was a database migration applied by the release. The code went back; the schema did not. If the old code is incompatible with the new schema, rolling back makes things worse.

**Blast-radius arithmetic.** Requests failing = share of traffic on the bad version × its error rate × time.

| Strategy | Exposure | Error rate seen by users | Duration |
|---|---|---|---|
| Rolling update, as happened | 100% | 35% | ~18 min (6 rollout + 12 rollback), plus the ramp |
| Canary at 5% with 2-minute analysis and auto-abort | 5% | 0.05 × 35% = 1.75% | ~2–3 min |

At 2,000 requests per second that is roughly 2,000 × 0.35 × 1,080 s ≈ 756,000 failed requests against 2,000 × 0.0175 × 150 s ≈ 5,250. Two orders of magnitude, from the same bug.

### Diagnosis

For this incident, and as the evidence base for the new design:

1. **Reconstruct the rollout timeline.**

```bash
kubectl rollout history deployment/orders
kubectl describe deployment orders | sed -n '/Conditions/,/Events/p;/Events/,$p'
kubectl get rs -l app=orders -o wide --sort-by=.metadata.creationTimestamp
kubectl get events --field-selector involvedObject.name=orders --sort-by=.lastTimestamp
```

`ScalingReplicaSet` events give the timestamp of each wave.

2. **Error rate by version.** Requires a version label on metrics (pod template hash, image tag or a build label):

```promql
sum by (version) (rate(http_server_requests_seconds_count{app="orders", status=~"5.."}[1m]))
  / sum by (version) (rate(http_server_requests_seconds_count{app="orders"}[1m]))
```

If this graph could not be drawn during the incident, that is finding number one: without per-version telemetry no automated analysis is possible.

3. **What the probe covers.** Read the probe definition and the handler behind it. List the dependencies and code paths it touches. Compare with the top endpoints by traffic.

4. **What changed besides code.** Migration logs (Flyway or Liquibase history table), configuration, feature flags. Establish whether the previous version works against the post-migration schema; that determines whether rollback was ever a valid response.

5. **Time budget of the rollback**: alert fired, human acknowledged, decision made, `undo` issued, last old pod Ready. Detection and decision are usually longer than the mechanics.

### Fix

**Immediate (same day), with a plain Deployment.** Slow the rollout down and give humans and scripts a window:

```yaml
spec:
  minReadySeconds: 30            # a pod must stay Ready 30 s before it counts
  progressDeadlineSeconds: 300
  revisionHistoryLimit: 10
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 10%              # 8 pods per wave instead of 20
      maxUnavailable: 0          # never reduce serving capacity during a deploy
```

and make the pipeline, not a person, issue the rollback:

```bash
kubectl apply -f deploy.yaml
if ! kubectl rollout status deployment/orders --timeout=10m; then
  kubectl rollout undo deployment/orders
  exit 1
fi
```

This still gates on readiness only. It buys time, not judgement.

**Durable: canary with automated analysis** (Argo Rollouts shown; Flagger is equivalent in concept).

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Rollout
metadata:
  name: orders
spec:
  replicas: 80
  revisionHistoryLimit: 5
  selector: {matchLabels: {app: orders}}
  template:
    metadata: {labels: {app: orders}}
    spec:
      containers:
      - name: app
        image: 123456789012.dkr.ecr.eu-west-1.amazonaws.com/orders@sha256:<digest>
  strategy:
    canary:
      canaryService: orders-canary
      stableService: orders-stable
      trafficRouting:
        nginx: {stableIngress: orders}       # or ALB, Istio, Gateway API plugin
      analysis:                              # background analysis for the whole rollout
        templates: [{templateName: http-slo}]
        startingStep: 1
        args:
        - name: canary-hash
          valueFrom: {podTemplateHashValue: Latest}
      steps:
      - setWeight: 5
      - pause: {duration: 5m}
      - setWeight: 25
      - pause: {duration: 10m}
      - setWeight: 50
      - pause: {duration: 10m}
---
apiVersion: argoproj.io/v1alpha1
kind: AnalysisTemplate
metadata:
  name: http-slo
spec:
  args:
  - name: canary-hash
  metrics:
  - name: success-rate
    interval: 30s
    failureLimit: 1                          # second failed measurement aborts
    successCondition: result[0] >= 0.99
    provider:
      prometheus:
        address: http://prometheus.monitoring.svc:9090
        query: |
          sum(rate(http_server_requests_seconds_count{app="orders",rollouts_pod_template_hash="{{args.canary-hash}}",status!~"5.."}[2m]))
          /
          sum(rate(http_server_requests_seconds_count{app="orders",rollouts_pod_template_hash="{{args.canary-hash}}"}[2m]))
  - name: p99-latency
    interval: 30s
    failureLimit: 1
    successCondition: result[0] <= 0.4
    provider:
      prometheus:
        address: http://prometheus.monitoring.svc:9090
        query: |
          histogram_quantile(0.99, sum by (le) (rate(http_server_requests_seconds_bucket{app="orders",rollouts_pod_template_hash="{{args.canary-hash}}"}[2m])))
```

The metric label carrying the pod template hash depends on your scrape relabelling; use whatever label identifies the canary pods. On a failed analysis the controller sets the canary weight to 0 and marks the rollout aborted; the stable ReplicaSet was never scaled down, so recovery is a routing change, not a redeploy. Manual equivalents: `kubectl argo rollouts abort orders`, `kubectl argo rollouts undo orders`, `kubectl argo rollouts promote orders`.

**Schema changes decoupled from releases.** Migrations run as their own pipeline step ahead of the application rollout, and each must be compatible with the version currently running and the one about to run (see follow-up 5 and D40).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Rolling update with `minReadySeconds`, small surge | No new tooling; slower exposure | Gate is still readiness; no automatic judgement | Low-risk internal services; first step |
| Canary by replica count (no traffic router) | Simple; works with any Service | Weight granularity is 1/replicas; cannot hold 1% | Services with many replicas and no ingress control |
| Canary with traffic routing and metric analysis | Precise exposure, automatic abort, instant return | Needs per-version metrics, a router integration, tuned thresholds | Customer-facing services |
| Blue/green | Full pre-production test of the new stack; instant switch both ways | Double capacity during the release; all traffic moves at once | Releases that cannot serve mixed versions |
| Feature flags | Decouples deploy from release; turn off in seconds; target cohorts | Flag debt; both code paths must work; flags do not cover schema or config | Risky behaviour changes within a release |
| Shadow traffic (mirroring) | Tests with real requests, no user impact | Side effects must be suppressed; doubles load | Read paths, rewrites, performance validation |

### How the fix itself can fail

- **Too little traffic for the analysis to mean anything.** At 5% of a 20 requests-per-second service the canary sees one request per second; two errors swing the ratio. The query can also return no data, which evaluates as neither success nor failure unless handled. Guardrails: minimum request count in the query, longer bake, synthetic traffic, or `inconclusiveLimit` so the rollout pauses for a human.
- **Wrong baseline.** Absolute thresholds abort good releases during an unrelated incident and pass bad ones when the threshold is loose. Comparing canary against stable over the same window is more robust; use both.
- **The metric does not see the failure.** Errors returned as HTTP 200 with an error body, failures in asynchronous consumers, or damage to data are invisible to a success-rate query. Add business indicators (orders completed per minute) and consumer lag where relevant.
- **Slow-burn defects** (leaks, cache poisoning, effects that appear only at 100%) pass any short bake. Keep the previous ReplicaSet available for a while after promotion and keep alerting on the new version.
- **Mixed versions during the canary.** Old and new run together for tens of minutes, so they must be compatible at every interface: API, events, cache entries, session formats.
- **The analysis dependency is down.** If Prometheus is unavailable the rollout should pause, not proceed. Test that behaviour.
- **Autoscaler interaction.** The Horizontal Pod Autoscaler must target the Rollout object, and capacity must be right during the shift so the canary is not judged while overloaded.

### Follow-ups

**1.** `maxSurge` bounds extra pods above the desired count; `maxUnavailable` bounds how far available pods may drop below it. Together they set the wave size and whether capacity dips during a deploy; for a service near its capacity I set `maxUnavailable: 0`. `minReadySeconds` is how long a new pod must remain Ready, without any container restarting, before it counts as available; it turns "ready once" into "stayed ready", which catches crash-after-start but not logical errors. `progressDeadlineSeconds` is how long the controller waits without progress before reporting failure in the `Progressing` condition; `kubectl rollout status` then exits non-zero. None of them triggers a rollback: a stalled rollout simply stays half-done until something else acts.

**2.** It cannot tell you that the new version is correct. It does not see real requests, real data, other tenants, concurrency, or downstream effects; it cannot see latency regressions, wrong answers returned with status 200, or errors in background consumers. It is evaluated per pod, so it cannot express "the fleet's error rate rose". Making the probe deeper is the wrong fix: a readiness probe that checks every dependency turns a dependency blip into every pod being removed from service at once. Keep readiness narrow (can this pod serve?) and use request metrics for release judgement.

**3.** The controller creates the new ReplicaSet beside the stable one and directs a small weight of traffic to it through the ingress, mesh or gateway. Analysis runs queries against the monitoring system at intervals: success rate, latency percentiles, saturation, sometimes business metrics, filtered to the canary pods. Each measurement is compared with a condition; a number of failures above `failureLimit` fails the analysis run, which aborts the rollout: weight to zero, canary scaled down, stable untouched. If the run succeeds for the step's duration, the weight increases and the cycle repeats until promotion. Step sizes and bake times come from traffic volume: each step must see enough requests for the ratio to be statistically meaningful and long enough to cover periodic work such as cache expiry and scheduled jobs.

**4.** Fast rollback means not redeploying: keep the previous ReplicaSet running until the new one is proven (canary and blue/green do this), so that going back is a routing change measured in seconds; put risky behaviour behind flags so it can be disabled without any deploy; keep the old image cached on nodes and referenced by digest (C21); and make the abort decision automatic, since human detection and decision took most of the 12 minutes here. Rollback is impossible, or harmful, when the release changed state that the old version cannot handle: a destructive or incompatible schema migration, data written in a new format, events already published with a new shape, external side effects such as payments or emails, or caches filled with entries the old code cannot parse. In those cases the plan is roll-forward, and the design goal is to keep releases out of that category.

**5.** Schema changes follow expand and contract, each phase a separate deploy that is safe to hold or revert. Expand: add the new column or table, nullable or with a default, without removing or renaming anything; the old code ignores it. Migrate: deploy code that writes both shapes and reads the old, backfill in throttled batches, then switch reads. Contract: once no running or rollback-eligible version reads the old shape, remove it. The rule to enforce in CI is that version N of the application must pass its tests against schema N and N+1, and migrations must not be executed by application start-up across 80 pods; they run once, as a job, before the rollout, with lock timeouts. D40 covers the mechanics on large tables, and O09–O15 the surrounding deployment-safety practices.

### What a weak answer misses

- That a Deployment never rolls back automatically and `progressDeadlineSeconds` only sets a condition.
- That with default surge and unavailability half the fleet is replaced in the first wave.
- That "better readiness probes" is not the fix, and deep probes create their own outage mode.
- That the migration made code rollback ineffective; reversibility is a design property of schema changes.
- The need for per-version metrics and enough canary traffic for analysis to be valid.

Related: D40 (online schema change), O09–O15 (canary, blue/green, flags, rollback, migration ordering), C21 (digests for rollback), C26 (disruption during rollouts), C27 (autoscaling during traffic shifts), C33 (sidecar ordering during pod replacement).

---

## C26 — A node upgrade took down the quorum

### The 60-second answer

Draining a node is a voluntary disruption: a controller asks the Eviction API to remove each pod, and the only thing that can say "not yet" is a PodDisruptionBudget (PDB). The consensus service had no effective budget, so the drain evicted a member, moved to the next node as soon as the pod object was gone, and evicted a second member while the first replacement was still starting or catching up. Two of three down means no quorum. The other cluster had the opposite mistake: one replica with `minAvailable: 1` permits zero disruptions, so every eviction is refused forever and the upgrade waits. The correct configuration follows from arithmetic: for three members and a quorum of two, `maxUnavailable: 1`, with members spread across nodes and zones and a readiness probe that means "caught up", not "process started". For the single replica: either run two replicas with `maxUnavailable: 1`, or accept downtime and have no budget. Then make the upgrade process itself safe: surge new nodes first, drain a bounded number at a time, gate on health, and reject un-drainable budgets at admission.

### Mechanism from first principles

**Voluntary versus involuntary.** Involuntary disruptions are things nobody asked for: hardware failure, kernel panic, a spot reclaim, node-pressure eviction by the kubelet (C24), a network partition (C29). Voluntary disruptions go through the API: `kubectl drain`, node autoscaler scale-down and consolidation (C28), managed node upgrades, the descheduler. A PDB constrains only requests made through the Eviction API. A direct pod delete, a Deployment rollout and a node crash do not consult it.

**How an eviction is decided.**

```
kubectl drain node-a
  1. cordon: node.spec.unschedulable = true
  2. for each pod (skipping DaemonSet and mirror pods):
       POST /api/v1/namespaces/<ns>/pods/<pod>/eviction
         API server finds the PDB whose selector matches the pod
         status.disruptionsAllowed > 0 ?
            yes -> decrement, delete the pod (graceful)        -> 201
            no  -> 429 Too Many Requests; drain retries every 5 s
  3. wait until the evicted pods are gone from the node, then return
```

The disruption controller keeps `status.disruptionsAllowed = currentHealthy − desiredHealthy`, where healthy means the pod's Ready condition is true. `desiredHealthy` is `minAvailable`, or expected pods minus `maxUnavailable`. A pod that crashed by itself reduces `currentHealthy` just the same, so one involuntary failure uses up the budget and blocks drains: which is the behaviour you want.

**The quorum incident, without a budget.**

```
members: m0 on node-a, m1 on node-b, m2 on node-c        quorum = floor(3/2)+1 = 2

10:00:00  drain node-a -> m0 evicted                     2/3 up   (quorum holds)
10:00:25  m0 pod object deleted; drain of node-a returns
10:00:26  drain node-b -> m1 evicted                     1/3 up   QUORUM LOST
10:01:40  m0 Ready on node-d, still replaying its log
10:02:30  m1 Ready on node-e                             quorum restored after ~2 min
```

Drain waits for the old pod to disappear, not for its replacement to be healthy. With `maxUnavailable: 1` the eviction of m1 at 10:00:26 would have returned 429 until m0 was Ready again.

**The stalled upgrade.** One replica, `minAvailable: 1`: `desiredHealthy = 1`, `currentHealthy = 1`, `disruptionsAllowed = 0`. It can never become positive, because the Eviction API does not create a replacement first; it only removes. The drain retried for two days. The budget did not protect availability; it converted a 30-second restart into an indefinitely blocked upgrade, usually ended by someone force-deleting the pod at an arbitrary time.

**Budget arithmetic for quorum systems.**

| Members | Quorum | Failures tolerated | PDB | Disruptions allowed when all healthy |
|---|---|---|---|---|
| 3 | 2 | 1 | `maxUnavailable: 1` | 1 |
| 5 | 3 | 2 | `maxUnavailable: 1` (keep one failure in reserve) | 1 |
| 5 | 3 | 2 | `maxUnavailable: 2` (no reserve during a drain) | 2 |

I use `maxUnavailable: 1` even for five members: a voluntary disruption should not consume the whole failure budget, because involuntary failures do not wait for upgrades to finish.

### Diagnosis

1. **What budgets exist and what do they allow right now.**

```bash
kubectl get pdb -A
# NAMESPACE  NAME      MIN AVAILABLE  MAX UNAVAILABLE  ALLOWED DISRUPTIONS  AGE
# data       etcd-x    N/A            1                1                    90d
# tools      reports   1              N/A              0                    2y     <- blocks every drain

kubectl get pdb -A -o json | jq -r '.items[] | select(.status.disruptionsAllowed == 0)
  | "\(.metadata.namespace)/\(.metadata.name) expected=\(.status.expectedPods) healthy=\(.status.currentHealthy) desired=\(.status.desiredHealthy)"'
```

2. **What the drain is waiting on.** The drain output names it:

```
error when evicting pods/"reports-5d8c7-q2x4z" -n "tools" (will retry after 5s):
Cannot evict pod as it would violate the pod's disruption budget.
```

3. **Workloads with no budget, or a selector that matches nothing.** A PDB whose label selector does not match the pods protects nothing and shows `expectedPods: 0`. Check the consensus service's pods against its PDB selector.

4. **Placement.** Two members on one node, or all in one zone, defeat any budget.

```bash
kubectl get pods -n data -l app=consensus -o custom-columns=POD:.metadata.name,NODE:.spec.nodeName,READY:.status.conditions[?(@.type==\"Ready\")].status
kubectl get nodes -L topology.kubernetes.io/zone
```

5. **Does Ready mean in-sync?** Compare the time a member became Ready with the time it reported itself caught up (application metric: replication lag, raft applied index, in-sync replica count). If Ready comes first, the budget releases the next eviction too early.

6. **Standing alert**, so this is found before an upgrade, not during one:

```promql
kube_poddisruptionbudget_status_pod_disruptions_allowed == 0
  and kube_poddisruptionbudget_status_expected_pods > 0
```

held for longer than a normal restart takes (for example 30 minutes).

### Fix

**Immediate.** For the stalled upgrade: scale the Deployment to two replicas (the budget then allows one disruption and the drain proceeds), or move the pod without dropping below one by cordoning the node and running `kubectl rollout restart deployment/reports` with `maxSurge: 1, maxUnavailable: 0`, which creates the replacement elsewhere before removing the old pod. For the quorum service: stop the upgrade, wait for all three members to be in sync, add the budget, resume.

**Durable: quorum workload.**

```yaml
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: consensus, namespace: data}
spec:
  maxUnavailable: 1
  selector: {matchLabels: {app: consensus}}
  unhealthyPodEvictionPolicy: IfHealthyBudget   # default; keep it for quorum systems
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: consensus, namespace: data}
spec:
  replicas: 3
  serviceName: consensus
  selector: {matchLabels: {app: consensus}}
  template:
    metadata: {labels: {app: consensus}}
    spec:
      terminationGracePeriodSeconds: 120       # time to hand over leadership and flush
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
          - labelSelector: {matchLabels: {app: consensus}}
            topologyKey: kubernetes.io/hostname
      topologySpreadConstraints:
      - maxSkew: 1
        topologyKey: topology.kubernetes.io/zone
        whenUnsatisfiable: DoNotSchedule
        labelSelector: {matchLabels: {app: consensus}}
      containers:
      - name: member
        image: registry.example.com/consensus@sha256:<digest>
        readinessProbe:
          httpGet: {path: /ready-and-in-sync, port: 8080}   # true only when caught up
          periodSeconds: 5
          failureThreshold: 3
```

Required anti-affinity is right here: three members, a fixed small set, and two on one node is never acceptable (contrast C22).

**Durable: stateless workloads.** At least two replicas, a budget that always allows at least one disruption, and unhealthy pods never block a drain:

```yaml
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: reports, namespace: tools}
spec:
  maxUnavailable: 1
  selector: {matchLabels: {app: reports}}
  unhealthyPodEvictionPolicy: AlwaysAllow      # stable since Kubernetes 1.31
```

**Policy.** Reject at admission any PDB with `maxUnavailable: 0` (or `0%`) or `minAvailable: 100%`. The "`minAvailable` equal to replica count" case needs information from another object, so catch it with a policy engine that can look up the workload (Kyverno, Gatekeeper) or with the alert above.

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata: {name: pdb-must-allow-disruption}
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - {apiGroups: ["policy"], apiVersions: ["v1"], operations: ["CREATE", "UPDATE"], resources: ["poddisruptionbudgets"]}
  validations:
  - expression: >-
      !(has(object.spec.maxUnavailable) && string(object.spec.maxUnavailable) in ['0', '0%'])
      && !(has(object.spec.minAvailable) && string(object.spec.minAvailable) == '100%')
    message: "A PDB must allow at least one voluntary disruption."
```

(Bind it with a `ValidatingAdmissionPolicyBinding`, as in C21.)

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `maxUnavailable: 1` | Scales with replica count; always drainable when healthy | Slow drains for very large Deployments | Default for almost everything |
| `maxUnavailable: N%` | Faster drains for large stateless fleets | Capacity drops by N% during maintenance; needs headroom | Stateless services with 10+ replicas |
| `minAvailable: N` | Explicit floor (capacity or quorum) | Becomes un-drainable when replicas are scaled down to N | When the floor is the real requirement and replicas are fixed |
| No PDB, single replica | Upgrades never block | Brief downtime at each drain | Internal tools that tolerate a restart |
| `maxUnavailable: 0` plus a human process | Owner controls the moment of disruption | Blocks automation; depends on people responding | Rare: singletons that need a manual hand-over |
| `unhealthyPodEvictionPolicy: AlwaysAllow` | Crash-looping pods cannot block node maintenance | An unready-but-recovering pod may be evicted | Stateless services; not quorum members that are catching up |

### How the fix itself can fail

- **Ready before in-sync.** If the readiness probe reports true while a member is still replaying, the budget is satisfied on paper and the next eviction removes a second in-sync member. The probe must encode the application's notion of healthy membership.
- **Budget plus hard zone spread equals deadlock.** An evicted member that can only be scheduled into a zone with no capacity stays Pending; the budget then blocks all further drains. The upgrade must surge capacity in every zone first.
- **Autoscaler interaction.** A Horizontal Pod Autoscaler that scales a Deployment down to `minAvailable` makes the budget un-drainable. Prefer `maxUnavailable`.
- **Forced completion.** Managed upgrades and node provisioners have timeouts after which they may proceed regardless of budgets, or fail the upgrade (provider-specific; read your platform's behaviour and settings). Know which, and set the timeout deliberately. Karpenter's NodePool `terminationGracePeriod` is such an override.
- **Budgets do not cover involuntary loss.** A zone outage during the drain still takes a member. That is why spread and the reserve in the five-member row matter.
- **Graceful termination longer than the upgrade's patience.** A 120-second grace period times many pods times one node at a time makes upgrades long; that is acceptable, but the upgrade's overall deadline must account for it.

### Follow-ups

**1.** A PDB limits how many pods of a selected set may be down at once as a result of evictions requested through the Eviction API: drains, node autoscaler scale-down and consolidation, managed node upgrades, descheduling, and API-initiated evictions by other controllers. It does not protect against anything that bypasses that API: node or zone failure, kernel OOM kills, kubelet node-pressure evictions, spot reclaims that expire before draining completes, direct `kubectl delete pod`, or the workload's own rolling update (which is governed by the Deployment or StatefulSet update strategy). It also does not create capacity: it can only refuse.

**2.** From the fault tolerance: a group of n members tolerates f = floor((n − 1) / 2) failures. Voluntary disruptions must leave quorum intact with margin, so `maxUnavailable: 1` for three members and, by preference, also for five. Then make the budget meaningful: members on distinct nodes (required anti-affinity) and distinct zones (topology spread), since co-located members fail together regardless of budgets; readiness that reflects in-sync membership; a termination grace period long enough for leadership transfer; and `IfHealthyBudget` so an unready member that is catching up is not evicted. The StatefulSet's own rolling update handles one pod at a time and waits for readiness, which is the same rule applied to software upgrades.

**3.** With one replica and `minAvailable: 1`, allowed disruptions is permanently zero, and eviction has no "start a replacement first" semantics, so every request is refused. The right setup depends on what the workload needs. If it must stay available through maintenance, it needs at least two replicas and `maxUnavailable: 1`. If it is a true singleton that tolerates a short gap, remove the budget and let the drain restart it. If it is a singleton that needs a coordinated hand-over, keep a blocking budget only together with an agreed process and an alert, as the Kubernetes documentation itself suggests for single-instance stateful applications. What must not exist is a blocking budget nobody owns.

**4.** The budget counts healthy pods, and healthy means Ready. During a drain an evicted pod's replacement does not count until its readiness probe passes, so the budget paces the drain at the speed of real recovery, provided the probe is truthful. Two failure patterns follow. A probe that passes too early lets the drain run ahead of recovery. A workload that is already unhealthy (crash-looping, never Ready) has `currentHealthy` below `desiredHealthy`, so allowed disruptions is zero and, under the default `IfHealthyBudget` policy, even its broken pods cannot be evicted: a broken application blocks node maintenance. `AlwaysAllow` (stable since 1.31) permits eviction of running-but-unready pods regardless of the budget, which is the right setting for stateless workloads.

**5.** Preflight: list budgets with zero allowed disruptions, pods without controllers, and workloads with a single replica; fix or get sign-off before starting. Surge: bring up new-version nodes first (surge upgrade or a blue/green node pool), so evicted pods have somewhere to go in every zone. Batch: drain a bounded number of nodes concurrently, one zone at a time for quorum workloads, respecting budgets. Gate: between batches check cluster and service health (error rates, pending pods, quorum status) and stop automatically on regression. Bound: per-node drain timeouts that escalate to a human rather than force-delete; a schedule outside peak. Verify: version skew rules (control plane before nodes), soak the first batch for hours. With Karpenter, node replacement is drift-driven and paced by NodePool disruption budgets (C28).

### What a weak answer misses

- That drain waits for pod deletion, not replacement readiness; only a budget couples the two.
- That involuntary failures consume the same budget, which is desirable.
- That readiness must mean "in sync" for quorum members or the budget is fiction.
- That `minAvailable` equal to the replica count is un-drainable, and unhealthy pods block drains under the default eviction policy.
- That budgets do nothing for node crashes or kubelet evictions; spread and redundancy do.

Related: C24 (node-pressure eviction ignores budgets), C28 (consolidation and disruption budgets), C29 (involuntary node loss, StatefulSets), C32 (stateful systems during upgrades), C25 (rollout strategy), C19 (termination handling).

---

## C27 — The autoscaler reacts four minutes too late

### The 60-second answer

An autoscaler is a control loop, and its response time is the sum of every delay between "demand rose" and "a new pod serves requests": metric collection, the controller's sync period, scheduling, node provisioning, image pull, application start-up and readiness. For a JVM service on a cluster with no spare nodes that sum is three to five minutes whatever the settings, so a spike that doubles load in 60 seconds will always be served by the capacity that already exists. Three changes follow. First, scale on a signal that tracks demand: for an I/O-bound service CPU is the wrong signal because threads wait instead of burning CPU, so use requests per second or in-flight requests per pod, or queue depth for consumers. Second, stop the oscillation with a scale-down stabilisation window and rate-limited scale-down policies, and by removing start-up noise from the metric. Third, accept that reactive scaling cannot cover fast spikes: hold headroom (lower target utilisation, a higher minimum, placeholder pods that keep warm nodes), pre-scale for known peaks, cut start-up time, and shed load at the edge to bridge the gap.

### Mechanism from first principles

**The Horizontal Pod Autoscaler (HPA) loop.** Every 15 seconds (the controller's sync period) it reads the metric for each pod and computes

```
desiredReplicas = ceil( currentReplicas × currentMetricValue / targetMetricValue )
```

It does nothing if the ratio is within the tolerance (10% by default; configurable per HPA in recent versions), then applies the `behavior` rules: on scale-up, by default no stabilisation and at most the larger of +100% or +4 pods per 15 seconds; on scale-down, the highest recommendation of the last 300 seconds and up to 100% per 15 seconds. For CPU utilisation the "current value" is usage divided by the pods' CPU **request**, averaged over ready pods.

**Where four minutes go.**

```
t=0     load starts doubling (ramp over 60 s)
        |-- metric lag: kubelet/cAdvisor sample + metrics-server scrape (15 s; 60 s on
        |   old versions) + the rate window                               15-60 s
        |-- signal lag: CPU is the wrong signal here, so the threshold is crossed
        |   late or not at all (see below)                                 0-60+ s
        |-- HPA sync period                                                0-15 s
t~0:45  replicas raised; pods created
        |-- scheduling: seconds if nodes have room; otherwise Pending ->
        |   node autoscaler notices, cloud launches, node boots, joins,
        |   CNI and DaemonSets ready                                       60-180 s
t~2:45  pod bound to a node
        |-- image pull (1.8 GB image: about 90 s on a cold node, C18)      10-90 s
        |-- JVM and framework start-up, connection pools, warm-up         20-60 s
        |-- readiness: initialDelay + period × successThreshold, then
        |   endpoint and load-balancer registration                        5-30 s
t~4:00  first new pod takes traffic
```

Only the first 45 seconds or so belong to the HPA. The rest is infrastructure and application start-up, which no HPA setting changes.

**Why CPU fails for an I/O-bound service.** Each request spends, say, 5 ms on CPU and 195 ms waiting for a database. When load doubles, the downstream slows, threads block longer, the pool fills and requests queue. Latency goes from 200 ms to seconds while CPU per pod barely moves, because a waiting thread uses none. The saturated resource is concurrency (threads, connections), not CPU. A 70% CPU target may be crossed only when retries and garbage collection add CPU, long after users see timeouts.

**Why it oscillates between 12 and 30.** Work through the formula. With 12 pods and a burst (plus retries from timed-out clients) CPU reaches 175% of request: `ceil(12 × 175 / 70) = 30`. Eighteen new JVMs start; start-up and just-in-time compilation burn CPU, which reads as demand. Then the burst passes: the same work across 30 pods is 28% utilisation, and `ceil(30 × 28 / 70) = 12`. After the 300-second scale-down window the HPA removes 18 pods in one step (the default policy allows 100% per 15 seconds). At 12 pods the next burst repeats the cycle. Period: start-up time plus the stabilisation window, "every few minutes". The loop is unstable because the signal is noisy and non-linear in load, scale-up is unbounded and scale-down is a cliff.

### Diagnosis

1. **Read the autoscaler's own account.**

```bash
kubectl describe hpa orders
#  Metrics:  resource cpu on pods (as a percentage of request):  43% (215m) / 70%
#  Conditions: AbleToScale True ReadyForNewScale ; ScalingLimited False DesiredWithinRange
#  Events:  SuccessfulRescale  New size: 30; reason: cpu resource utilization above target
kubectl get hpa orders -o yaml | sed -n '/behavior/,/status/p'
```

2. **Measure each segment for one scale-up event** from timestamps you already have:

```bash
kubectl get pod orders-7d4b9-xyz12 -o json | jq -r '
  [.metadata.creationTimestamp,
   (.status.conditions[] | select(.type=="PodScheduled") | .lastTransitionTime),
   (.status.conditions[] | select(.type=="Initialized")  | .lastTransitionTime),
   (.status.conditions[] | select(.type=="Ready")        | .lastTransitionTime)] | @tsv'
kubectl get events --field-selector involvedObject.name=orders-7d4b9-xyz12 --sort-by=.lastTimestamp
#  FailedScheduling -> TriggeredScaleUp (or Nominated by Karpenter) -> Scheduled -> Pulling -> Pulled (in 1m28s) -> Started
```

Created to Scheduled is node provisioning; Scheduled to Started is image pull; Started to Ready is application start-up and probes.

3. **Show that CPU does not track load.** Plot together:

```promql
sum(rate(http_server_requests_seconds_count{app="orders"}[1m]))                      # demand
histogram_quantile(0.99, sum by (le) (rate(http_server_requests_seconds_bucket{app="orders"}[1m])))
sum(rate(container_cpu_usage_seconds_total{pod=~"orders-.*", container="app"}[1m]))
  / sum(kube_pod_container_resource_requests{pod=~"orders-.*", container="app", resource="cpu"})
sum(tomcat_threads_busy_threads{app="orders"}) / sum(tomcat_threads_config_max_threads{app="orders"})
```

Demand and latency rise together; CPU stays flat; busy threads hit 100%. That is the evidence for changing the metric.

4. **Show the oscillation.**

```promql
kube_horizontalpodautoscaler_status_desired_replicas{horizontalpodautoscaler="orders"}
kube_horizontalpodautoscaler_status_current_replicas{horizontalpodautoscaler="orders"}
```

A sawtooth with a period near 5–7 minutes, with CPU peaks aligned to pod start times, confirms the start-up feedback.

### Fix

**Immediate.** Raise `minReplicas` to cover the observed peak with margin (30 to 36), which removes both the lag and the oscillation at a cost, while the durable changes are made.

**Durable.**

Scale on demand per pod, keep CPU as a second guard, and shape both directions. The HPA takes the largest replica count proposed by any metric.

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: {name: orders}
spec:
  scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: orders}
  minReplicas: 16
  maxReplicas: 60
  metrics:
  - type: Pods
    pods:
      metric: {name: http_requests_per_second}      # exposed through a custom-metrics adapter
      target: {type: AverageValue, averageValue: "60"}   # a pod saturates near 100 rps: 40% headroom
  - type: Resource
    resource:
      name: cpu
      target: {type: Utilization, averageUtilization: 70}
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 0
      policies:
      - {type: Percent, value: 100, periodSeconds: 30}
      - {type: Pods, value: 8, periodSeconds: 30}
      selectPolicy: Max
    scaleDown:
      stabilizationWindowSeconds: 600               # act on the highest recommendation of 10 min
      policies:
      - {type: Percent, value: 10, periodSeconds: 60}   # shed at most 10% per minute
```

Queue-driven workers scale on backlog, not on their own CPU. KEDA (Kubernetes Event-driven Autoscaling) creates and feeds an HPA from external sources and can scale to zero; a cron trigger pre-scales for a known peak:

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: {name: invoice-worker}
spec:
  scaleTargetRef: {name: invoice-worker}
  minReplicaCount: 2
  maxReplicaCount: 80
  pollingInterval: 15
  cooldownPeriod: 300
  triggers:
  - type: aws-sqs-queue
    authenticationRef: {name: keda-aws}
    metadata:
      queueURL: https://sqs.eu-west-1.amazonaws.com/123456789012/invoices
      queueLength: "20"                # target messages per replica
      awsRegion: eu-west-1
  - type: cron
    metadata: {timezone: Europe/London, start: "45 8 * * 1-5", end: "30 10 * * 1-5", desiredReplicas: "40"}
```

Shorten the fixed delays: headroom nodes through low-priority placeholder pods (C28), smaller images and pre-pulled layers (C18), faster start-up (class-data sharing, lazy initialisation where safe, or checkpoint/restore), and a `startupProbe` so readiness can use a short period. Bridge the remainder with load shedding: a concurrency limit per pod that returns 429 or 503 with `Retry-After` when the queue exceeds what can be served within the deadline, so admitted requests succeed while capacity arrives.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Requests per second per pod | Proportional to demand; falls when replicas are added; stable loop | Needs a metrics adapter; per-pod capacity must be measured and kept current | Request-driven services |
| In-flight requests or busy-thread ratio | Tracks saturation directly, including slow downstreams | Scales out when a dependency is slow, which may not help | I/O-bound services with a concurrency ceiling |
| Queue depth or lag per replica (KEDA) | Scales on work waiting; scale to zero | Depth alone ignores processing rate; ceiling needed to protect downstreams | Consumers and batch workers |
| Latency as the metric | Close to user experience | Non-linear, does not fall predictably with replicas; feedback is unstable | Avoid as a primary signal; use as an alert |
| Lower utilisation target / higher minimum | Capacity already running when the spike comes | Permanent cost proportional to headroom | Spiky traffic with tight latency objectives |
| Scheduled or predictive pre-scaling | Capacity ready before known peaks | Misses unplanned spikes; schedules rot | Daily and campaign peaks |
| Placeholder pods and warm nodes | Removes node provisioning (1–3 min) from the path | Pays for idle nodes | When Pending-to-Scheduled dominates the delay |
| Load shedding | Protects admitted requests; prevents collapse | Some requests rejected | Always, as the bridge and the last line of defence |

### How the fix itself can fail

- **The custom-metric pipeline becomes a dependency.** If the adapter or Prometheus is down, the HPA cannot compute that metric; it will not scale down on missing data, but it will not scale up on that metric either. Keep the CPU metric as a second input and alert on the HPA condition `ScalingActive=False`.
- **Wrong per-pod target.** If a release makes each request twice as expensive, 60 rps per pod is no longer 60% of capacity. Re-derive the target from load tests in the release process, and keep CPU as the guard.
- **Scaling out against a slow dependency.** More pods mean more connections into a database that is already the bottleneck (S17). Cap `maxReplicas` by what downstreams can take and use concurrency limits.
- **Retry amplification distorts a demand metric.** Client retries inflate requests per second during an incident and drive scale-out further. Measure admitted requests, and bound retries at the callers.
- **Slow scale-down costs money and hides leaks of capacity.** A 10-minute window at 10% per minute is deliberate; review cost per request rather than shortening it reflexively.
- **Scale to zero means a cold start** on the first message. Use it for workers where minutes of delay are acceptable, not on request paths.
- **Rollouts and HPA.** Do not set `spec.replicas` in manifests managed by continuous delivery when an HPA owns it, or every deploy resets the count.

### Follow-ups

**1.** Roughly: 15–60 seconds for the metric to reflect the load (sampling, scrape and rate window), up to 15 seconds for the HPA sync, 60–180 seconds for node provisioning if no node has room (seconds if one does), 10–90 seconds to pull the image, 20–60 seconds for the JVM and framework to start, and 5–30 seconds for probes and load-balancer registration. That sums to about four minutes, of which the HPA accounts for under one. In this scenario there is an extra hidden term: CPU did not rise with load, so the trigger itself was late. The measurements in the diagnosis section give the real split for the service, and they tell you which term to attack first.

**2.** One that is proportional to demand and that drops when replicas are added. For request-driven services: requests per second per pod against a measured per-pod capacity, or concurrency (in-flight requests, busy threads over maximum) when the limit is waiting rather than computing. For queue consumers: backlog per replica, ideally expressed as time (backlog divided by processing rate, or age of the oldest message), since a depth of 10,000 means different things at different throughput. For stream consumers: lag per partition, remembering that replicas beyond the partition count add nothing. Latency is a symptom that many causes share, so I alert on it and do not scale on it.

**3.** The stabilisation window makes the controller act on the most conservative of its recent recommendations: for scale-down, the highest replica count proposed within the window, so a brief dip does not remove capacity that the next burst needs. Policies limit the rate of change per period, in pods or percent, and `selectPolicy` chooses the larger (`Max`), the smaller (`Min`) or disables a direction. The stable shape is asymmetric: scale up quickly and without a window, scale down slowly in small steps. Combined with the tolerance band and a metric that excludes start-up noise (the controller already ignores CPU samples from pods in their first minutes and treats not-yet-ready pods conservatively), that removes the sawtooth.

**4.** With capacity that exists before the spike and with admission control. Headroom: run at a utilisation target low enough that a doubling fits (target 50% covers ×2 exactly, with nothing to spare), or a minimum replica count sized for the fast part of the spike. Warm infrastructure: placeholder pods holding spare nodes, images already on those nodes. Anticipation: scheduled scaling for known peaks, and scaling on a leading indicator from upstream (queue arrivals, the gateway's request rate). Faster units: cut start-up from a minute to seconds. And for everything else: shed or queue excess at the edge, degrade optional features, and make clients back off (N17 shows the same problem at region scale).

**5.** They form a feedback loop. The HPA's CPU utilisation is usage divided by request. The Vertical Pod Autoscaler (VPA) changes the request. When VPA raises requests, utilisation falls and the HPA removes replicas; usage per pod then rises, VPA raises requests again, and the workload drifts toward few large pods, with VPA evicting pods to apply each change (or resizing in place on recent versions). Do not let both control the same resource. Workable combinations: HPA on a custom or external metric with VPA on CPU and memory; HPA on CPU with VPA restricted to memory through `controlledResources`; or VPA in recommendation mode only, feeding the right-sizing process from C22.

### What a weak answer misses

- That most of the delay is node provisioning, image pull and start-up, outside the HPA's control.
- That CPU utilisation is relative to requests and is the wrong signal for a service limited by waiting.
- The arithmetic of the oscillation: start-up CPU and a 100% scale-down step after the window.
- That reactive scaling cannot meet a 60-second doubling; headroom and load shedding are part of the design, not a fallback.
- That adding replicas can overload a shared downstream.

Related: C18 (image size and pull time), C22 (Pending pods and node groups), C23 (start-up under CPU limits), C28 (warm capacity and node provisioning), C25 (autoscaling during rollouts), S17 (connection pools under scale-out), N17 (load shifting faster than capacity), J20 (JVM in containers).

---

## C28 — Spot capacity vanished and the node autoscaler made it worse

### The 60-second answer

Spot capacity is sold per pool, where a pool is one instance type in one availability zone, and reclaims are correlated within a pool. Seventy percent of the cluster on one type therefore means up to seventy percent can disappear together; here 30% went in two minutes. Replacement took five minutes because the autoscaler asked the same exhausted pools for the same type. The design has four parts. An on-demand base sized so that the service still meets its minimum objective with all spot gone. Spot spread over many instance types, sizes and zones, allocated by a price-and-capacity-aware strategy, so one reclaim event removes a small slice. Interruption handling that turns the two-minute notice into a cordon, a graceful drain and an early replacement. And warm headroom, held by low-priority placeholder pods, so displaced pods reschedule in seconds. Consolidation is a separate, self-inflicted disruption: it is valuable for cost but it must be budgeted, scheduled outside peak, and blocked for workloads that should not be moved.

### Mechanism from first principles

**Spot pools and correlation.** The provider reclaims spot instances when it needs the capacity for on-demand customers. Demand for `m5.2xlarge` in zone A is one pool; `m5.2xlarge` in zone B is another; `m6i.2xlarge` in zone A is a third. Interruptions cluster by pool.

```
100 nodes, 70 spot, all m5.2xlarge, 3 zones  -> 3 pools, about 23 nodes each

One pool reclaimed, plus part of a second:  30 nodes gone in 2 minutes  = 30% of the cluster
Same 70 spot nodes over 15 types × 3 zones  -> 45 pools, 1-2 nodes each
One pool reclaimed:                          2 nodes gone               =  2% of the cluster
```

**The interruption timeline.**

```
t-?      rebalance recommendation (elevated risk; may arrive before, with, or not at all)
t=0      interruption notice: instance metadata + EventBridge event; 120 s to termination
t=0-10   handler cordons the node and starts evicting pods; replacement node requested
t=10-110 pods get SIGTERM, deregister, finish in-flight work  (grace period must fit)
t=120    instance terminated; anything still running is killed
t=60-300 replacement capacity: seconds if warm headroom exists, 1-3 min for a new node
         in a healthy pool, longer if the request targets the exhausted pool
```

Without a handler, nothing happens at t=0. The node vanishes at t=120, pods die without a graceful stop, and Kubernetes notices only through the node-failure path (C29).

**Why replacement took five minutes.** A node group with one instance type has nowhere else to go: the request for more `m5.2xlarge` fails or waits (`InsufficientInstanceCapacity`), the autoscaler backs off, and only then tries another group, if one exists. Add boot, join, image pull and start-up (C27), and five minutes is typical.

**What consolidation does.** A provisioner such as Karpenter continuously asks: can the pods on this node fit elsewhere, or on a cheaper node? If so, it cordons the node, evicts the pods and deletes it. Each such decision is a voluntary disruption: it honours PodDisruptionBudgets (C26), but every moved pod restarts, with cold caches and a JVM warm-up. During peak, utilisation shifts minute by minute, so the bin-packing answer keeps changing and pods are moved repeatedly. With spot, a second effect: optimising purely for price moves pods onto the cheapest pools, which are often the most contended.

**Sizing the on-demand base.** Decide the minimum the business must keep serving if all spot is lost for 15 minutes, for example 60% of peak traffic with degraded features. If peak needs 100 nodes, the base is 60 on-demand (covered by savings plans or reservations, which narrows the price gap) and spot carries the remaining 40 plus batch. Then check the reclaim case: losing the largest plausible correlated slice of spot (with 45 pools, a few percent; with a zone-wide event, a third of spot, about 13 nodes) must fit inside headroom plus what the autoscaler can replace before objectives are breached.

### Diagnosis

1. **Capacity concentration.**

```bash
kubectl get nodes -L karpenter.sh/capacity-type,node.kubernetes.io/instance-type,topology.kubernetes.io/zone --no-headers \
  | awk '{print $6, $7, $8}' | sort | uniq -c | sort -rn
#  23 spot m5.2xlarge eu-west-1a
#  24 spot m5.2xlarge eu-west-1b
#  23 spot m5.2xlarge eu-west-1c
#  30 on-demand m5.2xlarge ...
```

(On managed node groups the label is `eks.amazonaws.com/capacityType`.)

2. **What the reclaim looked like.** EventBridge events with detail type `EC2 Spot Instance Interruption Warning` and `EC2 Instance Rebalance Recommendation`; in the cluster:

```bash
kubectl get events -A --sort-by=.lastTimestamp | grep -i -E 'interrupt|NodeNotReady|Disrupt|Evict' | tail -40
kubectl get nodeclaims -o wide                      # Karpenter: what was requested and what launched
kubectl -n kube-system logs deploy/karpenter | grep -i -E 'interruption|insufficient capacity|disrupting'
```

Were pods terminated gracefully (events `Killing` with a normal exit) or did nodes go `NotReady` with pods lost? The second means the notice was not handled.

3. **Time to replace.** For pods displaced by the event: creation to `PodScheduled` to `Ready` (same method as C27). Pending pods over time:

```promql
sum(kube_pod_status_phase{phase="Pending"})
count(kube_node_info)
```

4. **Consolidation churn.** Count voluntary disruptions per hour against traffic. Karpenter publishes disruption counters (metric names have changed between releases; check your version's metrics reference) and writes events on the node and NodeClaim such as `DisruptionTerminating`. Container restarts caused by moves show up as new pods rather than restarts:

```promql
count(time() - kube_pod_created{namespace="prod"} < 3600)   # pods created in the last hour; compare peak with quiet hours
```

5. **Who cannot tolerate two minutes.** List `terminationGracePeriodSeconds` above 100, single-replica workloads, quorum members and pods with ReadWriteOnce volumes that are currently on spot nodes.

### Fix

**Immediate.** Add instance types and zones to the spot configuration; raise the on-demand share for the critical tier; switch consolidation to empty nodes only, or block it during business hours.

**Durable.** Two Karpenter NodePools: a diversified spot pool that is preferred, and an on-demand pool.

```yaml
apiVersion: karpenter.sh/v1
kind: NodePool
metadata: {name: spot-general}
spec:
  weight: 50                                   # preferred over on-demand for pods that allow spot
  template:
    spec:
      nodeClassRef: {group: karpenter.k8s.aws, kind: EC2NodeClass, name: default}
      expireAfter: 720h
      requirements:
      - {key: karpenter.sh/capacity-type, operator: In, values: ["spot"]}
      - {key: karpenter.k8s.aws/instance-category, operator: In, values: ["c", "m", "r"]}
      - {key: karpenter.k8s.aws/instance-generation, operator: Gt, values: ["4"]}
      - {key: karpenter.k8s.aws/instance-cpu, operator: In, values: ["4", "8", "16"]}
      - {key: kubernetes.io/arch, operator: In, values: ["amd64"]}
      - {key: topology.kubernetes.io/zone, operator: In, values: ["eu-west-1a", "eu-west-1b", "eu-west-1c"]}
  limits: {cpu: "1200"}
  disruption:
    consolidationPolicy: WhenEmptyOrUnderutilized
    consolidateAfter: 10m                      # let nodes settle before judging them
    budgets:
    - nodes: "10%"                             # at most 10% of this pool disrupted at once
    - nodes: "0"                               # no cost-driven moves during peak (schedule is UTC)
      schedule: "0 7 * * mon-fri"
      duration: 12h
      reasons: ["Underutilized"]
```

The on-demand pool has the same shape with `values: ["on-demand"]`, a lower weight, `consolidationPolicy: WhenEmpty`, and a taint or label that critical workloads select. Karpenter launches through a fleet request across all matching types with a price-capacity-optimised strategy for spot, so breadth of requirements is what buys resilience. Enable native interruption handling by giving Karpenter the SQS queue that receives the EventBridge events (the `--interruption-queue` setting, `settings.interruptionQueue` in the Helm chart). With Cluster Autoscaler and node groups, the equivalents are mixed-instance groups with many types, the `price-capacity-optimized` allocation strategy, capacity rebalancing, and the AWS Node Termination Handler in queue-processor mode.

Place workloads deliberately, and spread across capacity types so a spot event cannot take every replica:

```yaml
# critical service: half or more of replicas always on on-demand
topologySpreadConstraints:
- {maxSkew: 1, topologyKey: karpenter.sh/capacity-type, whenUnsatisfiable: DoNotSchedule,
   labelSelector: {matchLabels: {app: checkout}}}
- {maxSkew: 1, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: DoNotSchedule,
   labelSelector: {matchLabels: {app: checkout}}}
terminationGracePeriodSeconds: 60              # must finish well inside the 120 s notice
```

```yaml
# a job that must not be moved by consolidation
metadata:
  annotations: {karpenter.sh/do-not-disrupt: "true"}
```

Warm headroom with placeholder pods that any real pod preempts:

```yaml
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: overprovisioning}
value: -10
globalDefault: false
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: headroom, namespace: kube-system}
spec:
  replicas: 10                                 # 10 × 4 vCPU = 40 vCPU of instant capacity
  selector: {matchLabels: {app: headroom}}
  template:
    metadata: {labels: {app: headroom}}
    spec:
      priorityClassName: overprovisioning
      terminationGracePeriodSeconds: 0
      containers:
      - name: pause
        image: registry.k8s.io/pause:3.10
        resources: {requests: {cpu: "4", memory: 8Gi}}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Diversified spot (15+ types, 3 zones) | Small, uncorrelated reclaims; deeper capacity | Heterogeneous nodes: varying CPU speed and pod density; harder capacity maths | Any spot use |
| On-demand base with commitments | Guaranteed floor of service | Higher unit cost on the base | Always, sized by minimum objective |
| All spot | Lowest cost | Availability tied to the spot market | Batch, CI, fault-tolerant pipelines |
| Placeholder headroom | Seconds to reschedule instead of minutes | Pays for idle capacity (size × price) | Latency-sensitive services, frequent spikes |
| Consolidation, underutilised nodes | Large savings from bin-packing and cheaper types | Pod restarts; churn at peak if unbudgeted | Off-peak windows, stateless workloads |
| Consolidation, empty nodes only | Removes waste with no pod movement | Leaves fragmentation and stranded capacity | Stateful pools; during business hours |
| `do-not-disrupt` on pods | Protects long jobs and fragile pods | Pins nodes; blocks drift and patch rollouts if overused | Jobs with bounded duration; sparingly |

### How the fix itself can fail

- **Diversity on paper only.** Requirements that look broad can collapse to two or three types once pod sizes, architecture and zone constraints are applied. Check how many types and pools recent NodeClaims actually drew from.
- **Heterogeneous nodes break assumptions.** One "CPU" differs across generations; DaemonSet overhead weighs more on small nodes; maximum pods per node differs by type (C17). Size requests from the slowest allowed type.
- **Placeholder pods on the wrong nodes.** If they land on spot nodes, the headroom disappears in the same event. Pin part of the headroom to on-demand capacity and spread it across zones.
- **Preemption cascades.** Placeholder eviction is instant, but the replacement node for the placeholders takes minutes; a second spike inside that window finds no headroom. Size for the largest burst within one provisioning time.
- **Two interruption handlers.** Running the Node Termination Handler and Karpenter's handler for the same nodes makes them fight over cordon and drain. Use one.
- **Blocking budgets too tightly.** `nodes: "0"` without a `reasons` filter also blocks drift, so security patches and expiry stall. Restrict the block to `Underutilized` and keep a window where everything is allowed.
- **Graceful stop longer than the notice.** Any pod needing more than about 100 seconds is killed mid-work on spot. Enforce a maximum grace period for spot-tolerant workloads and keep the rest on on-demand.
- **Fallback storm.** When spot is exhausted region-wide, everything falls back to on-demand at once and may hit account quotas. Raise quotas ahead of need and alert on fallback.

### Follow-ups

**1.** Across every dimension that defines a pool: instance family (compute, general, memory), generation, size (the same workload often fits 4, 8 and 16 vCPU nodes), and all zones. Aim for a few dozen pools; Karpenter documents a minimum of 15 instance types of flexibility for its spot-to-spot consolidation, which is a reasonable floor in general. Let the allocation strategy pick by available capacity as well as price (`price-capacity-optimized`) instead of lowest price, which chases the most contended pools. Keep architecture as a dimension if images are multi-arch (C21). Then verify with the provider's placement-score tooling and with your own interruption history which pools are actually deep.

**2.** On spot: stateless, replicated services whose replicas start quickly and stop within about a minute; idempotent batch and CI jobs, ideally checkpointed; stream and queue consumers with at-least-once handling. Not on spot, or only a minority of replicas: quorum members and databases; singletons; anything with a long drain or expensive warm-up; pods with zonal ReadWriteOnce volumes; long jobs that cannot checkpoint; and the cluster's own critical add-ons (DNS, ingress controllers, the autoscaler itself). For customer-facing services I split replicas so that the on-demand share alone meets the minimum objective.

**3.** Subscribe to the notice centrally (EventBridge to a queue read by the provisioner or the termination handler) rather than relying on each node to poll its metadata. On notice: cordon so nothing new lands, start a replacement immediately, and evict pods through the Eviction API so budgets and graceful termination apply. The pod side must cooperate: handle SIGTERM (C19), fail readiness and deregister from load balancers first, finish or hand back in-flight work, and fit inside a grace period comfortably shorter than 120 seconds. Treat the rebalance recommendation as an earlier, softer signal: start the replacement then, drain when it is ready. And test it with fault injection, because the handler that has never fired is the one that fails.

**4.** Three layers. Placeholder pods with negative priority reserve real, running nodes; a real pod preempts them in seconds, and the evicted placeholders go Pending, which makes the autoscaler buy the next node in the background. Size them from the largest spike or reclaim you want to absorb within one provisioning time, and distribute across zones. Second, scale-out headroom inside workloads: utilisation targets that leave room (C27). Third, reduce what a new node costs in time: small images, images cached in the node image, fast node bootstrap. Headroom is an explicit budget line: 10 placeholders of 4 vCPU is 40 vCPU paid for doing nothing, justified against the cost of four minutes of degraded service.

**5.** By saying when, how much and what. When: a schedule that forbids cost-driven disruption during peak and allows it in a nightly window. How much: a disruption budget as a percentage of nodes at a time, plus `consolidateAfter` so young nodes are left alone. What: PodDisruptionBudgets on every workload so moves respect availability; `karpenter.sh/do-not-disrupt` on pods or nodes that must not be moved; empty-only consolidation for stateful pools. Keep the necessary disruption flowing: drift for image and configuration changes and node expiry are how nodes get patched, so they need their own, wider budget. With Cluster Autoscaler the same intent is expressed with `--scale-down-utilization-threshold`, `--scale-down-unneeded-time` and the `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` pod annotation.

### What a weak answer misses

- That spot risk is per pool (type × zone) and correlated, so diversity is the main control.
- That the on-demand base is sized from a business minimum, not a round percentage.
- That consolidation is voluntary disruption the platform inflicts on itself and needs budgets and schedules.
- That the two-minute notice is useless unless pods terminate gracefully within it and replacements start immediately.
- That headroom must not sit on the same capacity that is being reclaimed.

Related: C26 (disruption budgets and drains), C27 (scale-up delays), C29 (unhandled node loss), C22 (node groups and scheduling constraints), C19 (SIGTERM handling), C21 (multi-arch images), C17 (per-node pod limits), C18 (image pull time).

---

## C29 — A node died and its pods did not come back for five minutes

### The 60-second answer

Kubernetes cannot tell a dead node from an unreachable one, so it waits, and the waits are defaults you can read off. The kubelet renews a lease every 10 seconds. After the node-monitor grace period (50 seconds on current versions, 40 on older ones) the node controller marks the node `Unknown`, taints it `node.kubernetes.io/unreachable` and marks its pods not ready, which removes them from Service endpoints. Every pod carries a default toleration for that taint of 300 seconds, so only after about five more minutes are the pods deleted and replacements created by their ReplicaSets. Deletion is only a request: the kubelet that must confirm it is unreachable, so the old pods sit in `Terminating`. For a Deployment that does not matter. A StatefulSet promises at most one pod per identity, so it will not create `db-0` again until the old `db-0` is confirmed gone, and its ReadWriteOnce volume stays attached to the lost node for the same reason: the old pod might still be running and writing. Someone or something must fence the node first. The design answer is not to shave these timers but to make them irrelevant: enough replicas across nodes and zones, clients that fail over in seconds, and application-level replication for state.

### Mechanism from first principles

**The timeline for a Deployment pod, with default timers.**

```
t=0        node loses network. The kubelet and containers KEEP RUNNING on the node.
t=0..10 s  last successful lease renewal (kubelet renews every 10 s)
t~50 s     node controller (checks every 5 s) sees no renewal for node-monitor-grace-period:
             - Node Ready condition -> Unknown
             - taints: node.kubernetes.io/unreachable:NoSchedule and :NoExecute
             - pods on the node marked Ready=False -> removed from EndpointSlices
           >>> traffic stops going to the lost pods here, at about 50 s <<<
t~350 s    default toleration (tolerationSeconds: 300) expires:
             - taint-eviction controller deletes the pods (sets deletionTimestamp)
             - pods show Terminating; nobody can confirm, the kubelet is unreachable
             - ReplicaSet no longer counts them, creates replacements at once
t~350 s +  scheduling, image pull, start-up, readiness (C27): 30 s to several minutes
t~6-8 min  capacity restored
```

Two different outages hide in this timeline. Requests are sent to dead pods for about 50 seconds (less if a load balancer or mesh has its own faster health checks). Capacity is reduced for six to eight minutes. Which one hurts depends on whether the remaining replicas can carry the load.

**Why wait at all.** From the control plane, a crashed node, a partitioned node and an overloaded kubelet look identical: silence. Acting quickly on silence is dangerous in bulk. If a network blip between the control plane and one zone caused immediate eviction, every pod in that zone would be recreated elsewhere while the originals were still running fine. The node controller therefore also rate-limits evictions (`--node-eviction-rate`, default 0.1 nodes per second) and slows down or stops when a large fraction of a zone is unhealthy (`--unhealthy-zone-threshold`, default 0.55); if every node in the cluster looks unhealthy it assumes the fault is its own connectivity and evicts nothing.

**Where the 300 seconds come from.** An admission plugin adds two tolerations to every pod that does not declare its own:

```yaml
tolerations:
- {key: node.kubernetes.io/not-ready,   operator: Exists, effect: NoExecute, tolerationSeconds: 300}
- {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: 300}
```

DaemonSet pods get the same tolerations with no time limit, so they are never evicted for this reason.

**Why the StatefulSet pod was never replaced.** A Deployment's pods are interchangeable; one too many for a while is harmless. A StatefulSet pod has an identity: a stable name, a stable network identity, its own PersistentVolumeClaim. The controller's guarantee is at most one pod per identity at any time. The object `db-0` still exists (with a deletion timestamp, waiting for a kubelet that cannot answer), so the controller will not create another `db-0`. If it did and the old node was merely partitioned, two processes would believe they are `db-0`: two writers to one dataset, or two members claiming one seat in a quorum. Kubernetes has no way to power off the node, so it refuses to guess.

**Why the volume would not attach.** A ReadWriteOnce block volume may be attached to one node. Attachment is tracked in a `VolumeAttachment` object and performed by the attach-detach controller through the storage driver. The controller detaches only when it knows the volume is no longer in use on the old node; while the old pod exists and the kubelet cannot confirm unmount, it does not. Once the pod object is gone and the node is still unhealthy, it waits a maximum unmount time of about six minutes and then force-detaches (unless force detach is disabled with `--disable-force-detach-on-timeout`). Until then a replacement pod on another node shows `Multi-Attach error for volume ... Volume is already exclusively attached to one node`.

**When it resolves by itself.** If the instance was actually terminated, the cloud controller notices that the machine no longer exists and deletes the Node object; pods bound to a missing node are garbage-collected, and both StatefulSet and volume recover without help. A partition or a hung machine that still exists in the cloud gets no such shortcut. That was the scenario here.

### Diagnosis

1. **Node state and timing.**

```bash
kubectl get nodes
#  ip-10-0-3-17.eu-west-1.compute.internal   NotReady   <none>   41d   v1.33.4
kubectl describe node ip-10-0-3-17.eu-west-1.compute.internal | sed -n '/Taints/,/Unschedulable/p;/Conditions/,/Addresses/p'
#  Taints: node.kubernetes.io/unreachable:NoExecute
#          node.kubernetes.io/unreachable:NoSchedule
#  Ready   Unknown   ...   NodeStatusUnknown   Kubelet stopped posting node status.
kubectl get lease -n kube-node-lease ip-10-0-3-17.eu-west-1.compute.internal -o jsonpath='{.spec.renewTime}{"\n"}'
```

The lease's `renewTime` is t=0; the condition's `lastTransitionTime` is t≈50 s.

2. **Pods on the node and their tolerations.**

```bash
kubectl get pods -A -o wide --field-selector spec.nodeName=ip-10-0-3-17.eu-west-1.compute.internal
#  prod   orders-7d4b9-xyz12   1/1   Terminating   0   3d
#  data   db-0                 1/1   Terminating   0   12d
kubectl get pod db-0 -n data -o jsonpath='{.metadata.deletionTimestamp}{"\n"}{.spec.tolerations}{"\n"}'
kubectl get events -A --field-selector reason=TaintManagerEviction --sort-by=.lastTimestamp | tail
```

3. **StatefulSet and volume.**

```bash
kubectl get statefulset db -n data            # READY 2/3, no new pod being created
kubectl get volumeattachment | grep ip-10-0-3-17
kubectl describe pod db-0 -n data | grep -A3 -i 'multi-attach\|FailedAttachVolume'
```

4. **Is the machine really dead?** This is the question the control plane cannot answer and the operator must: the cloud API's instance state and status checks, console output, or out-of-band management. Do not fence on the basis of `NotReady` alone.

5. **How long were users affected?** Error rate and latency from t=0 to t≈50 s (requests to dead endpoints), and saturation of the surviving replicas afterwards. Alert that would have fired:

```promql
kube_node_status_condition{condition="Ready", status="true"} == 0
```

### Fix

**Immediate, for the stuck stateful pod.** First confirm that the node is powered off or terminated (terminating the instance is the simplest fencing in a cloud). Then tell Kubernetes with the out-of-service taint (non-graceful node shutdown handling, stable since 1.28):

```bash
aws ec2 terminate-instances --instance-ids i-0abc123def4567890          # fence
kubectl taint nodes ip-10-0-3-17.eu-west-1.compute.internal \
  node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
# pods on the node are force-deleted, VolumeAttachments are removed, db-0 is recreated elsewhere
kubectl taint nodes ip-10-0-3-17.eu-west-1.compute.internal \
  node.kubernetes.io/out-of-service=nodeshutdown:NoExecute-             # after recovery, if the node returns
```

The older equivalent, `kubectl delete pod db-0 -n data --grace-period=0 --force`, removes the API object without fencing anything. It is safe only if you have independently made sure the old process cannot be running.

**Durable.**

Shorter tolerations for stateless services that restart cheaply, set per workload, not cluster-wide:

```yaml
spec:
  template:
    spec:
      tolerations:
      - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: 30}
      - {key: node.kubernetes.io/not-ready,   operator: Exists, effect: NoExecute, tolerationSeconds: 30}
```

Replacement then begins at about 50 + 30 = 80 seconds instead of 350.

Redundancy so the timers do not matter:

```yaml
spec:
  replicas: 6                                   # N+2: one node and one more can be lost at peak
  template:
    spec:
      topologySpreadConstraints:
      - {maxSkew: 1, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: DoNotSchedule,
         labelSelector: {matchLabels: {app: orders}}}
      - {maxSkew: 1, topologyKey: kubernetes.io/hostname, whenUnsatisfiable: ScheduleAnyway,
         labelSelector: {matchLabels: {app: orders}}}
```

Automatic fencing: node auto-repair (managed node groups' repair feature, Karpenter's node repair, or a node health controller) that terminates an instance after it has been unhealthy for a set time. Termination both fences the node and triggers the Node-object deletion path, so stateful pods recover without a human. Graceful node shutdown on the kubelet (`shutdownGracePeriod`) covers planned power-offs.

Faster failure detection in the data path than in the control plane: client timeouts and retries to another replica, load-balancer health checks every few seconds, outlier detection in a mesh, so the 50-second window shrinks to a few seconds for callers.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Default 300 s toleration | Rides out transient partitions and kubelet restarts with no churn | Five minutes of reduced capacity per node loss | Stateful pods; expensive-to-start workloads |
| 30–60 s toleration per workload | Replacement starts in about 1.5 minutes | Reschedules on every short blip; duplicates run during a partition | Stateless services behind a Service |
| Lower `node-monitor-grace-period` | Faster detection for everything | False `NotReady` under control-plane load; not settable on most managed control planes | Rarely; self-managed clusters with good reason |
| Over-provisioned replicas (N+1, N+2) | Node loss costs nothing visible | Steady cost of spare replicas | Any service with an availability objective |
| Node auto-repair with termination | Automatic fencing; stateful recovery without paging | A wrong health signal kills a healthy node | Cloud clusters; with rate limits |
| Manual out-of-service taint | Human confirms before two writers become possible | Minutes to hours of waiting for a person | Fragile stateful systems, bare metal |
| Application-level replication and failover | Recovery in seconds, independent of pod rescheduling | Operational complexity of the data system | All databases and quorum services (C32) |

### How the fix itself can fail

- **Short tolerations plus a control-plane or network blip** recreate every affected pod while the originals still run. For stateless pods that is wasteful; for a singleton consumer or a scheduler it means two active instances. Singletons need leader election with fencing, not a toleration.
- **Mass rescheduling overloads the survivors.** A zone partition with 30-second tolerations moves a third of the cluster's pods at once: image pulls, connection storms, cold caches. The controller's zone rate limits help; capacity headroom is the real guard.
- **Forcing deletion without fencing** is how data gets corrupted: the old pod on a partitioned node keeps writing to an attached volume, or keeps its quorum seat, while the new one starts. Always fence first.
- **Auto-repair on a bad signal.** A kubelet bug or a certificate expiry that makes all nodes `NotReady` must not lead to terminating all nodes. Cap repairs per interval and stop when many nodes are unhealthy at once.
- **The out-of-service taint left in place** on a node that comes back keeps evicting everything from it. Removing it is part of the runbook.
- **Force detach disabled.** With `--disable-force-detach-on-timeout` set, volumes never detach from an unhealthy node on a timer; the out-of-service procedure becomes mandatory. Know which mode your cluster is in.

### Follow-ups

**1.** The kubelet renews its Lease every 10 seconds. The node controller checks every 5 seconds (`--node-monitor-period`); after `--node-monitor-grace-period` without a renewal (50 seconds by default on current releases; 40 seconds on older ones, so check your version) it sets `Ready` to `Unknown` and adds the `node.kubernetes.io/unreachable` taints. For a kubelet that reports itself unhealthy the taint is `node.kubernetes.io/not-ready`. The pods are marked not ready and leave the endpoints. Pods tolerate the `NoExecute` taint for `tolerationSeconds`, 300 by default; then the taint-eviction controller deletes them and their workload controllers create replacements, which still have to be scheduled, pulled and started. End to end: about six minutes to a replacement pod being created, plus start-up.

**2.** The supported lever is per-pod `tolerationSeconds` for the two taints; 30 to 60 seconds is reasonable for stateless services. Cluster-wide, the API server's defaults for those tolerations and the node-monitor grace period can be lowered on self-managed control planes. In the data path, faster health checks at the load balancer or mesh cut the first 50 seconds. The risks are false positives and their consequences: brief partitions, kubelet restarts and control-plane slowness trigger evictions; rescheduling storms hit the remaining nodes; and during a real partition the old pods keep running, so two copies exist. I shorten tolerations only for workloads where a duplicate is harmless and start-up is cheap.

**3.** Because its contract is at-most-one pod per ordinal identity, and it has no proof the old pod stopped. The pod object remains until the kubelet confirms termination, the Node object is deleted, or an administrator asserts that the node is out of service. Creating a second `db-0` on a guess would risk two writers on the same volume or two members with the same identity in a replicated system, which is far worse than being one member short. So the StatefulSet trades availability for safety, and leaves the fencing decision to something that can actually verify or enforce it: a cloud termination, a power controller, or a human.

**4.** It stays attached to the unreachable node. The attach-detach controller will not detach a volume it believes is still mounted, since the kubelet has not reported unmount. Once the pod is removed from the API, the controller waits for confirmation up to about six minutes and then force-detaches, unless that behaviour is disabled; the out-of-service taint makes detach immediate. Only then can the volume attach to the new node and the replacement pod start. For zonal volumes the replacement must also land in the same zone (C22). Access mode `ReadWriteOncePod` tightens the guarantee to a single pod, but does not change the detach sequence.

**5.** Assume a node can vanish at any time and that the platform takes minutes to react. Run enough replicas, spread across nodes and zones, that the loss of one node leaves capacity for peak load, so rescheduling is restoring margin rather than restoring service. Make callers resilient to the first tens of seconds: connection and request timeouts, retries to a different replica for idempotent calls, load-balancer health checks faster than the control plane. For state, do not rely on a pod and its disk moving: replicate at the application level with the system's own failure detection and election, which recovers in seconds and treats pod replacement as repair of redundancy. For singletons, use leases with fencing tokens so that a second instance is harmless. Then prove it by killing nodes regularly.

### What a weak answer misses

- The two phases: endpoints are updated at about 50 seconds, pods are replaced after about 350.
- That the containers on a partitioned node are still running, which is the whole reason for caution.
- That `Terminating` on an unreachable node means "deletion requested, unconfirmed", and that force delete without fencing risks two writers.
- The out-of-service taint and node auto-repair as the proper ways to fence and unblock stateful pods and volumes.
- That tuning timers is secondary to redundancy and client-side failover.

Related: C26 (voluntary disruption, quorum budgets), C28 (unhandled spot loss follows this path), C32 (databases on Kubernetes), C31 (what works without the control plane), C22 (zonal volumes), C27 (time to start a replacement), N02 (health checks and endpoint removal).

---

## C30 — A batch namespace starved production

### The 60-second answer

A namespace is a naming and policy scope, not an isolation boundary. By default every namespace draws from the same nodes, the same scheduler queue, the same API server and the same flat pod network, which is exactly what failed here three ways: 3,000 batch pods took the compute, their churn took the control plane, and one of them could reach everyone's services. Multi-tenancy on a shared cluster is therefore a set of explicit layers. For compute: a `ResourceQuota` and `LimitRange` per namespace so no tenant can reserve more than its share, and `PriorityClass` tiers so production preempts batch instead of waiting behind it. For the control plane: object-count quotas and API Priority and Fairness so one tenant's clients cannot crowd out the rest. For the network: default-deny `NetworkPolicy` in every namespace with explicit allows. For the node: Pod Security Admission and admission policy, with dedicated tainted node pools or sandboxed runtimes for workloads that are noisy or less trusted. All of it applied by a namespace-provisioning template, not by hand. And a written rule for when a tenant leaves the shared cluster: untrusted code, compliance scope, cluster-scoped needs, or a load profile that endangers the shared control plane.

### Mechanism from first principles

**What is shared across namespaces, by default.**

```
+--------------------------- one cluster ---------------------------------+
|  API server + etcd      shared: request capacity, object storage, watches |
|  scheduler              one queue, ordered by priority then arrival       |
|  nodes                  any pod on any node; one kernel per node          |
|  pod network            flat: every pod can reach every pod and Service   |
|  cluster-scoped objects CRDs, ClusterRoles, webhooks, StorageClasses,     |
|                         PriorityClasses, nodes, PersistentVolumes         |
|                                                                           |
|  namespace A | namespace B | ... | namespace batch                        |
|  separate: object names, RBAC bindings, quotas, policies (if you add them)|
+---------------------------------------------------------------------------+
```

**Failure 1: compute.** Suppose the cluster has 2,000 vCPU allocatable and production uses 1,200. Batch submits 3,000 pods requesting 1 vCPU each. With no quota the scheduler places 800 of them and the cluster is full; 2,200 wait. Production's autoscaler now asks for 100 more pods. All pods have the default priority 0, so the scheduler has no reason to prefer them and no right to evict anything: production pods join the queue behind 2,200 batch pods. The node autoscaler tries to add capacity for all 2,300 pending pods and hits its maximum or the account quota. With a batch quota of 400 vCPU, 2,600 of those pods would have been rejected at creation. With priorities, the 100 production pods would have preempted 100 batch pods within seconds.

**Failure 2: the API server.** Three thousand pods are not just 3,000 objects. Each creates scheduling attempts, status updates from kubelets, events, and endpoint and watch notifications to every controller and client that lists pods. A Job controller or a script in the batch namespace polling `list pods` multiplies it. The API server has finite concurrency; without fairness between clients, the batch tenant's requests occupy the seats and production's controllers time out. API Priority and Fairness (APF) classifies each request by a `FlowSchema` into a priority level with its own share of concurrency and its own queues, with fair queuing between flows (for example per namespace or per user) inside the level.

**Failure 3: the network.** Kubernetes requires that all pods can reach each other without address translation. `NetworkPolicy` changes that only for pods selected by a policy: a pod with no policy selecting it is non-isolated and accepts everything. So in a cluster with no policies, a job in `batch` can connect to any pod IP and any Service in `payments`. Policies are implemented by the network plugin; on a plugin that does not enforce them, the objects are accepted and do nothing.

**How preemption works.** When a pod is unschedulable, the scheduler looks for a node where removing pods of lower priority would make it fit. It chooses victims (preferring to violate no PodDisruptionBudget, but allowed to if there is no alternative), records the node in the pending pod's `status.nominatedNodeName`, and deletes the victims with their normal graceful termination. The pending pod is scheduled when the space is free. Priority also orders the scheduling queue, and it is the second key in the kubelet's eviction ranking (C24). A class with `preemptionPolicy: Never` gets queue ordering without the right to evict.

### Diagnosis

Evidence for the design, and for the incident:

1. **Who holds the capacity.**

```promql
sum by (namespace) (kube_pod_container_resource_requests{resource="cpu"})
  / ignoring(namespace) group_left sum(kube_node_status_allocatable{resource="cpu"})
sum by (namespace) (kube_pod_status_phase{phase="Pending"})
count by (namespace) (kube_pod_info)
```

```bash
kubectl get pods -A --field-selector=status.phase=Pending --no-headers | awk '{print $1}' | sort | uniq -c | sort -rn
kubectl get priorityclass
kubectl get pods -n prod -o custom-columns=NAME:.metadata.name,PRIORITY:.spec.priority,CLASS:.spec.priorityClassName | head
kubectl get resourcequota -A        # empty output is the finding
```

2. **Who loaded the API server.**

```promql
topk(10, sum by (flow_schema, priority_level) (rate(apiserver_flowcontrol_dispatched_requests_total[5m])))
sum by (priority_level) (rate(apiserver_flowcontrol_rejected_requests_total[5m]))
histogram_quantile(0.99, sum by (le, verb, resource) (rate(apiserver_request_duration_seconds_bucket{verb=~"LIST|GET"}[5m])))
sum by (resource) (apiserver_storage_objects)
```

```bash
kubectl get flowschemas
kubectl get prioritylevelconfigurations
kubectl get --raw /debug/api_priority_and_fairness/dump_priority_levels
```

The audit log (grouped by `user.username`, `verb`, `objectRef.resource`) names the client that listed pods in a loop.

3. **What the network allows.**

```bash
kubectl get networkpolicy -A                               # none: everything is open
kubectl -n batch run np-test --rm -it --restart=Never --image=busybox:1.36 -- \
  wget -qO- -T 3 http://ledger.payments.svc.cluster.local:8080/actuator/health
```

Also confirm that the network plugin enforces policies (for the AWS VPC CNI this is an option that must be enabled; Calico and Cilium enforce by default).

4. **What tenants can do on nodes.** Namespace labels for Pod Security Admission, and a search for privileged pods, host namespaces and hostPath mounts:

```bash
kubectl get ns -L pod-security.kubernetes.io/enforce
kubectl get pods -A -o json | jq -r '.items[] | select(.spec.hostNetwork==true or (.spec.containers[].securityContext.privileged==true))
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

### Fix

**Immediate.** Suspend the batch Jobs (`kubectl patch job <name> -n batch -p '{"spec":{"suspend":true}}'`) or scale them down; apply a quota to the batch namespace; give production Deployments a higher priority class so their pending pods preempt.

**Durable: a tenant template applied to every namespace.**

Compute quota, object counts and defaults:

```yaml
apiVersion: v1
kind: ResourceQuota
metadata: {name: compute, namespace: batch}
spec:
  hard:
    requests.cpu: "400"
    requests.memory: 800Gi
    limits.memory: 1000Gi
    pods: "600"
    count/jobs.batch: "200"
    services.loadbalancers: "0"
    persistentvolumeclaims: "50"
---
apiVersion: v1
kind: LimitRange
metadata: {name: defaults, namespace: batch}
spec:
  limits:
  - type: Container
    defaultRequest: {cpu: 250m, memory: 512Mi}
    default: {memory: 1Gi}
    max: {cpu: "8", memory: 32Gi}
```

Priority tiers, and a quota that stops tenants from awarding themselves the top tier:

```yaml
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: prod-serving}
value: 100000
description: "Customer-facing services; may preempt lower tiers"
---
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: default-tier}
value: 1000
globalDefault: true
---
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: batch-low}
value: 100
preemptionPolicy: Never
description: "Preemptible batch; never evicts others"
---
apiVersion: v1
kind: ResourceQuota
metadata: {name: no-prod-priority, namespace: batch}
spec:
  hard: {pods: "0"}
  scopeSelector:
    matchExpressions:
    - {scopeName: PriorityClass, operator: In, values: ["prod-serving"]}
```

Network: deny by default, then allow DNS and what the tenant needs:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: default-deny, namespace: batch}
spec:
  podSelector: {}
  policyTypes: ["Ingress", "Egress"]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: allow-dns-and-same-namespace, namespace: batch}
spec:
  podSelector: {}
  policyTypes: ["Ingress", "Egress"]
  ingress:
  - from: [{podSelector: {}}]
  egress:
  - to: [{podSelector: {}}]
  - to:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: kube-system}}
      podSelector: {matchLabels: {k8s-app: kube-dns}}
    ports: [{protocol: UDP, port: 53}, {protocol: TCP, port: 53}]
```

API fairness: put the batch tenant's service accounts in their own limited priority level:

```yaml
apiVersion: flowcontrol.apiserver.k8s.io/v1
kind: PriorityLevelConfiguration
metadata: {name: batch-tenants}
spec:
  type: Limited
  limited:
    nominalConcurrencyShares: 10
    limitResponse:
      type: Queue
      queuing: {queues: 16, handSize: 4, queueLengthLimit: 50}
---
apiVersion: flowcontrol.apiserver.k8s.io/v1
kind: FlowSchema
metadata: {name: batch-tenants}
spec:
  priorityLevelConfiguration: {name: batch-tenants}
  matchingPrecedence: 1000
  distinguisherMethod: {type: ByNamespace}
  rules:
  - subjects:
    - kind: Group
      group: {name: "system:serviceaccounts:batch"}
    resourceRules:
    - {verbs: ["*"], apiGroups: ["*"], resources: ["*"], namespaces: ["*"], clusterScope: true}
```

Node-level separation and pod hardening:

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: batch
  labels:
    pod-security.kubernetes.io/enforce: restricted
    pod-security.kubernetes.io/warn: restricted
```

plus a tainted node pool (`workload-class=batch:NoSchedule`) that batch pods tolerate and select, so batch never shares a kernel, a disk or a network interface with serving pods. For thousands of jobs, admit work through a queueing layer (Kueue or similar) that keeps Jobs suspended until quota is available, so excess demand waits as a few Job objects rather than as thousands of Pending pods.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Namespaces with quota, priority, policy | Cheapest; shared capacity and tooling; high utilisation | Shared kernel, control plane and cluster-scoped objects; depends on configuration discipline | Teams of one organisation that trust each other |
| Dedicated node pools per tenant class | Performance and kernel-level separation of workloads | Lower bin-packing efficiency; more pools to manage | Batch versus serving; sensitive workloads |
| Sandboxed runtimes (gVisor, Kata) | Stronger boundary between container and host kernel | Overhead, compatibility limits | Running less-trusted code on shared nodes |
| Virtual clusters (vCluster) | Tenant gets its own API server, CRDs and cluster-scoped objects | Still shares nodes and network; another layer to run | Tenants needing cluster-admin-like freedom |
| Hierarchical namespaces | Policy and quota inherited across a team's namespaces | Extra controller; model to learn | Many namespaces per team |
| Cluster per tenant | Hard isolation of control plane, upgrades and blast radius | Fixed cost per cluster; fleet management; lower utilisation | Compliance scope, untrusted tenants, very large or risky workloads |

### How the fix itself can fail

- **Quota without defaults breaks deployments.** Once a quota covers CPU or memory, pods that omit those fields are rejected. Ship the `LimitRange` in the same change and announce it.
- **Quota is a ceiling, not a reservation.** The sum of all quotas usually exceeds the cluster. Production's guarantee comes from priority and from node capacity that can grow, not from its quota.
- **Priority inflation.** If any team can use the top class, everyone does, and preemption means nothing. Restrict classes by quota scope or admission policy, and review usage.
- **Preemption hurts the preempted.** Batch pods lose work when evicted; without checkpoints a long job may never finish under pressure. Give batch a floor on its own node pool and design jobs to resume.
- **Default-deny breaks things silently.** DNS, metrics scraping, ingress controllers, admission webhooks and mesh sidecars all need explicit allows. Roll out in audit or with broad allows first, observe flows, then tighten. Note that standard policies do not cover host-network pods and are additive only: there is no "deny" rule to override an allow.
- **APF misclassification.** A catch-all schema with a high precedence can swallow system traffic, or queue a controller that production depends on. Leave the built-in schemas alone, add narrow ones, and watch rejected and queued request metrics per level.
- **Template drift.** Namespaces created by hand lack the controls. Create namespaces only through automation and audit for any without quota, default-deny and security labels.

### Follow-ups

**1.** A `ResourceQuota` caps namespace totals at admission: the sum of CPU and memory requests and limits, storage requests, and counts of objects (pods, Services, load balancers, PersistentVolumeClaims, Jobs, any resource through `count/<resource>.<group>`). It can be scoped, for example by priority class, to cap a category of pods. It constrains what may be declared, not what is used, and creation fails with a clear error when exceeded. A `LimitRange` works per object: it supplies default requests and limits for containers that have none, and enforces minimum, maximum and limit-to-request ratio per container, pod or claim. Together they ensure every pod has declared resources and no namespace declares more than its share; run-time enforcement is still done by cgroups and the kubelet (C23, C24).

**2.** A `PriorityClass` maps a name to an integer; a pod's class sets `spec.priority`. Higher priority pods are tried first by the scheduler. If a high-priority pod fits nowhere, the scheduler searches for a node where evicting lower-priority pods would make room, nominates that node, and deletes the victims gracefully; disruption budgets are respected when possible but do not block preemption. `preemptionPolicy: Never` gives ordering without eviction rights; one class may be the `globalDefault`. Priority also influences kubelet eviction order under node pressure. The built-in `system-cluster-critical` and `system-node-critical` classes sit above all user classes and are for cluster components. Governance matters as much as mechanics: few tiers, with entry controlled.

**3.** Open. Pods are non-isolated until a `NetworkPolicy` selects them, so by default any pod can reach any other pod and Service in any namespace. To change it, create in each namespace a policy that selects all pods and allows nothing, for ingress and egress, and then add policies that allow the specific flows: DNS, same-namespace traffic, named callers selected by namespace and pod labels, and required external ranges. Policies are allow-lists and combine by union. They work at IP and port level and need a network plugin that implements them; cluster-wide or layer-7 rules need the plugin's own resources or a mesh's authorisation policy (C34). I treat the baseline as part of namespace creation and test it with a probe pod in CI.

**4.** It does not isolate the node: pods from all namespaces share kernels, so a kernel exploit, a privileged pod or a hostPath mount crosses tenants, and noisy neighbours contend for disk I/O, page cache, network and process IDs. It does not isolate the control plane: one API server and etcd serve everyone, and a tenant's object churn or expensive list calls affect all. It does not cover cluster-scoped resources: custom resource definitions, admission webhooks, cluster roles, priority classes, storage classes, nodes and persistent volumes are global, so tenants cannot be given freedom over them. It does not isolate the network or DNS by default: Service names in every namespace are resolvable and reachable. And it does not separate upgrades: everyone gets the same Kubernetes version and add-ons on the same day.

**5.** When a requirement cannot be met by policy on shared infrastructure, or when the tenant's failure modes threaten the shared parts. Concretely: the tenant runs untrusted or customer-supplied code; a compliance regime requires a separately scoped and audited environment; the tenant needs cluster-scoped control, such as its own custom resources, webhooks or a different Kubernetes version and upgrade cadence; its scale or churn (tens of thousands of short-lived pods) dominates the control plane; or its blast radius must be separated from other business lines. The cost is a fixed overhead per cluster and a fleet to manage, so the default stays shared, the exceptions are listed with reasons, and the middle options (dedicated node pools, sandboxed runtimes, virtual clusters) are used where only one dimension needs hardening. For the data team here, a dedicated batch cluster or at least a dedicated node pool with queueing is justified by the load profile alone.

### What a weak answer misses

- That equal priority, not lack of capacity alone, is why production waited behind batch.
- The control-plane dimension: object counts and API fairness, not only CPU and memory.
- That pods are network-open by default and policies need an enforcing plugin.
- That quotas force resource declarations and must ship with defaults, and that quota is not a reservation.
- Clear criteria for a separate cluster, and the intermediate options between a namespace and a cluster.

Related: C22 (scheduling and requests), C23 and C24 (run-time enforcement, priority in eviction), C31 (protecting the API server and etcd), C20 (pod security baseline), C34 (identity-based authorisation in a mesh), C28 (node pools), C17 (shared address space). Existing sheet: `System-design-prep/Interviews/10-solution-multi-tenant-workflow-engine.md`.
