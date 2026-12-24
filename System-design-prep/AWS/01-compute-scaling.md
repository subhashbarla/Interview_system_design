# Batch 1: Compute, Scaling, Deployments (Questions 1-10)

Format per question: Scenario, What is tested, Approach, Alternatives, Decision and trade-offs, Code, Infrastructure as Code, Pitfalls and follow-ups.

Caveat for the whole batch: AWS defaults, quotas, and prices change. Numbers marked (verify) should be checked against current AWS docs before quoting them.

---

## Question 1: Black Friday spike, ALB + ASG scales too slowly

### Scenario
You run a checkout API on an Auto Scaling group (ASG) of `c6i.xlarge` instances behind an ALB. Normal load is 2,000 req/s with 20 instances at ~45% CPU. At 09:00 on Black Friday a marketing email drives traffic from 2,000 to 14,000 req/s in about 4 minutes. Target tracking on CPU at 50% fires, but instances take ~6 minutes to become useful (launch 60s, user-data and image pull 3 min, app warm-up with JIT and cache fill 2 min). Meanwhile p99 climbs from 180 ms to 9 s and ALB returns 503s. Post-mortem question: how do you make this not happen again?

### What the interviewer is testing
- Do you understand that autoscaling is a control loop with delay (metric lag + launch lag + warm-up lag), and that no policy fixes a 4-minute ramp if instance readiness is 6 minutes?
- Can you separate "predictable" load (scheduled/predictive scaling, pre-warming) from "unpredictable" load (headroom, fast launch, load shedding)?
- Do you know the scaling policy types and their failure modes?

### Approach
1. **Quantify the control-loop delay.** Time-to-serve = metric publish delay (CloudWatch 1-min granularity for detailed monitoring, ASG evaluates after the alarm's evaluation periods; target tracking uses 3 one-minute data points to scale out, 15 to scale in, verify) + instance launch + boot + warm-up. Measure each from real launch events (ASG activity history, `LifecycleHook` timestamps, app readiness logs).
2. **Shrink time-to-ready.** Bake an AMI (or use warm pools) with the application and dependencies already installed. Pre-pull container images. Reduce JIT warm-up (CDS/AppCDS, tiered compilation flags, readiness probe that issues synthetic traffic before `InService`). Use ASG **warm pools** (pre-initialized stopped/running instances) to cut launch to ~30-60 s. Set `InstanceWarmup` correctly so the ASG does not count a half-ready instance toward capacity.
3. **Pre-scale for known events.** Black Friday is not a surprise. Use **scheduled actions** to raise min capacity before the email goes out (for example 20 to 80 at 08:45). Predictive scaling (forecasts from 14 days of history, needs at least 24 h of data) helps for recurring daily/weekly patterns but will not forecast a one-off campaign well; combine it with scheduled actions.
4. **Keep headroom for unknown spikes.** Target tracking at 50% CPU gives 2x headroom only if scaling happens before saturation. For bursty traffic, track a leading indicator (ALB `RequestCountPerTarget`) instead of lagging CPU, and lower the target (for example 40%).
5. **Protect the system while scale-out lags.** Rate limit/queue at the edge (WAF rate rules, API Gateway throttling), shed low-priority traffic (recommendations, analytics beacons), serve a static "virtual waiting room" for checkout (CloudFront + a queue), and enable ALB slow start so new targets are not instantly flooded.
6. **Load test the ramp, not just the plateau.** Replay a 4-minute 7x ramp in staging with k6 or Distributed Load Testing on AWS and check that p99 stays inside SLO.

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Target tracking on CPU | Simple, self-tuning | Lagging metric, slow on sharp ramps, CPU may not reflect I/O-bound saturation | Steady, slowly changing load |
| Target tracking on `ALBRequestCountPerTarget` | Leading indicator tied to demand | Needs per-instance capacity calibration; skewed with heavy/light request mix | Request-bound web services |
| Step scaling | Aggressive adds for big breaches (for example +50% above 80% CPU) | More tuning, can oscillate | Spiky load where you know the shape |
| Scheduled scaling | Deterministic, zero lag for known events | Manual, forgets one-offs | Campaigns, batch windows, business hours |
| Predictive scaling | Pre-launches ahead of recurring peaks | Needs history, poor for novel spikes | Daily/weekly cycles |
| Warm pools | Cuts effective launch time sharply | Extra cost for stopped instances (EBS only) or running ones | Slow-booting apps |
| Over-provision (permanent headroom) | Zero lag | Expensive | Revenue-critical short windows |
| Serverless (Lambda/Fargate burst) | No instance lifecycle | Concurrency limits, cold starts, cost at steady state | Spiky, stateless |

### Decision and trade-offs
Combine: scheduled scale-up 20 minutes before the campaign + target tracking on `RequestCountPerTarget` (leading) with CPU as a secondary policy + warm pool of 20 stopped instances + AMI-baked app + WAF rate limiting and a waiting room. We accept the extra cost of pre-scaled capacity for roughly 2 hours and of warm-pool EBS volumes because one hour of checkout downtime costs far more than the compute. We accept operational overhead of maintaining event calendars (put them in code, reviewed like releases).

### Code
Calibrating `RequestCountPerTarget` and creating policies with boto3:

```python
import boto3

asg = boto3.client("autoscaling")
ASG_NAME = "checkout-api-asg"
TG_RESOURCE_LABEL = "app/checkout-alb/50dc6c495c0c9188/targetgroup/checkout-tg/943f017f100becff"

# Capacity calibration: one c6i.xlarge handled ~140 req/s at p99<250ms in load test.
# Target 70% of that to leave headroom for a 4-min lag.
TARGET_REQ_PER_INSTANCE = 100

asg.put_scaling_policy(
    AutoScalingGroupName=ASG_NAME,
    PolicyName="req-per-target",
    PolicyType="TargetTrackingScaling",
    TargetTrackingConfiguration={
        "PredefinedMetricSpecification": {
            "PredefinedMetricType": "ALBRequestCountPerTarget",
            "ResourceLabel": TG_RESOURCE_LABEL,
        },
        "TargetValue": TARGET_REQ_PER_INSTANCE * 60,  # metric is requests per minute per target
        "DisableScaleIn": False,
    },
    EstimatedInstanceWarmup=180,
)

# One-off pre-scale for the campaign
asg.put_scheduled_update_group_action(
    AutoScalingGroupName=ASG_NAME,
    ScheduledActionName="bf-prescale",
    StartTime="2026-11-27T13:45:00Z",
    EndTime="2026-11-27T18:00:00Z",
    MinSize=80,
    DesiredCapacity=80,
)
```

A readiness endpoint that refuses traffic until warm (Go):

```go
package main

import (
	"net/http"
	"sync/atomic"
	"time"
)

var ready atomic.Bool

func warmUp() {
	// Hit our own hot paths so JIT/caches/connection pools are primed.
	for i := 0; i < 200; i++ {
		resp, err := http.Get("http://127.0.0.1:8080/internal/synthetic-checkout")
		if err == nil {
			resp.Body.Close()
		}
	}
	ready.Store(true)
}

func main() {
	go func() { time.Sleep(2 * time.Second); warmUp() }()
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			http.Error(w, "warming", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	http.ListenAndServe(":8080", nil)
}
```

### Infrastructure as Code (Terraform)
```hcl
resource "aws_autoscaling_group" "checkout" {
  name                      = "checkout-api-asg"
  min_size                  = 20
  max_size                  = 200
  vpc_zone_identifier       = var.private_subnet_ids
  target_group_arns         = [aws_lb_target_group.checkout.arn]
  health_check_type         = "ELB"
  health_check_grace_period = 120

  launch_template {
    id      = aws_launch_template.checkout.id
    version = "$Latest"
  }

  warm_pool {
    pool_state                  = "Stopped"
    min_size                    = 20
    max_group_prepared_capacity = 60
    instance_reuse_policy { reuse_on_scale_in = true }
  }

  instance_refresh {
    strategy = "Rolling"
    preferences { min_healthy_percentage = 90 }
  }
}

resource "aws_autoscaling_policy" "req_per_target" {
  name                   = "req-per-target"
  autoscaling_group_name = aws_autoscaling_group.checkout.name
  policy_type            = "TargetTrackingScaling"
  estimated_instance_warmup = 180

  target_tracking_configuration {
    predefined_metric_specification {
      predefined_metric_type = "ALBRequestCountPerTarget"
      resource_label         = "${aws_lb.checkout.arn_suffix}/${aws_lb_target_group.checkout.arn_suffix}"
    }
    target_value = 6000 # requests per minute per target
  }
}

resource "aws_autoscaling_schedule" "bf_prescale" {
  scheduled_action_name  = "bf-prescale"
  autoscaling_group_name = aws_autoscaling_group.checkout.name
  min_size               = 80
  max_size               = 200
  desired_capacity       = 80
  start_time             = "2026-11-27T13:45:00Z"
  end_time               = "2026-11-27T18:00:00Z"
}

resource "aws_lb_target_group" "checkout" {
  name                 = "checkout-tg"
  port                 = 8080
  protocol             = "HTTP"
  vpc_id               = var.vpc_id
  slow_start           = 60
  deregistration_delay = 30
  health_check { path = "/healthz" interval = 10 healthy_threshold = 2 }
}
```

### Pitfalls and follow-ups
- Scale-in during the event: set `DisableScaleIn` or raise min capacity so the ASG does not terminate warmed instances at a brief lull.
- Instance warm-up value too low causes the ASG to over-count capacity and under-scale.
- Downstream saturation: scaling web tier 4x multiplies DB connections 4x (see Q6) and can take down the database that was previously fine.
- Account quotas: a launch of 60 instances needs vCPU quota headroom (Q69). Open a quota increase days before.
- Follow-up: "What if the spike is 10x with no warning?" Answer: you cannot out-scale it; you need load shedding, queueing, and degraded modes (Q65).
- Follow-up: "Why not just use Lambda?" Concurrency scaling rate limits (verify current burst rate), cold starts, and cost at 14k req/s sustained.

---

## Question 2: EC2 vs ECS/Fargate vs EKS vs Lambda for a new service

### Scenario
A 12-engineer team is building a new order-orchestration service. Expected load: 300 req/s average, 2,000 req/s peak, median request 40 ms, a few endpoints run up to 20 s calling third-party APIs. They need gRPC internally, sidecar-based tracing, and want to deploy several times a day. The platform team has two SREs and no existing Kubernetes cluster. Which compute platform do you recommend?

### What the interviewer is testing
- Can you reason from workload shape and team capacity, not buzzwords?
- Do you know the operational cost curves: Kubernetes buys flexibility but costs undifferentiated heavy lifting; Lambda buys zero-ops but caps runtime, protocols, and gets costly at steady high throughput.
- Can you articulate a decision framework and an exit path?

### Approach
Evaluate against six axes: load profile (steady vs spiky), request duration, protocol/runtime needs, team size and skills, cost at expected scale, ecosystem and portability.

1. **Load profile.** 300 average, 2,000 peak is steady-with-bursts. Lambda per-request pricing at sustained 300 req/s: 300 x 86,400 x 30 = 777M requests/month; at 40 ms and 512 MB, request charges alone are about $155 plus duration charges (verify prices), versus a handful of Fargate tasks around the clock. Steady load generally favors always-on containers.
2. **Duration.** 20 s calls are fine for Lambda (15 min max) but you pay for idle wait on third-party I/O. In containers one task handles many concurrent I/O-bound requests.
3. **Protocol.** gRPC server on Lambda is awkward (API Gateway/Lambda function URLs do not natively support gRPC streaming). ALB supports gRPC to ECS/EKS/EC2 targets.
4. **Team.** Two SREs cannot comfortably run EKS upgrades, CNI, ingress, cert-manager, node patching for one service. ECS on Fargate removes node management.
5. **Sidecars.** ECS supports sidecar containers in a task definition (OpenTelemetry collector, Envoy via App Mesh/ECS Service Connect). EKS has richer ecosystem but not needed yet.
6. **Exit path.** Containerized service on ECS can move to EKS later because the artifact is the same OCI image; avoid ECS-only coupling in app code.

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| EC2 (ASG + AMI) | Full control, cheapest at scale with RIs/Spot, GPUs/custom kernels | You own patching, bin-packing, capacity, deploy tooling | Specialized hardware, very high steady load, legacy apps |
| ECS on EC2 | Better bin-packing than 1 app/instance, cheaper than Fargate at scale | Still manage AMIs and cluster capacity | Many services, cost-sensitive, ops capacity exists |
| ECS on Fargate | No nodes, per-task isolation, simple scaling | ~20-40% premium over EC2 equivalent (verify), limited host-level tuning, startup 30-60 s | Small teams, bursty/moderate services |
| EKS (EC2/Fargate/Karpenter) | Standard K8s API, rich ecosystem, portability, operators/CRDs | Highest operational surface, upgrade treadmill, extra control plane cost | Many teams/services, platform team exists, K8s-native tooling needed |
| Lambda | Zero server ops, scales to zero, per-ms billing | 15 min cap, cold starts, concurrency limits, awkward gRPC/long-lived connections, cost at steady high QPS | Event-driven, spiky/low-QPS, glue code |
| App Runner | Simplest container-to-URL | Fewer knobs, limited networking/protocols | Small web apps, prototypes |

### Decision and trade-offs
Recommend **ECS on Fargate behind an ALB** (gRPC target group), with Service Connect or plain ALB for service-to-service, OpenTelemetry collector as a sidecar, and autoscaling on `ALBRequestCountPerTarget`. Reasons: matches team capacity, supports gRPC and sidecars, steady load, quick deploys with ECS rolling or CodeDeploy blue/green. Trade-offs accepted: Fargate price premium and slower task start than a warm instance; less ecosystem than Kubernetes. Revisit when: more than ~10 services with shared platform needs, need for operators/CRDs, or Fargate spend exceeds the cost of running a small EC2 capacity provider. Keep Lambda for async side-effects (webhooks, S3 events).

### Code
Minimal ECS service definition via boto3, with task role separate from execution role:

```python
import boto3
ecs = boto3.client("ecs")

task_def = ecs.register_task_definition(
    family="order-orch",
    networkMode="awsvpc",
    requiresCompatibilities=["FARGATE"],
    cpu="1024", memory="2048",
    runtimePlatform={"cpuArchitecture": "ARM64", "operatingSystemFamily": "LINUX"},
    executionRoleArn="arn:aws:iam::111122223333:role/ecsTaskExecutionRole",
    taskRoleArn="arn:aws:iam::111122223333:role/order-orch-task",
    containerDefinitions=[
        {
            "name": "app",
            "image": "111122223333.dkr.ecr.us-east-1.amazonaws.com/order-orch:1.8.2",
            "portMappings": [{"containerPort": 9090, "protocol": "tcp"}],
            "essential": True,
            "stopTimeout": 30,
            "healthCheck": {"command": ["CMD-SHELL", "grpc_health_probe -addr=:9090 || exit 1"],
                            "interval": 10, "timeout": 3, "retries": 3, "startPeriod": 20},
            "environment": [{"name": "OTEL_EXPORTER_OTLP_ENDPOINT", "value": "http://localhost:4317"}],
        },
        {
            "name": "otel-collector",
            "image": "public.ecr.aws/aws-observability/aws-otel-collector:latest",
            "essential": False,
        },
    ],
)
print(task_def["taskDefinition"]["taskDefinitionArn"])
```

### Infrastructure as Code (Terraform)
```hcl
resource "aws_ecs_cluster" "main" {
  name = "orders"
  setting { name = "containerInsights" value = "enabled" }
}

resource "aws_ecs_service" "order_orch" {
  name            = "order-orch"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.order_orch.arn
  desired_count   = 6
  launch_type     = "FARGATE"

  network_configuration {
    subnets         = var.private_subnet_ids
    security_groups = [aws_security_group.order_orch.id]
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.order_orch_grpc.arn
    container_name   = "app"
    container_port   = 9090
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
}

resource "aws_lb_target_group" "order_orch_grpc" {
  name             = "order-orch-grpc"
  port             = 9090
  protocol         = "HTTP"
  protocol_version = "GRPC"
  target_type      = "ip"
  vpc_id           = var.vpc_id
  health_check { path = "/grpc.health.v1.Health/Check" matcher = "0" }
}

resource "aws_appautoscaling_target" "svc" {
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_service.order_orch.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = 6
  max_capacity       = 60
}

resource "aws_appautoscaling_policy" "svc" {
  name               = "req-per-target"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.svc.service_namespace
  resource_id        = aws_appautoscaling_target.svc.resource_id
  scalable_dimension = aws_appautoscaling_target.svc.scalable_dimension
  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = "ALBRequestCountPerTarget"
      resource_label         = "${aws_lb.main.arn_suffix}/${aws_lb_target_group.order_orch_grpc.arn_suffix}"
    }
    target_value = 3000
  }
}
```

### Pitfalls and follow-ups
- Fargate ephemeral storage defaults to 20 GiB (configurable up to 200 GiB, verify); large image layers slow cold start. Use ECR image pull caching via smaller images.
- Task role vs execution role confusion: the execution role pulls images and logs; the task role is what the app uses for AWS API calls.
- Do not choose EKS because "everyone does"; choose it for the problems it solves.
- Follow-up: "At what spend would you switch from Fargate to ECS on EC2?" Compute the break-even from a Compute Optimizer report and factor in engineer-hours for AMI patching.
- Follow-up: "How would the answer change for 50 microservices and a platform team of 8?" EKS becomes defensible.

---

## Question 3: Lambda cold starts and concurrency throttling on a latency-sensitive API

### Scenario
A mobile backend uses API Gateway HTTP API + Lambda (Java 17, 1 GB, Spring Boot). SLO: p99 < 800 ms. Traffic is 50 req/s steady with bursts to 1,500 req/s when push notifications go out. During bursts p99 hits 6-9 s for the first minute and some clients see 429/502. The function calls DynamoDB and an internal service via a VPC ENI. Account concurrency limit is 1,000 (default; verify). Fix it.

### What the interviewer is testing
- Cold start mechanics (init phase: runtime start, class loading, framework init, ENI/VPC no longer major since Hyperplane, SDK/connection setup).
- Concurrency math: concurrency = RPS x average duration. 1,500 req/s x 0.4 s = 600 concurrent; plus other functions in the account share the 1,000 limit.
- The right tool for each cause: provisioned concurrency, SnapStart, runtime choice, reserved concurrency, burst scaling limits.

### Approach
1. **Measure cold vs warm.** In CloudWatch Logs Insights, query `REPORT` lines for `Init Duration`. Compute cold start rate and p99 of init.
```
fields @timestamp, @requestId, @duration, @initDuration
| filter @type = "REPORT"
| stats count(*) as invocations, count(@initDuration) as coldStarts,
        pct(@initDuration, 50) as initP50, pct(@initDuration, 99) as initP99,
        pct(@duration, 99) as durP99 by bin(1m)
```
2. **Reduce init time.** Spring Boot on JVM often has 4-8 s init. Options: Lambda **SnapStart** for Java (restores a snapshot of initialized execution environment, typically cutting init to sub-second; mind uniqueness and network connection state after restore), GraalVM native image, or lighter frameworks (Micronaut, Quarkus), or rewrite hot paths in Go/Node/Rust. Lazy-init heavy clients; use AWS SDK v2 with URLConnection or CRT client tuned for startup; avoid classpath scanning.
3. **Provisioned concurrency (PC).** Keep N environments initialized. Use Application Auto Scaling target tracking on `ProvisionedConcurrencyUtilization` (target ~70%) plus scheduled scaling for known notification times. PC is billed while provisioned (cheaper per GB-s when used than on-demand duration but you pay idle).
4. **Concurrency governance.** Set **reserved concurrency** on the API function so a runaway batch function cannot starve it (and so it cannot starve others). Note reserved concurrency is also a maximum cap for that function. Check account-level limit and request an increase; also know the **burst/scale-out rate** per function (verify current: scale up by 1,000 concurrent executions every 10 s per function, subject to account limit).
5. **Throttle smartly.** For the push-notification burst you control, smooth it: stagger notification sending (jitter over 60 s) so concurrency ramps rather than steps. Add client retry with exponential backoff and jitter on 429.
6. **Downstream.** DynamoDB on-demand has previously-peaked scaling behavior (tables scale to 2x previous peak instantly, more gradually beyond; verify). Pre-warm or use provisioned with autoscaling for known bursts.
7. **Architecture escape hatch.** If sustained concurrency approaches hundreds all day, containers (Fargate/ECS) may be cheaper and eliminate cold starts altogether (see Q2).

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Do nothing, increase memory | More CPU speeds init (CPU scales with memory) | Cost up, still cold | Quick win for init-bound code |
| SnapStart (Java; also supported for Python and .NET, verify) | Large cold-start reduction, no idle cost | Restore hooks, uniqueness/randomness caveats, not with PC (verify) | Java functions with heavy init |
| Provisioned concurrency | Deterministic, no cold starts for provisioned amount | Pay for idle, must size/schedule | Predictable latency-critical APIs |
| Native image / lighter runtime | Smallest init | Build complexity, reflection config | New code or hot endpoints |
| Fargate/ECS | No cold starts, any protocol | Scale-out slower (tasks ~30-60 s), always-on cost | Sustained load |
| Keep-warm pings | Cheap hack | Only warms 1 env per ping, does not help burst | Almost never |
| Reserved concurrency only | Isolation | Does not remove cold starts; caps throughput | Protecting downstream or neighbors |

### Decision and trade-offs
Enable **SnapStart** on the Java function (if the framework tolerates it) and add **provisioned concurrency of ~150** scheduled up before known push times via Application Auto Scaling, with target tracking at 70% utilization; set reserved concurrency of 800 on the API function; spread push notifications with jitter. Trade-offs: PC cost for 150 x 1 GB (about 150 GB of always-on provisioned memory); SnapStart restore semantics need code review (re-seed RNG, refresh credentials/connections in `afterRestore` runtime hooks). If PC utilization is above ~60% all day, evaluate moving to Fargate.

### Code
Java CRaC-style hooks for SnapStart (using the CRaC API that Lambda supports):

```java
import org.crac.Context;
import org.crac.Core;
import org.crac.Resource;

public class Handler implements RequestHandler<APIGatewayV2HTTPEvent, APIGatewayV2HTTPResponse>, Resource {
    private volatile DynamoDbClient ddb = buildClient();

    public Handler() { Core.getGlobalContext().register(this); }

    @Override public void beforeCheckpoint(Context<? extends Resource> ctx) {
        ddb.close();               // do not snapshot live sockets
    }
    @Override public void afterRestore(Context<? extends Resource> ctx) {
        ddb = buildClient();       // fresh connections and credentials
    }

    private static DynamoDbClient buildClient() {
        return DynamoDbClient.builder()
            .httpClientBuilder(UrlConnectionHttpClient.builder())
            .build();
    }

    @Override public APIGatewayV2HTTPResponse handleRequest(APIGatewayV2HTTPEvent e, com.amazonaws.services.lambda.runtime.Context c) {
        // ... business logic ...
        return APIGatewayV2HTTPResponse.builder().withStatusCode(200).build();
    }
}
```

Client-side retry with jitter (Python):

```python
import random, time, requests

def call_with_backoff(url, attempts=5, base=0.2, cap=5.0):
    for i in range(attempts):
        r = requests.get(url, timeout=3)
        if r.status_code not in (429, 502, 503, 504):
            return r
        sleep = random.uniform(0, min(cap, base * 2 ** i))   # full jitter
        time.sleep(sleep)
    r.raise_for_status()
```

### Infrastructure as Code (Terraform)
```hcl
resource "aws_lambda_function" "api" {
  function_name = "mobile-api"
  role          = aws_iam_role.lambda.arn
  runtime       = "java17"
  handler       = "com.example.Handler::handleRequest"
  filename      = var.artifact
  memory_size   = 2048   # more memory = more CPU = faster init
  timeout       = 10
  publish       = true
  architectures = ["arm64"]

  snap_start { apply_on = "PublishedVersions" }

  reserved_concurrent_executions = 800
}

resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.api.function_name
  function_version = aws_lambda_function.api.version
}

resource "aws_appautoscaling_target" "pc" {
  service_namespace  = "lambda"
  resource_id        = "function:${aws_lambda_function.api.function_name}:${aws_lambda_alias.live.name}"
  scalable_dimension = "lambda:function:ProvisionedConcurrency"
  min_capacity       = 20
  max_capacity       = 300
}

resource "aws_appautoscaling_policy" "pc_tt" {
  name               = "pc-utilization"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.pc.service_namespace
  resource_id        = aws_appautoscaling_target.pc.resource_id
  scalable_dimension = aws_appautoscaling_target.pc.scalable_dimension
  target_tracking_scaling_policy_configuration {
    target_value = 0.7
    predefined_metric_specification {
      predefined_metric_type = "LambdaProvisionedConcurrencyUtilization"
    }
  }
}

resource "aws_appautoscaling_scheduled_action" "push_window" {
  name               = "push-window"
  service_namespace  = aws_appautoscaling_target.pc.service_namespace
  resource_id        = aws_appautoscaling_target.pc.resource_id
  scalable_dimension = aws_appautoscaling_target.pc.scalable_dimension
  schedule           = "cron(55 8 * * ? *)"
  scalable_target_action { min_capacity = 150 max_capacity = 300 }
}
```

### Pitfalls and follow-ups
- Provisioned concurrency applies to a version or alias, not `$LATEST`. API Gateway must point at the alias.
- SnapStart and provisioned concurrency interaction and supported runtimes change over time; verify in docs.
- Reserved concurrency of 0 effectively disables the function (useful as a kill switch).
- Throttled async invocations retry automatically (up to 6 hours); synchronous callers get 429 and must retry.
- Follow-up: "A function in the VPC had 10 s cold starts years ago; is that still true?" No, Hyperplane ENIs removed per-invocation ENI creation, but first VPC-attached deploy still takes time and subnet IP exhaustion can still bite.
- Follow-up: "How do you test cold-start p99 in CI?" Deploy a new version per run and invoke with unique aliases or force env changes.

---

## Question 4: Spot interruptions in a batch fleet

### Scenario
A nightly video-transcoding batch runs 2,000 jobs, each 10-40 minutes, on 300 on-demand `c5.2xlarge` instances costing roughly $34K/month. Finance wants 60% savings. Engineers worry about Spot interruptions causing missed 06:00 SLAs. Design the Spot-based fleet.

### What the interviewer is testing
- Spot mechanics: 2-minute interruption notice, capacity pools (instance type x AZ), allocation strategies, Capacity Rebalance.
- Making work interruption-tolerant: idempotent jobs, checkpointing, short tasks, queue-based leasing.
- Diversification as the main lever, not luck.

### Approach
1. **Make jobs restartable.** Jobs pull from SQS with a visibility timeout slightly above max job time and extend via heartbeat. If an instance dies, the message reappears and another worker takes it. Output writes are idempotent (write to temp key then atomic rename, or key by job id + attempt).
2. **Checkpoint long jobs.** For 40-minute transcodes, split into 2-minute segments (like HLS segments) so lost work is at most one segment. Store segment results in S3.
3. **Diversify capacity pools.** Use a **mixed instances policy** with many instance types of similar shape (`c5.2xlarge, c5a.2xlarge, c5d.2xlarge, c6i.2xlarge, c6a.2xlarge, m5.2xlarge, m6i.2xlarge`) across 3 AZs. Allocation strategy `price-capacity-optimized` (recommended by AWS to favor pools with lowest interruption probability while balancing price; verify current guidance).
4. **Handle the interruption notice.** Poll IMDSv2 `/latest/meta-data/spot/instance-action` or subscribe to the EventBridge `EC2 Spot Instance Interruption Warning`. On notice: stop pulling jobs, finish or checkpoint the segment, release the SQS message (visibility 0), deregister.
5. **Capacity Rebalance.** Enable in the ASG so it launches a replacement proactively when it receives a rebalance recommendation (higher-risk signal) before the 2-minute notice.
6. **Safety net.** Keep a small on-demand base (for example 10%) via `OnDemandBaseCapacity` or `OnDemandPercentageAboveBaseCapacity`, and a fallback Savings-Plan-covered pool so the SLA is protected if Spot capacity dries up. Job deadline monitoring: an alarm if queue depth x avg duration exceeds remaining time to 06:00 triggers temporary on-demand scale-up.
7. **Cost expectation.** Spot discounts are variable (often 50-70% vs on-demand, verify); with Savings Plans on the base, target 55-65% savings.

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| All on-demand | Simple, no interruptions | Most expensive | Strict latency, tiny fleets |
| Savings Plan / RIs | 30-60% discount, predictable | Commitment, still pay if idle | Steady 24x7 base |
| Spot via ASG mixed instances | Highest savings, flexible | Must tolerate interruptions | Stateless/batch/CI |
| AWS Batch with Spot compute env | Managed queue, retries, scheduling | Less control than custom workers | Standard batch jobs |
| EMR/Spark on Spot | Native task-node Spot support | Shuffle data loss unless handled | Big data jobs |
| Fargate Spot | No nodes, up to ~70% off (verify) | 2-min SIGTERM window, no GPU, capacity not guaranteed | Containerized, interruption-tolerant tasks |

### Decision and trade-offs
Use **AWS Batch (or a custom ASG + SQS worker pool) with mixed instances on Spot**, `price-capacity-optimized`, 8+ instance types across 3 AZs, segment-level checkpoints, 10% on-demand base, deadline-driven on-demand burst. Trade-offs: engineering effort to checkpoint and make idempotent (one-time), complexity of fleet configuration, and variability in cost month to month. Not worth it for jobs that cannot be restarted (long single-threaded stateful jobs without checkpoints).

### Code
Worker loop with interruption handling (Python, IMDSv2):

```python
import threading, time, requests, boto3, json

sqs = boto3.client("sqs")
QUEUE = "https://sqs.us-east-1.amazonaws.com/111122223333/transcode-jobs"
stop = threading.Event()

def imds_token():
    return requests.put("http://169.254.169.254/latest/api/token",
                        headers={"X-aws-ec2-metadata-token-ttl-seconds": "21600"}, timeout=1).text

def watch_interruption():
    tok = imds_token()
    while not stop.is_set():
        r = requests.get("http://169.254.169.254/latest/meta-data/spot/instance-action",
                         headers={"X-aws-ec2-metadata-token": tok}, timeout=1)
        if r.status_code == 200:
            print("Spot interruption notice:", r.text)
            stop.set()
            return
        time.sleep(5)

def process(msg):
    job = json.loads(msg["Body"])
    for seg in job["segments"]:
        if stop.is_set():
            # Return the message immediately so another worker picks it up
            sqs.change_message_visibility(QueueUrl=QUEUE, ReceiptHandle=msg["ReceiptHandle"], VisibilityTimeout=0)
            return False
        transcode_segment(job["id"], seg)     # idempotent: writes s3://out/<id>/<seg>
        sqs.change_message_visibility(QueueUrl=QUEUE, ReceiptHandle=msg["ReceiptHandle"], VisibilityTimeout=300)
    return True

threading.Thread(target=watch_interruption, daemon=True).start()
while not stop.is_set():
    resp = sqs.receive_message(QueueUrl=QUEUE, MaxNumberOfMessages=1, WaitTimeSeconds=10, VisibilityTimeout=300)
    for m in resp.get("Messages", []):
        if process(m):
            sqs.delete_message(QueueUrl=QUEUE, ReceiptHandle=m["ReceiptHandle"])
```

### Infrastructure as Code (Terraform)
```hcl
resource "aws_launch_template" "worker" {
  name_prefix   = "transcode-"
  image_id      = data.aws_ssm_parameter.al2023_arm.value
  metadata_options { http_tokens = "required" http_put_response_hop_limit = 2 }
  iam_instance_profile { name = aws_iam_instance_profile.worker.name }
  user_data = base64encode(file("${path.module}/worker-userdata.sh"))
}

resource "aws_autoscaling_group" "transcode" {
  name                = "transcode-spot"
  min_size            = 0
  max_size            = 400
  vpc_zone_identifier = var.private_subnet_ids
  capacity_rebalance  = true

  mixed_instances_policy {
    instances_distribution {
      on_demand_base_capacity                  = 10
      on_demand_percentage_above_base_capacity = 0
      spot_allocation_strategy                 = "price-capacity-optimized"
    }
    launch_template {
      launch_template_specification {
        launch_template_id = aws_launch_template.worker.id
        version            = "$Latest"
      }
      dynamic "override" {
        for_each = ["c5.2xlarge", "c5a.2xlarge", "c5d.2xlarge", "c6i.2xlarge", "c6a.2xlarge", "m5.2xlarge", "m6i.2xlarge", "m5a.2xlarge"]
        content { instance_type = override.value }
      }
    }
  }
}

resource "aws_autoscaling_policy" "queue_backlog" {
  name                   = "backlog-per-instance"
  autoscaling_group_name = aws_autoscaling_group.transcode.name
  policy_type            = "TargetTrackingScaling"
  target_tracking_configuration {
    target_value = 4  # messages per instance
    customized_metric_specification {
      metrics {
        id          = "backlog"
        expression  = "m1 / m2"
        label       = "BacklogPerInstance"
        return_data = true
      }
      metrics {
        id = "m1"
        metric_stat {
          metric { namespace = "AWS/SQS" metric_name = "ApproximateNumberOfMessagesVisible"
                   dimensions { name = "QueueName" value = aws_sqs_queue.jobs.name } }
          stat = "Average"
        }
        return_data = false
      }
      metrics {
        id = "m2"
        metric_stat {
          metric { namespace = "AWS/AutoScaling" metric_name = "GroupInServiceInstances"
                   dimensions { name = "AutoScalingGroupName" value = "transcode-spot" } }
          stat = "Average"
        }
        return_data = false
      }
    }
  }
}

resource "aws_cloudwatch_event_rule" "spot_warning" {
  name = "spot-interruption-warning"
  event_pattern = jsonencode({ source = ["aws.ec2"], "detail-type" = ["EC2 Spot Instance Interruption Warning"] })
}
```

### Pitfalls and follow-ups
- Single-type, single-AZ Spot is the number-one cause of "Spot is unreliable" complaints.
- SQS visibility timeout shorter than job duration leads to duplicate processing; longer leads to slow recovery. Heartbeat extension solves both.
- The 2-minute notice is best-effort; design for abrupt loss anyway.
- Follow-up: "How do you prove the SLA?" Dashboard of projected completion time and an automatic on-demand escalation rule.
- Follow-up: "Spot for databases?" Generally no, except read-only replicas that can be rebuilt.

---

## Question 5: Kubernetes pods stuck Pending: HPA vs Cluster Autoscaler vs Karpenter

### Scenario
On EKS (1.29), a payments-adjacent API has an HPA (CPU 60%, min 10, max 100). During a load event HPA raises replicas from 10 to 60, but 35 pods sit `Pending` for 6-10 minutes with `0/24 nodes are available: Insufficient cpu`. Cluster Autoscaler (CA) with three managed node groups is installed but scales slowly and sometimes picks the wrong node group. Some pods request 4 vCPU/16 GiB while nodes are `m5.xlarge` (4 vCPU). Fix the capacity pipeline end to end.

### What the interviewer is testing
- Two autoscaling layers: pod-level (HPA/KEDA/VPA) and node-level (CA/Karpenter). Knowing they must cooperate.
- Why requests/limits and bin-packing determine scheduling.
- Understanding of Karpenter's model (provision right-sized nodes just-in-time via EC2 Fleet API, consolidation) versus node-group-based CA.

### Approach
1. **Diagnose.** `kubectl describe pod` events: `FailedScheduling` reasons; `kubectl get nodes -L node.kubernetes.io/instance-type`; check CA logs for "no node group can fit" or "max node group size reached"; check EC2 quotas and subnet IP availability (`kubectl get eniconfig` / VPC CNI warm IP settings). The 4 vCPU pod cannot fit on a 4 vCPU node because of kube-reserved/system-reserved and daemonsets (allocatable is lower than capacity).
2. **Fix requests.** Right-size pod requests from actual usage (VPA in recommendation mode, or Goldilocks) so pods bin-pack. A 4 vCPU request for a service averaging 0.8 vCPU wastes nodes and blocks scheduling.
3. **Use Karpenter** (or CA with many node groups): Karpenter watches unschedulable pods, computes the cheapest instance type set that fits batches of pods, and launches directly with EC2 Fleet in seconds-to-a-minute-and-a-half (node ready typically 60-90 s, verify). It diversifies across instance families and AZs, supports Spot and on-demand, and **consolidates** underused nodes.
4. **Pod disruption and topology.** Add `topologySpreadConstraints` across zones, `PodDisruptionBudget`s so consolidation does not break availability, and `priorityClass` so critical pods preempt low-priority ones.
5. **Overprovisioning buffer.** Run low-priority "pause" pods that reserve headroom (for example 10% of cluster). When real pods arrive, they preempt the pause pods and schedule instantly while Karpenter provisions replacement capacity. This hides node launch latency.
6. **HPA signal.** CPU-based HPA lags; consider KEDA with request rate/queue depth. Tune `behavior.scaleUp` policies (for example allow +100% per 30 s) so HPA does not itself throttle the ramp.
7. **IP exhaustion.** Pending can also mean no free pod IPs: enable prefix delegation in VPC CNI or use custom networking / secondary CIDR (100.64.0.0/10).

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Cluster Autoscaler + managed node groups | Mature, simple mental model | Slow, tied to pre-defined groups, poor bin-packing across shapes | Small, uniform clusters |
| Karpenter | Fast, right-sized, Spot-aware, consolidation | Newer API surface (NodePool/EC2NodeClass), AWS-centric | Heterogeneous workloads on AWS |
| Fargate profiles for pods | No nodes to scale | Per-pod pricing, no DaemonSets, 1 pod per microVM, slower start | Small, isolated workloads |
| Overprovisioning pause pods | Hides node startup latency | Pays for idle headroom | Latency-sensitive scale-out |
| Bigger fixed cluster | No scaling delay | Costly | Very predictable load |
| EKS Auto Mode (verify availability) | Managed Karpenter-like node lifecycle | Less customization, AWS-managed opinions | Teams wanting minimal node ops |

### Decision and trade-offs
Adopt **Karpenter** with a general-purpose NodePool (on-demand + Spot mix, 10+ instance families, ARM and x86 as images allow), a separate on-demand NodePool with taints for payments-critical pods, fix requests via VPA recommendations, add a pause-pod overprovisioner (about 15% headroom), PDBs and topology spread, and KEDA/HPA behavior tuning. Trade-offs: Spot interruptions for non-critical pods, risk of over-consolidation churn (mitigate with `consolidateAfter` and `budgets`), and the learning curve of a new controller. Keep critical stateful pods on on-demand NodePool with `do-not-disrupt` annotations.

### Code
HPA with scale-up behavior and a pause-pod overprovisioner:

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: { name: payments-api, namespace: payments }
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: payments-api }
  minReplicas: 10
  maxReplicas: 100
  metrics:
    - type: Resource
      resource: { name: cpu, target: { type: Utilization, averageUtilization: 60 } }
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 0
      policies:
        - { type: Percent, value: 100, periodSeconds: 30 }
        - { type: Pods, value: 10, periodSeconds: 30 }
      selectPolicy: Max
    scaleDown:
      stabilizationWindowSeconds: 300
---
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: { name: overprovisioning }
value: -10
globalDefault: false
---
apiVersion: apps/v1
kind: Deployment
metadata: { name: overprovisioner, namespace: kube-system }
spec:
  replicas: 6
  selector: { matchLabels: { app: overprovisioner } }
  template:
    metadata: { labels: { app: overprovisioner } }
    spec:
      priorityClassName: overprovisioning
      containers:
        - name: pause
          image: registry.k8s.io/pause:3.9
          resources: { requests: { cpu: "1", memory: 2Gi } }
```

Triage script:

```bash
#!/usr/bin/env bash
set -euo pipefail
NS=payments
kubectl get pods -n "$NS" --field-selector=status.phase=Pending -o name | while read -r p; do
  echo "== $p"
  kubectl describe -n "$NS" "$p" | sed -n '/Events:/,$p' | tail -n 5
done
echo "--- allocatable vs requests per node"
kubectl describe nodes | grep -E "^Name:|cpu |memory |Allocated resources" | head -80
echo "--- karpenter decisions"
kubectl logs -n karpenter deploy/karpenter --since=15m | grep -E "launched nodeclaim|could not schedule|failed" | tail -n 30
```

### Infrastructure as Code (Terraform + Karpenter manifests)
```hcl
module "karpenter" {
  source  = "terraform-aws-modules/eks/aws//modules/karpenter"
  version = "~> 20.0"

  cluster_name                    = module.eks.cluster_name
  enable_v1_permissions           = true
  enable_pod_identity             = true
  create_pod_identity_association = true
  node_iam_role_additional_policies = {
    ssm = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
  }
}
```

```yaml
apiVersion: karpenter.sh/v1
kind: NodePool
metadata: { name: general }
spec:
  template:
    spec:
      nodeClassRef: { group: karpenter.k8s.aws, kind: EC2NodeClass, name: default }
      requirements:
        - { key: karpenter.sh/capacity-type, operator: In, values: ["spot", "on-demand"] }
        - { key: karpenter.k8s.aws/instance-category, operator: In, values: ["c", "m", "r"] }
        - { key: karpenter.k8s.aws/instance-generation, operator: Gt, values: ["4"] }
        - { key: kubernetes.io/arch, operator: In, values: ["amd64", "arm64"] }
      expireAfter: 336h
  limits: { cpu: "2000" }
  disruption:
    consolidationPolicy: WhenEmptyOrUnderutilized
    consolidateAfter: 2m
    budgets: [{ nodes: "10%" }]
---
apiVersion: karpenter.sh/v1
kind: NodePool
metadata: { name: critical }
spec:
  template:
    metadata: { labels: { tier: critical } }
    spec:
      nodeClassRef: { group: karpenter.k8s.aws, kind: EC2NodeClass, name: default }
      taints: [{ key: tier, value: critical, effect: NoSchedule }]
      requirements:
        - { key: karpenter.sh/capacity-type, operator: In, values: ["on-demand"] }
        - { key: karpenter.k8s.aws/instance-category, operator: In, values: ["m"] }
  disruption: { consolidationPolicy: WhenEmpty, consolidateAfter: 10m }
---
apiVersion: karpenter.k8s.aws/v1
kind: EC2NodeClass
metadata: { name: default }
spec:
  amiSelectorTerms: [{ alias: al2023@latest }]
  role: KarpenterNodeRole-prod
  subnetSelectorTerms: [{ tags: { karpenter.sh/discovery: prod } }]
  securityGroupSelectorTerms: [{ tags: { karpenter.sh/discovery: prod } }]
  blockDeviceMappings:
    - deviceName: /dev/xvda
      ebs: { volumeSize: 100Gi, volumeType: gp3, encrypted: true }
```

### Pitfalls and follow-ups
- `@latest` AMI alias in production causes surprise node rolls; pin versions and promote through environments.
- CA and Karpenter must not manage the same nodes. Migrate by moving workloads gradually and scaling CA node groups to a minimal set that runs Karpenter itself.
- Spot interruption handling in Karpenter needs the SQS interruption queue configured.
- PDBs set too strict (`maxUnavailable: 0`) block consolidation and node drains/upgrades forever.
- Follow-up: "Why didn't HPA scale on memory-bound services?" HPA only sees metrics you configure; add memory or custom metrics.
- Follow-up: "How do you upgrade EKS with Karpenter?" Upgrade control plane, then let Karpenter drift-replace nodes to the new AMI under disruption budgets (see Q93).

---

## Question 6: Autoscale connection storm exhausting RDS connections

### Scenario
A Node.js API on ECS (20 tasks, pool size 20 each = 400 connections) talks to RDS PostgreSQL `db.r6g.2xlarge` with `max_connections` around 1,700 (derived from `LEAST({DBInstanceClassMemory/9531392}, 5000)`, verify for your class). A traffic spike scales the service to 120 tasks. Connections jump to 2,400, Postgres returns `FATAL: remaining connection slots are reserved`, CPU on the DB climbs to 90% from context switching, and the whole API fails, including the tasks that were already healthy. Fix it without a database rewrite.

### What the interviewer is testing
- Understanding that PostgreSQL connections are expensive (process per connection, memory per backend, context switching) and that horizontal app scaling multiplies connections.
- Knowledge of pooling layers: in-app pool, sidecar/central proxy (PgBouncer, RDS Proxy), and how pooling modes (session vs transaction) change semantics.
- Ability to reason about capacity as a budget: total connections = tasks x pool size, and what the DB can serve concurrently (roughly 2-4 x vCPU active queries).

### Approach
1. **Do the math.** Active concurrency that a DB can use productively is small: 8 vCPU runs well with maybe 50-100 concurrently active queries. 2,400 mostly idle connections burn memory (5-10 MB each plus work_mem) and add scheduler overhead. Most connections are idle between queries.
2. **Introduce a pooler between app and DB.** RDS Proxy multiplexes many client connections onto fewer DB connections; PgBouncer (transaction pooling) does the same with finer control. Clients connect to the proxy; the proxy keeps, say, 100-200 server connections.
3. **Shrink app pools.** Pool size per task = ceil(peak concurrent queries per task), often 5 not 20. Set `maxLifetime` shorter than any LB/proxy idle timeouts. Set `connectionTimeoutMillis` to fail fast rather than queue forever.
4. **Understand pinning and pooling modes.** RDS Proxy "pins" a client to a server connection when session state is used (`SET`, temp tables, prepared statements in some modes, advisory locks, `LISTEN`). Pinned connections defeat multiplexing; avoid session-level state or use transaction-scoped alternatives (`SET LOCAL`). PgBouncer transaction mode breaks session-level prepared statements unless using protocol-level support in recent versions (verify) or disabling prepares in the driver.
5. **Protect the DB from scaling storms.** Cap max tasks relative to the connection budget, scale at a controlled rate, add jittered retry, and use a circuit breaker so failing DB connections do not trigger retries that worsen saturation. Add `statement_timeout` and `idle_in_transaction_session_timeout` on the server.
6. **Read scaling.** Send read-only queries to replicas (separate pool) with lag-aware routing (Q14).
7. **Observability.** Alarm on `DatabaseConnections`, `DBLoad` vs vCPU, RDS Proxy `ClientConnections` and `DatabaseConnectionsCurrentlySessionPinned`.

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Increase instance size / `max_connections` | Quick | Only postpones, memory-heavy, does not fix idle waste | Emergency stopgap |
| App-level pool tuning only | Free | Still multiplies with replica count | Few app instances |
| RDS Proxy | Managed, IAM auth, failover handling (faster failover), Secrets Manager integration | Extra cost and latency (~1-2 ms), pinning limits, some feature gaps | Lambda/ECS bursty fleets on RDS/Aurora |
| PgBouncer (sidecar or central) | Cheap, flexible modes, mature | You operate it (HA, upgrades), single point if centralized | High-control, cost-sensitive |
| Aurora Serverless v2 / more writers | Scales compute | Does not fix connection model | Variable load, but still needs pooling |
| Data API (Aurora, HTTP) | No connections to manage | Higher latency, throughput limits | Low-QPS/serverless |
| Switch to DynamoDB | Connectionless HTTP | Data model change | New services, key-value access |

### Decision and trade-offs
Deploy **RDS Proxy** in front of the cluster (IAM auth + Secrets Manager), reduce app pool size to 5 per task, set max tasks to a budget that keeps client connections sane, add DB-side timeouts, and route read-only endpoints to a replica proxy endpoint. Trade-offs: extra monthly cost (billed per vCPU of the DB, verify), small added latency, pinning rules to observe. If strict control over pooling mode is needed (for example heavy use of prepared statements), choose PgBouncer on a small ECS service or as a sidecar and accept the operational burden.

### Code
Node.js pool configuration with fail-fast and lifetime settings (using `pg`):

```javascript
const { Pool } = require('pg');

const pool = new Pool({
  host: process.env.DB_PROXY_ENDPOINT,
  port: 5432,
  database: 'orders',
  user: process.env.DB_USER,
  password: async () => signer.getAuthToken(),   // IAM auth token via RDS Signer
  ssl: { rejectUnauthorized: true },
  max: 5,                          // per task; budget = tasks * 5
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 2_000,  // fail fast instead of queueing forever
  maxLifetimeSeconds: 900,         // rotate connections
  statement_timeout: 5_000,
  idle_in_transaction_session_timeout: 10_000,
});

pool.on('error', (err) => console.error('idle client error', err));

async function withTx(fn) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query("SET LOCAL lock_timeout = '2s'"); // SET LOCAL does not pin permanently
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (e) {
    await client.query('ROLLBACK');
    throw e;
  } finally {
    client.release();
  }
}
```

Quick diagnosis queries:

```sql
-- Who holds connections and what are they doing?
SELECT state, wait_event_type, count(*)
FROM pg_stat_activity
WHERE datname = 'orders'
GROUP BY 1, 2
ORDER BY 3 DESC;

-- Connections by application/user
SELECT usename, application_name, count(*) FROM pg_stat_activity GROUP BY 1, 2 ORDER BY 3 DESC;

-- Long idle-in-transaction sessions that hold resources
SELECT pid, now() - xact_start AS xact_age, query
FROM pg_stat_activity
WHERE state = 'idle in transaction' ORDER BY xact_age DESC LIMIT 10;
```

### Infrastructure as Code (Terraform)
```hcl
resource "aws_db_proxy" "orders" {
  name                   = "orders-proxy"
  engine_family          = "POSTGRESQL"
  idle_client_timeout    = 1800
  require_tls            = true
  role_arn               = aws_iam_role.proxy.arn
  vpc_subnet_ids         = var.private_subnet_ids
  vpc_security_group_ids = [aws_security_group.proxy.id]

  auth {
    auth_scheme = "SECRETS"
    iam_auth    = "REQUIRED"
    secret_arn  = aws_secretsmanager_secret.db.arn
  }
}

resource "aws_db_proxy_default_target_group" "orders" {
  db_proxy_name = aws_db_proxy.orders.name
  connection_pool_config {
    max_connections_percent      = 60   # share of DB max_connections the proxy may use
    max_idle_connections_percent = 30
    connection_borrow_timeout    = 5
  }
}

resource "aws_db_proxy_target" "orders" {
  db_proxy_name          = aws_db_proxy.orders.name
  target_group_name      = aws_db_proxy_default_target_group.orders.name
  db_instance_identifier = aws_db_instance.orders.identifier
}

resource "aws_db_parameter_group" "pg" {
  name   = "orders-pg15"
  family = "postgres15"
  parameter { name = "idle_in_transaction_session_timeout" value = "10000" }
  parameter { name = "statement_timeout"                    value = "5000" }
}

resource "aws_cloudwatch_metric_alarm" "pinned" {
  alarm_name          = "rds-proxy-pinned-high"
  namespace           = "AWS/RDS"
  metric_name         = "DatabaseConnectionsCurrentlySessionPinned"
  dimensions          = { ProxyName = aws_db_proxy.orders.name }
  statistic           = "Average"
  period              = 60
  evaluation_periods  = 5
  threshold           = 50
  comparison_operator = "GreaterThanThreshold"
}
```

### Pitfalls and follow-ups
- RDS Proxy does not remove the need for sane queries; a slow query holding a server connection still starves the pool.
- Proxy `max_connections_percent` of 100 leaves no room for admin or migration sessions; reserve capacity.
- Lambda plus RDS without a proxy is the classic version of this failure; with Lambda, concurrency x pool size can explode.
- Follow-up: "Why not just raise `max_connections`?" Memory per backend and context-switch overhead degrade throughput before the cap is reached.
- Follow-up: "How does failover behave?" RDS Proxy keeps client connections open and reconnects to the new writer, reducing failover time seen by apps, but in-flight transactions still fail and must be retried idempotently.

---

## Question 7: Graceful shutdown and connection draining (5xx at every release)

### Scenario
Every deploy to an ECS service behind an ALB produces a 1-2 minute burst of 502/504 and about 300 failed requests out of 120k. The service runs a Java app with 30 s median request time for exports and a few WebSocket-like long polls. ECS stops old tasks, ALB deregistration delay is the default 300 s, but the container exits within 2 s of SIGTERM because the entrypoint is a shell script that does not forward signals. Engineers also see `Connection reset by peer`. Make deploys invisible.

### What the interviewer is testing
- The exact sequence on shutdown: deregistration from the load balancer, in-flight request completion, SIGTERM handling, `stopTimeout`/`terminationGracePeriodSeconds`, SIGKILL.
- Race conditions: LB still sends traffic after SIGTERM (target deregistration is eventually consistent), keep-alive connection reuse, health check lag.
- Signal propagation in containers (PID 1, shell wrappers, `exec`).

### Approach
1. **Understand the sequence (ECS).** On task stop: ECS marks task draining; the ALB target is deregistered and enters `draining` for `deregistration_delay` seconds (in-flight requests may finish; new connections stop); ECS sends SIGTERM to the container; after `stopTimeout` (default 30 s, max 120 s on Fargate, verify) sends SIGKILL. The two timers are independent: if the app exits before the LB stops routing, clients see resets; if SIGKILL arrives before in-flight work finishes, requests are cut.
2. **Fix PID 1 and signals.** Use `exec java ...` in entrypoint scripts or `tini`/`--init` so SIGTERM reaches the JVM. In Kubernetes, same rule.
3. **Implement graceful shutdown in the app.** On SIGTERM: (a) flip readiness to failing so health checks mark unhealthy, (b) wait a short "propagation delay" (5-15 s) because LB/endpoint updates are eventual, continuing to serve, (c) stop accepting new connections, (d) wait for in-flight requests (bounded), (e) close pools, exit 0.
4. **Align timers.** `deregistration_delay` should be at least p99 request duration but not 300 s if requests are short; `stopTimeout` >= propagation delay + max drain time. For 30 s exports: deregistration 60 s, stopTimeout 90-120 s, app drain timeout 75 s.
5. **Keep-alive handling.** Set the app's keep-alive timeout greater than the ALB idle timeout (default 60 s) to avoid races where the app closes an idle connection the ALB thinks is open (a source of 502s, Q22), and send `Connection: close` during draining so clients reconnect.
6. **Deployment settings.** `minimumHealthyPercent=100`, `maximumPercent=200`, circuit breaker with rollback, and for risk control use blue/green (Q8).
7. **Long-lived connections.** For WebSockets, send a close frame with a reconnect hint and let the client reconnect with jitter to avoid a herd.

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Fix signals + graceful shutdown in app | Correct, cheap | Needs code per framework | Always do this |
| Large `sleep` in preStop/entrypoint | Simple propagation wait | Hides bugs, not tied to actual in-flight work | Quick mitigation or Kubernetes preStop |
| Reduce deregistration delay only | Faster deploys | Cuts in-flight requests if too low | Short requests only |
| Blue/green via CodeDeploy | Old fleet keeps serving until switch, instant rollback | More infra during deploy, longer setup | Risk-sensitive services |
| Client retries (idempotent) | Masks residual failures | Needs idempotency, could amplify load | Defense in depth |
| Service mesh with draining (Envoy) | Fine-grained connection draining | Complexity | Large mesh deployments |

### Decision and trade-offs
Implement app-level graceful shutdown with a readiness flip + 10 s propagation delay + bounded in-flight drain, fix PID 1 via `tini`/`exec`, set deregistration delay 60 s and `stopTimeout` 120 s, keep-alive timeout at 75 s (above ALB 60 s), rolling deploy 100/200 with circuit breaker. Trade-off: deploys take longer (each task waits up to ~2 minutes to terminate); accepted for zero visible errors. For exports longer than the drain window, move them to async jobs (SQS + worker) so a deploy never interrupts them.

### Code
Spring Boot graceful shutdown settings:

```yaml
# application.yml
server:
  shutdown: graceful
  tomcat:
    keep-alive-timeout: 75000
spring:
  lifecycle:
    timeout-per-shutdown-phase: 75s
management:
  endpoint:
    health:
      probes: { enabled: true }
  endpoints:
    web: { exposure: { include: health } }
```

Go service that does it by hand:

```go
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

var draining atomic.Bool

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if draining.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		if draining.Load() {
			w.Header().Set("Connection", "close")
		}
		time.Sleep(2 * time.Second)
		w.Write([]byte("ok"))
	})

	srv := &http.Server{Addr: ":8080", Handler: mux, IdleTimeout: 75 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig

	draining.Store(true)                     // fail health checks
	time.Sleep(10 * time.Second)             // let LB stop routing
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {   // waits for in-flight, closes idle conns
		log.Printf("forced shutdown: %v", err)
	}
}
```

Entrypoint that forwards signals:

```bash
#!/bin/sh
set -e
# exec replaces the shell so the JVM is PID 1 and receives SIGTERM directly
exec java $JAVA_OPTS -jar /app/app.jar
```

### Infrastructure as Code (Terraform)
```hcl
resource "aws_lb_target_group" "api" {
  name                 = "api-tg"
  port                 = 8080
  protocol             = "HTTP"
  target_type          = "ip"
  vpc_id               = var.vpc_id
  deregistration_delay = 60
  health_check {
    path                = "/healthz"
    interval            = 10
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb" "api" {
  name               = "api-alb"
  load_balancer_type = "application"
  subnets            = var.public_subnet_ids
  security_groups    = [aws_security_group.alb.id]
  idle_timeout       = 60
}

resource "aws_ecs_task_definition" "api" {
  family                   = "api"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 2048
  execution_role_arn       = aws_iam_role.exec.arn
  container_definitions = jsonencode([{
    name         = "app"
    image        = var.image
    essential    = true
    stopTimeout  = 120
    linuxParameters = { initProcessEnabled = true }   # tini as PID 1
    portMappings = [{ containerPort = 8080 }]
  }])
}

resource "aws_ecs_service" "api" {
  name            = "api"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  desired_count   = 6
  launch_type     = "FARGATE"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  deployment_circuit_breaker { enable = true rollback = true }
  health_check_grace_period_seconds  = 60
  network_configuration { subnets = var.private_subnet_ids security_groups = [aws_security_group.api.id] }
  load_balancer { target_group_arn = aws_lb_target_group.api.arn container_name = "app" container_port = 8080 }
}
```

### Pitfalls and follow-ups
- Measuring: use ALB access logs to correlate `elb_status_code` 502/504 with task stop times; check `target_status_code` `-` and `error_reason`.
- On Kubernetes, the equivalent is `preStop: sleep 10`, readiness probe, `terminationGracePeriodSeconds`, and `PodDisruptionBudget`; remember endpoint propagation is asynchronous.
- A graceful drain must be bounded; otherwise a hung request blocks the deploy.
- Follow-up: "What about requests longer than stopTimeout?" Make them resumable or asynchronous.
- Follow-up: "How do you test this?" Run load (k6) during a deploy in staging and assert zero non-2xx.

---

## Question 8: Zero-downtime deploys: rolling vs blue/green vs canary

### Scenario
A payments API (40 tasks on ECS, ~8k req/s) had two incidents this quarter: a bad release that passed tests but increased p99 from 120 ms to 900 ms (caught after 25 minutes), and a DB-incompatible release that could not be rolled back quickly. Leadership asks for a deploy strategy that limits blast radius and gives sub-minute rollback. Choose and implement one.

### What the interviewer is testing
- Differences and failure modes of rolling, blue/green, canary, and linear/all-at-once.
- Automatic verification: metrics-based gates and automatic rollback.
- Coupling to data: expand/contract migrations so rollback is safe (Q15, Q76).
- Awareness of feature flags as a decoupling tool between deploy and release.

### Approach
1. **Define the bake signals.** SLO-linked metrics: 5xx rate, p99 latency, saturation, business metric (payment success rate). Compare canary vs baseline, not vs absolute thresholds, to avoid noise.
2. **Pick the strategy by risk and cost.**
   - Rolling: replace tasks in batches. Cheap, but old and new versions co-exist and rollback means another rolling deploy (minutes).
   - Blue/green: stand up full new fleet, shift traffic at the LB, keep old fleet for fast rollback. Needs 2x capacity during deploy and database compatibility.
   - Canary: send 1-5% of traffic to new version, then step up with automated analysis. Smallest blast radius.
3. **Implement canary with ALB weighted target groups.** CodeDeploy for ECS supports `CodeDeployDefault.ECSCanary10Percent5Minutes`, `ECSLinear10PercentEvery1Minutes`, and `ECSAllAtOnce` with CloudWatch alarm-based rollback and lifecycle hooks (`BeforeAllowTraffic`, `AfterAllowTraffic` Lambda validation).
4. **Data compatibility.** Every release must be backward compatible with the previous schema and previous release (N-1). Use expand/contract: add nullable columns/new tables first, deploy code that writes both, backfill, switch reads, then drop later. Never combine a destructive migration with code deploy.
5. **Decouple release from deploy.** Ship new code dark behind a feature flag (AppConfig, Q79); roll out the flag by percentage; kill switch is instant and independent of deploy.
6. **Automate rollback.** CodeDeploy alarm triggers; Argo Rollouts `AnalysisTemplate` on Kubernetes. Rollback must route traffic back without rebuilding anything.
7. **Handle stateful concerns.** Sticky sessions, in-flight websockets, cache warming, and message consumers (two versions consuming the same queue must handle both message formats).

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Rolling (ECS default) | No extra capacity, simple | Slow rollback, mixed versions, weak verification | Low-risk, internal services |
| Blue/green (CodeDeploy) | Instant rollback, test the green fleet before traffic | Double capacity, DB must be compatible | Critical services with clear health signals |
| Canary (CodeDeploy canary / Argo Rollouts / App Mesh) | Smallest blast radius, real-traffic validation | More tooling, needs good metrics and enough traffic | High-traffic customer-facing services |
| Linear | Gradual with predictable steps | Slower | Medium-risk changes |
| Feature flags only | Instant, per-cohort rollouts | Code-path complexity, flag debt | Behavior changes within same binary |
| Shadow/mirror traffic | Zero user impact validation | Side-effects must be suppressed, cost | Read paths, new algorithms |

### Decision and trade-offs
Use **CodeDeploy blue/green with canary traffic shifting** (`ECSCanary10Percent5Minutes`) plus alarm-based automatic rollback (5xx, p99, payment-success alarms) and a `BeforeAllowTraffic` smoke-test hook, combined with **expand/contract migrations** and **feature flags** for behavior changes. Trade-offs: 2x capacity for ~15 minutes during each deploy (cost), longer pipeline, need for reliable alarms (a flaky alarm causes false rollbacks; mitigate with composite alarms and minimum request counts). For low-risk internal services keep rolling with the circuit breaker.

### Code
CodeDeploy lifecycle hook (Lambda) that smoke-tests the green fleet via the test listener:

```python
import boto3, urllib.request, json

codedeploy = boto3.client("codedeploy")
TEST_URL = "http://internal-test-listener.example.com:8443"

def handler(event, context):
    deployment_id = event["DeploymentId"]
    hook_id = event["LifecycleEventHookExecutionId"]
    status = "Succeeded"
    try:
        for path in ["/healthz", "/v1/payments/dry-run"]:
            with urllib.request.urlopen(TEST_URL + path, timeout=3) as r:
                if r.status != 200:
                    raise RuntimeError(f"{path} returned {r.status}")
    except Exception as e:
        print("smoke test failed:", e)
        status = "Failed"
    codedeploy.put_lifecycle_event_hook_execution_status(
        deploymentId=deployment_id, lifecycleEventHookExecutionId=hook_id, status=status)
```

Expand/contract migration sequence (SQL):

```sql
-- Release N (expand): additive, backward compatible
ALTER TABLE payments ADD COLUMN currency_code CHAR(3);              -- nullable
CREATE INDEX CONCURRENTLY idx_payments_currency ON payments(currency_code);

-- Release N+1: code writes both old and new columns, reads old.
-- Backfill in batches
UPDATE payments SET currency_code = 'USD'
WHERE id BETWEEN $1 AND $2 AND currency_code IS NULL;

-- Release N+2: code reads new column. Verify, then:
-- Release N+3 (contract): only after N-1 versions are gone
ALTER TABLE payments ALTER COLUMN currency_code SET NOT NULL;
-- ALTER TABLE payments DROP COLUMN legacy_currency;
```

### Infrastructure as Code (Terraform)
```hcl
resource "aws_codedeploy_app" "api" {
  name             = "payments-api"
  compute_platform = "ECS"
}

resource "aws_codedeploy_deployment_group" "api" {
  app_name               = aws_codedeploy_app.api.name
  deployment_group_name  = "prod"
  service_role_arn       = aws_iam_role.codedeploy.arn
  deployment_config_name = "CodeDeployDefault.ECSCanary10Percent5Minutes"

  deployment_style {
    deployment_option = "WITH_TRAFFIC_CONTROL"
    deployment_type   = "BLUE_GREEN"
  }

  blue_green_deployment_config {
    deployment_ready_option { action_on_timeout = "CONTINUE_DEPLOYMENT" }
    terminate_blue_instances_on_deployment_success {
      action                           = "TERMINATE"
      termination_wait_time_in_minutes = 15
    }
  }

  ecs_service {
    cluster_name = aws_ecs_cluster.main.name
    service_name = aws_ecs_service.api.name
  }

  load_balancer_info {
    target_group_pair_info {
      prod_traffic_route { listener_arns = [aws_lb_listener.https.arn] }
      test_traffic_route { listener_arns = [aws_lb_listener.test.arn] }
      target_group { name = aws_lb_target_group.blue.name }
      target_group { name = aws_lb_target_group.green.name }
    }
  }

  auto_rollback_configuration {
    enabled = true
    events  = ["DEPLOYMENT_FAILURE", "DEPLOYMENT_STOP_ON_ALARM"]
  }

  alarm_configuration {
    enabled = true
    alarms  = [aws_cloudwatch_metric_alarm.canary_5xx.alarm_name, aws_cloudwatch_metric_alarm.canary_p99.alarm_name]
  }
}

resource "aws_cloudwatch_metric_alarm" "canary_p99" {
  alarm_name          = "payments-p99-high"
  namespace           = "AWS/ApplicationELB"
  metric_name         = "TargetResponseTime"
  extended_statistic  = "p99"
  dimensions          = { LoadBalancer = aws_lb.api.arn_suffix }
  period              = 60
  evaluation_periods  = 3
  datapoints_to_alarm = 2
  threshold           = 0.5
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
}
```

Kubernetes equivalent (Argo Rollouts):

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Rollout
metadata: { name: payments-api }
spec:
  replicas: 20
  strategy:
    canary:
      steps:
        - setWeight: 5
        - pause: { duration: 5m }
        - analysis: { templates: [{ templateName: success-rate }] }
        - setWeight: 25
        - pause: { duration: 5m }
        - setWeight: 100
```

### Pitfalls and follow-ups
- A canary on 1% of 8k req/s is 80 req/s, which is enough to see error rates but not rare-path bugs; pair with synthetic tests for low-traffic endpoints.
- Alarm `treat_missing_data` mistakes silently disable rollback gates.
- Blue/green with background consumers (SQS, Kafka) means both fleets consume; ensure messages are compatible or scale green consumers up only after cutover.
- Follow-up: "How do you roll back a DB change?" You do not; you design forward-only, compatible changes and use flags.
- Follow-up: "Canary vs feature flags?" Canary validates a build; flags validate behavior. Use both.

---

## Question 9: Right-sizing and compute cost: Graviton, Savings Plans, Spot

### Scenario
The monthly EC2/Fargate bill is $420K. Analysis shows: average fleet CPU 14%, memory 38%; 70% of spend is steady 24x7 baseline, 30% is variable; many instances are 2-3 generations old (`m4`, `c4`); all x86; services are Java, Go, Node, with some Python native-extension dependencies. The CFO wants 30% savings in a quarter without risking reliability. Produce a plan.

### What the interviewer is testing
- Systematic cost levers in the right order: eliminate waste, right-size, modernize (generation/Graviton), then commit (Savings Plans/RIs), then Spot for tolerant workloads.
- Risk management: performance testing before shifting architectures, commitment sizing based on baseline, not peak.
- Understanding of Savings Plan types (Compute vs EC2 Instance), coverage vs utilization, and the regret of over-commitment.

### Approach
1. **Baseline and tagging.** Use Cost Explorer + CUR/Athena with cost allocation tags (`team`, `service`, `env`) to identify top 20 spend items. Without ownership data, right-sizing becomes a political fight.
2. **Eliminate waste (week 1-2).** Non-prod schedules (stop dev/staging nights and weekends, saving ~65% on those), unattached EBS, old snapshots, idle load balancers, over-retained logs, orphaned NAT gateways.
3. **Right-size (weeks 2-6).** AWS Compute Optimizer recommendations (look at 14+ days, ideally with memory metrics from the CloudWatch agent, since default metrics omit memory). Prioritize by savings x safety. At 14% CPU average, many fleets can drop a size or move to burstable/`m7g`. Use p95/p99 utilization, not average, and keep headroom per SLO. Apply canary: change one AZ or 10% of the ASG, compare latency.
4. **Modernize generation and architecture (weeks 4-10).** Newer generations give better price/performance; **Graviton (arm64)** typically gives about 20% lower price and often 10-40% better performance for suitable workloads (verify per workload). JVM/Go/Node mostly work after rebuilding multi-arch images; Python wheels with native extensions need arm64 builds; verify base images and agents. Build multi-arch images (`docker buildx`), run the full test suite and load test on arm64, then shift gradually via ASG mixed instances or ECS task `runtimePlatform`.
5. **Commit (after right-sizing).** Commit to baseline only. Compute Savings Plans (flexible across instance family, size, region, OS, and apply to Fargate and Lambda) typically save up to ~66% at 3 years (verify); EC2 Instance Savings Plans give slightly deeper discounts but lock family/region. Start by covering 60-70% of the post-optimization steady baseline with a 1-year plan, step up in layers (laddering) every quarter to avoid cliff expirations. Standard RIs only when you need capacity reservations or have RDS/ElastiCache/OpenSearch (separate RI products).
6. **Spot for tolerant fleets (Q4).** CI runners, batch, stateless workers, Karpenter non-critical pools.
7. **Autoscale-in aggressively** with sane scale-in protections and use scheduled scaling for business-hour patterns.
8. **Governance.** Budgets and anomaly detection (Q80), monthly unit-cost review (cost per 1k requests), and engineering KPIs.

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Right-size only | Low risk, immediate | Needs metrics (memory), manual effort | First step always |
| Graviton migration | ~20% cheaper, often faster | Build/test effort, native dependency gaps | Interpreted/JVM/Go services, containers |
| Compute Savings Plan | Flexible, applies to EC2/Fargate/Lambda | Commitment, applies after other discounts | Baseline spend with architecture drift |
| EC2 Instance Savings Plan / Standard RI | Deeper discount for locked family | Lock-in to family/region | Very stable fleets |
| Spot | 50-90% discounts (varies) | Interruptions | Fault-tolerant workloads |
| Serverless re-platform | Pay per use | Re-architecture, cost cliff at steady load | Spiky, low-utilization services |
| Reserved capacity via ODCR | Guaranteed capacity | Costs even if unused unless covered by SP | Compliance/launch events needing capacity guarantee |

### Decision and trade-offs
Sequence: (1) shut down waste and schedule non-prod (target 8-10% of bill), (2) right-size using Compute Optimizer with memory metrics (8-12%), (3) Graviton for services passing arm64 load tests (6-10% on those), (4) layer a 1-year Compute Savings Plan on 65% of the post-optimization baseline (10-15% of the remaining bill), (5) Spot for CI/batch. Expected total 30-40%. Trade-offs: engineering time (build pipelines for multi-arch), risk of commitment mismatch (mitigated by sizing after right-sizing and laddering), and regression risk (mitigated with canaries and load tests). Avoid 3-year no-upfront commitments until the architecture roadmap is stable.

### Code
Pull Compute Optimizer recommendations and rank by savings (Python):

```python
import boto3
co = boto3.client("compute-optimizer")

def top_savings(limit=25):
    recs = []
    paginator = co.get_paginator("get_ec2_instance_recommendations")
    for page in paginator.paginate():
        for r in page["instanceRecommendations"]:
            if r["finding"] not in ("OVER_PROVISIONED",):
                continue
            best = r["recommendationOptions"][0]
            savings = best.get("savingsOpportunity", {}).get("estimatedMonthlySavings", {}).get("value", 0)
            recs.append((savings, r["instanceArn"], r["currentInstanceType"], best["instanceType"],
                         best["performanceRisk"]))
    return sorted(recs, reverse=True)[:limit]

for s, arn, cur, rec, risk in top_savings():
    print(f"${s:8.0f}/mo  {cur:>12} -> {rec:<12} risk={risk}  {arn.split('/')[-1]}")
```

Athena query on CUR to find spend by service/tag:

```sql
SELECT line_item_product_code,
       resource_tags_user_team AS team,
       round(sum(line_item_unblended_cost), 0) AS cost
FROM cur_db.cur_table
WHERE year = '2026' AND month = '11'
  AND line_item_line_item_type IN ('Usage', 'SavingsPlanCoveredUsage')
GROUP BY 1, 2
ORDER BY cost DESC
LIMIT 25;
```

Multi-arch image build:

```bash
docker buildx create --use --name multiarch || true
docker buildx build --platform linux/amd64,linux/arm64 \
  -t 111122223333.dkr.ecr.us-east-1.amazonaws.com/orders:2.4.0 --push .
```

### Infrastructure as Code (Terraform)
```hcl
# Off-hours scheduling for non-prod ASG
resource "aws_autoscaling_schedule" "stage_down" {
  scheduled_action_name  = "stage-nightly-down"
  autoscaling_group_name = aws_autoscaling_group.staging.name
  recurrence             = "0 2 * * MON-FRI"   # UTC
  min_size               = 0
  max_size               = 0
  desired_capacity       = 0
}
resource "aws_autoscaling_schedule" "stage_up" {
  scheduled_action_name  = "stage-morning-up"
  autoscaling_group_name = aws_autoscaling_group.staging.name
  recurrence             = "0 12 * * MON-FRI"
  min_size               = 2
  max_size               = 10
  desired_capacity       = 2
}

# Graviton mixed fleet for a service
resource "aws_autoscaling_group" "svc" {
  name                = "svc"
  min_size            = 6
  max_size            = 60
  vpc_zone_identifier = var.private_subnet_ids
  mixed_instances_policy {
    instances_distribution {
      on_demand_base_capacity                  = 6
      on_demand_percentage_above_base_capacity = 50
      spot_allocation_strategy                 = "price-capacity-optimized"
    }
    launch_template {
      launch_template_specification {
        launch_template_id = aws_launch_template.svc_arm.id
        version            = "$Latest"
      }
      override { instance_type = "m7g.large" }
      override { instance_type = "m6g.large" }
      override { instance_type = "c7g.xlarge" }
    }
  }
}

# Budget guardrail
resource "aws_budgets_budget" "compute" {
  name         = "compute-monthly"
  budget_type  = "COST"
  limit_amount = "300000"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  cost_filter { name = "Service" values = ["Amazon Elastic Compute Cloud - Compute"] }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 90
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = ["finops@example.com"]
  }
}
```

### Pitfalls and follow-ups
- Buying Savings Plans before right-sizing locks in waste (you commit to dollars per hour, so shrinking later strands the commitment).
- Compute Optimizer without the CloudWatch agent memory metric can recommend sizes that OOM; install the agent.
- Burstable instances (`t3/t4g`) can throttle under sustained load (CPU credits); check `CPUSurplusCreditBalance`, and unlimited mode adds cost.
- Graviton: check observability agents, security agents, and JNI/native libraries.
- Follow-up: "How do you measure success?" Unit cost (cost per 1k requests or per order), not total spend, since growth raises totals legitimately.
- Follow-up: "1-year vs 3-year?" Ladder 1-year purchases quarterly; add 3-year only for the most certain 30-40% of baseline.

---

## Question 10: AZ failure: surviving loss of one AZ with static stability

### Scenario
A three-AZ deployment (us-east-1a/b/c) of a booking service: ALB, ECS on EC2, Aurora PostgreSQL (writer in 1a, readers in 1b and 1c), ElastiCache Redis (primary in 1a, replica in 1b), NAT gateways one per AZ, a single-AZ EFS mount target, and a legacy singleton job runner in 1a. During an AZ-1a impairment, the team found: the writer failover took 90 s and dropped 3 minutes of traffic because the app cached the old writer IP; the ASG tried to launch replacements in the failed AZ; the remaining AZs hit 95% CPU because capacity was provisioned for 3 AZs at 60% each (so 2 AZs would carry 90%); the singleton job runner was down for an hour. Design for AZ loss.

### What the interviewer is testing
- **Static stability**: the system should keep working during AZ loss without needing control-plane actions (launching instances, changing DNS manually) at the moment of failure.
- Capacity math for N-1 AZ tolerance: with 3 AZs, each must run at most ~66% of the load it can handle (so 2 AZs carry 100%/2 = 50% each of total... precisely, provision to N+1: total capacity >= peak x 3/2).
- Identification of single points of failure and zonal dependencies (EFS mount targets, NAT, single-AZ caches, singleton jobs, cross-AZ chatter).

### Approach
1. **Inventory zonal dependencies.** For each component ask: zonal or regional? What happens if its AZ disappears? Regional (managed multi-AZ): ALB, S3, DynamoDB, SQS, Lambda. Zonal: EC2, EBS, NAT gateway, EFS mount targets (the file system is regional but each mount target is in an AZ; clients should use the mount target in their own AZ), ElastiCache nodes, RDS Multi-AZ standby, subnets.
2. **Capacity.** Provision so that after losing one of three AZs the remaining two operate at target utilization. If peak is P and each instance handles C, run at least ceil(1.5 x P / C) instances across 3 AZs (each AZ at 50% of what it could handle, giving 75%... use: with 3 AZs and tolerance of 1, steady-state utilization should not exceed 66% of capacity in each AZ). Overprovision rather than rely on scale-out during a failure (new instance launches in the surviving AZs may contend for capacity as everyone fails over simultaneously, and APIs may be degraded). That is static stability.
3. **ASG configuration.** Span all AZs, enable **AZ rebalancing**, health checks via ELB, and consider ARC **zonal shift** (Route 53 Application Recovery Controller) to shift ALB/NLB traffic away from an impaired AZ in minutes; zonal autoshift can do it automatically on AWS-detected events (verify availability and supported resources).
4. **Data tier.** Aurora: clusters have a shared storage volume replicated across 3 AZs; failover promotes a reader (typically 30-60 s; with RDS Proxy or the AWS Advanced JDBC wrapper failover is faster, verify). Ensure the app uses the **cluster endpoint** (not instance IPs), sets DNS TTL low and avoids JVM DNS caching forever (`networkaddress.cache.ttl=10`), and retries idempotently on connection errors. Keep at least one reader in each AZ with failover priority tiers.
5. **Cache.** ElastiCache Redis with Multi-AZ and automatic failover, replicas in other AZs, cluster mode with shards spread across AZs. App must tolerate cache loss (cold cache stampede protection, Q18).
6. **Network.** One NAT gateway per AZ with route tables per AZ so that an AZ's loss only affects its own egress; do not route all AZs through a single NAT (also avoids cross-AZ data charges). Use VPC endpoints for S3/DynamoDB.
7. **Singletons.** Replace singleton job runner with leader election (DynamoDB conditional write lease, Q58) across AZs or use a managed scheduler (EventBridge Scheduler + Lambda/ECS) so no host is a single point of failure.
8. **Test.** Use AWS FIS actions (`aws:network:disrupt-connectivity` scoped to a subnet/AZ, `aws:ec2:stop-instances` by AZ tag, `aws:rds:failover-db-cluster`) in game days (Q64), and measure RTO.

### Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| Multi-AZ, N+1 overprovisioned (static stability) | Fast, no control-plane dependence | Extra steady cost (~33-50% headroom) | Tier-0/1 services |
| Multi-AZ, rely on autoscale at failure | Cheaper | Slow, can fail if capacity is scarce or APIs are impaired | Tier-2/3 services |
| ARC zonal shift / autoshift | Rapid removal of impaired AZ from ALB/NLB, built-in | Limited to supported resources; still need capacity | ALB/NLB based services |
| Single AZ per cell/stack (cell-based) | Strong isolation, simpler failure domains | More complex routing, data replication across cells | Large platforms (Q62) |
| Multi-region active-active | Survives region failure too | Highest complexity and cost | Regional-failure tolerance required (Q63, Q67) |
| Two AZs only | Cheaper | Losing one AZ halves capacity and removes quorum for some systems | Low-criticality only |

### Decision and trade-offs
Design for **N-1 AZ tolerance with static stability**: run at most ~65% utilization per AZ at peak, ASG across 3 AZs with rebalancing, NAT per AZ, Aurora cluster endpoint with writer failover tested and RDS Proxy, Redis Multi-AZ, EFS mount-target-per-AZ or move to S3/DynamoDB where possible, singleton replaced by lease-based leader election, ARC zonal shift runbook (and autoshift if available). Trade-offs: ~35-50% additional steady-state compute versus a bare-minimum design; more NAT gateway fixed cost; engineering time for idempotent retries and game days. Accept for services whose AZ-loss downtime cost exceeds the headroom cost.

### Code
Lease-based leader election with DynamoDB (Python) to replace the singleton job runner:

```python
import time, uuid, boto3
from botocore.exceptions import ClientError

ddb = boto3.client("dynamodb")
TABLE, KEY = "leases", "job-runner"
ME = str(uuid.uuid4())
TTL = 20  # seconds

def try_acquire():
    now = int(time.time())
    try:
        ddb.put_item(
            TableName=TABLE,
            Item={"lease": {"S": KEY}, "owner": {"S": ME}, "expires": {"N": str(now + TTL)}},
            ConditionExpression="attribute_not_exists(#l) OR #e < :now OR #o = :me",
            ExpressionAttributeNames={"#l": "lease", "#e": "expires", "#o": "owner"},
            ExpressionAttributeValues={":now": {"N": str(now)}, ":me": {"S": ME}},
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise

while True:
    if try_acquire():
        run_scheduled_jobs_once()      # must be idempotent; lease can be lost mid-run
    time.sleep(TTL / 3)
```

JVM DNS caching fix and failover-friendly JDBC (Aurora):

```bash
# JVM options: do not cache DNS forever, so writer endpoint changes are seen quickly
JAVA_OPTS="-Dnetworkaddress.cache.ttl=10 -Dnetworkaddress.cache.negative.ttl=2"
# JDBC URL using AWS Advanced JDBC Wrapper failover plugin (verify current syntax)
# jdbc:aws-wrapper:postgresql://orders.cluster-xxxx.us-east-1.rds.amazonaws.com:5432/orders?wrapperPlugins=failover,efm2
```

AZ capacity check script:

```python
import math
def instances_needed(peak_rps, rps_per_instance, azs=3, tolerated_az_loss=1, target_util=0.7):
    surviving = azs - tolerated_az_loss
    total = math.ceil(peak_rps / (rps_per_instance * target_util))   # needed after loss
    per_az = math.ceil(total / surviving)
    return per_az * azs, per_az

total, per_az = instances_needed(peak_rps=12000, rps_per_instance=150)
print(f"run {total} instances total ({per_az} per AZ) to survive loss of one AZ at 70% util")
```

### Infrastructure as Code (Terraform)
```hcl
# One NAT gateway per AZ, route tables per AZ
resource "aws_nat_gateway" "per_az" {
  for_each      = aws_subnet.public
  allocation_id = aws_eip.nat[each.key].id
  subnet_id     = each.value.id
}
resource "aws_route_table" "private" {
  for_each = aws_subnet.private
  vpc_id   = aws_vpc.main.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.per_az[each.key].id
  }
}

# ASG across AZs with rebalancing, sized for N-1
resource "aws_autoscaling_group" "booking" {
  name                      = "booking"
  min_size                  = 18          # 6 per AZ
  max_size                  = 90
  vpc_zone_identifier       = [for s in aws_subnet.private : s.id]
  health_check_type         = "ELB"
  target_group_arns         = [aws_lb_target_group.booking.arn]
  launch_template { id = aws_launch_template.booking.id version = "$Latest" }
  availability_zone_distribution { capacity_distribution_strategy = "balanced-best-effort" }
}

# Aurora with a reader in each AZ and failover tiers
resource "aws_rds_cluster" "booking" {
  cluster_identifier        = "booking"
  engine                    = "aurora-postgresql"
  availability_zones        = ["us-east-1a", "us-east-1b", "us-east-1c"]
  storage_encrypted         = true
  backup_retention_period   = 14
  deletion_protection       = true
}
resource "aws_rds_cluster_instance" "node" {
  for_each             = toset(["us-east-1a", "us-east-1b", "us-east-1c"])
  identifier           = "booking-${each.key}"
  cluster_identifier   = aws_rds_cluster.booking.id
  instance_class       = "db.r6g.2xlarge"
  engine               = aws_rds_cluster.booking.engine
  availability_zone    = each.key
  promotion_tier       = each.key == "us-east-1a" ? 0 : 1
}

# Redis Multi-AZ with automatic failover
resource "aws_elasticache_replication_group" "cache" {
  replication_group_id       = "booking-cache"
  description                = "booking cache"
  node_type                  = "cache.r6g.large"
  num_node_groups            = 3
  replicas_per_node_group    = 1
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
}

# Game-day experiment: stop instances in one AZ (FIS)
resource "aws_fis_experiment_template" "az_loss" {
  description = "Stop all booking instances in us-east-1a"
  role_arn    = aws_iam_role.fis.arn
  stop_condition { source = "aws:cloudwatch:alarm" value = aws_cloudwatch_metric_alarm.booking_5xx.arn }
  action {
    name      = "stop-az-a"
    action_id = "aws:ec2:stop-instances"
    target { key = "Instances" value = "az-a-instances" }
    parameter { key = "startInstancesAfterDuration" value = "PT15M" }
  }
  target {
    name           = "az-a-instances"
    resource_type  = "aws:ec2:instance"
    selection_mode = "ALL"
    resource_tag { key = "Service" value = "booking" }
    filter { path = "Placement.AvailabilityZone" values = ["us-east-1a"] }
  }
}
```

### Pitfalls and follow-ups
- "Multi-AZ" RDS (non-Aurora) uses a standby you cannot read from; failover changes the DNS CNAME, so DNS TTL and client caching matter.
- Cross-AZ traffic is charged (verify current rate); AZ-aware routing (topology-aware hints, zone-affinity in clients) saves money but can unbalance load during failure; do not hard-pin.
- AZ names map differently per account (`us-east-1a` in your account is not the same physical AZ as in another); use AZ IDs (`use1-az1`) when coordinating across accounts.
- Quorum systems (ZooKeeper, etcd, Kafka KRaft) need 3 AZs to survive one loss; two AZs cannot.
- Follow-up: "Why not rely on autoscaling?" During an AZ event, many customers scale simultaneously and control-plane/capacity pressure rises; static headroom has no dependency on APIs working.
- Follow-up: "How would this change for regional failure?" Move to multi-region (Q63, Q67), accept eventual consistency, and rehearse failover.
