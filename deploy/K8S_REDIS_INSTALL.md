## KKI Mandiri API – Kubernetes & Redis Queue Installation

This guide explains how to deploy the Mandiri Rust API with a Redis-backed queue and workers onto a k3s (Kubernetes) cluster, using the manifests in this repo.

> For k3s installation on Proxmox VMs, see `deploy/PROXMOX_K3S.md`.  
> For general deployment overview, see `deploy/DEPLOYMENT.md`.

---

## 1. Prerequisites

- A running Kubernetes cluster (k3s or standard K8s).
  - You can run k3s on a single node or on Proxmox VMs.
- `kubectl` configured and pointing to the cluster (`kubectl get nodes` works).
- Docker installed on a build machine.
- A GitHub account and GHCR (GitHub Container Registry) access.

Optional but recommended:
- Metrics server installed in the cluster (for HPA):  
  `kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml`

---

## 2. Build & Push the API Image to GHCR

From the project root on your build machine:

```bash
cd /home/ec2-user/workspace/KKI_Ukom_Mandiri_API

# 2.1 Log in to GHCR (once)
export CR_PAT=<github_personal_access_token_with_write:packages>
echo "$CR_PAT" | docker login ghcr.io -u <your_github_username> --password-stdin

# 2.2 Build and push
make build TAG=v0.1.2 IMAGE=ghcr.io/<namespace>/kkimandiri-api
make push TAG=v0.1.2 IMAGE=ghcr.io/<namespace>/kkimandiri-api
```

- `<namespace>` is your GitHub username or org (e.g. `rezwib`).
- The code currently uses `ghcr.io/rezwib/kkimandiri-api:v0.1.2`.

Make the GHCR package **public** or configure an image pull secret (see below).

---

## 3. Configure Kubernetes Manifests

All manifests live under `deploy/k8s/`.

### 3.1 Namespace

`deploy/k8s/namespace.yaml` creates the `mandiri-api` namespace. No edits needed:

```bash
kubectl apply -f deploy/k8s/namespace.yaml
```

### 3.2 ConfigMap (non-secret env)

`deploy/k8s/configmap.yaml` holds general env settings:

- `SERVICE_NAME`: logical service name.
- `QUEUE_KEY`: Redis list key for jobs (default: `mandiri:payments`).
- `QUEUE_POP_TIMEOUT_SECS`: BRPOP timeout.
- `WORKER_CONCURRENCY`: parallel workers per worker pod.
- `APP_PORT`: API container port (default: `3000`).

Edit if needed, then apply:

```bash
kubectl apply -f deploy/k8s/configmap.yaml
```

### 3.3 Secrets (database & Redis URLs)

`deploy/k8s/secret.yaml` stores connection strings:

```yaml
stringData:
  DATABASE_URL: postgresql://user:password@host:5432/dbname
  REDIS_URL: redis://redis.mandiri-api.svc.cluster.local:6379/0
```

- `DATABASE_URL` must point to a reachable PostgreSQL instance.
- `REDIS_URL` can point to the Redis StatefulSet defined below.

Edit with real values, then:

```bash
kubectl apply -f deploy/k8s/secret.yaml
```

### 3.4 Redis (queue backend)

`deploy/k8s/redis.yaml` defines:

- A `redis` Service in `mandiri-api` namespace.
- A `StatefulSet` named `redis` with persistent volume claim `redis-data`.

Apply:

```bash
kubectl apply -f deploy/k8s/redis.yaml
```

Ensure you have a default StorageClass (k3s usually provides `local-path`):

```bash
kubectl get sc
```

---

## 4. API & Worker Deployments

### 4.1 API Deployment & Service

`deploy/k8s/api-deployment.yaml`:

- Deployment `mandiri-api` (1 replica).
- Container image: `ghcr.io/rezwib/kkimandiri-api:v0.1.2` (update if you use a different namespace/tag).
- Env from `mandiri-api-config` ConfigMap and `mandiri-api-secrets` Secret.
- `APP_MODE=api`.
- Liveness/readiness probes on `/health`.
- Service `mandiri-api` (port 80 → container 3000).

Edit image if needed:

```yaml
image: ghcr.io/rezwib/kkimandiri-api:v0.1.2
```

Apply:

```bash
kubectl apply -f deploy/k8s/api-deployment.yaml
```

### 4.2 Worker Deployment

`deploy/k8s/worker-deployment.yaml`:

- Deployment `mandiri-worker` (replicas: 2 by default).
- Same image as API.
- Env from ConfigMap + Secret.
- `APP_MODE=worker` to start queue workers.

Apply:

```bash
kubectl apply -f deploy/k8s/worker-deployment.yaml
```

You can change worker count via:

- YAML (`spec.replicas`) and re-apply, or
- `kubectl -n mandiri-api scale deploy/mandiri-worker --replicas=2`

### 4.3 Worker Autoscaling (optional)

`deploy/k8s/hpa-worker.yaml` defines a CPU-based HPA for `mandiri-worker`:

- `minReplicas: 1`
- `maxReplicas: 5`
- Target CPU utilization: 60%

Requires metrics-server. Apply if you want autoscaling:

```bash
kubectl apply -f deploy/k8s/hpa-worker.yaml
```

---

## 5. Ingress (optional, for DNS-based access)

`deploy/k8s/ingress.yaml`:

```yaml
spec:
  rules:
    - host: api.mandiri.local
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: mandiri-api
                port:
                  number: 80
```

To use a real domain:

1. Change `host: api.mandiri.local` to your domain (e.g. `api.example.com`).
2. Point DNS `api.example.com` to your ingress IP (Traefik LB or node IP).
3. Apply:

```bash
kubectl apply -f deploy/k8s/ingress.yaml
```

If you don’t have DNS yet, you can:

- Use `/etc/hosts` mapping on the client, or
- Skip ingress and use `kubectl port-forward` to test.

---

## 6. Image Pull Secrets (if GHCR is private)

If your GHCR image is private, create a `docker-registry` secret and reference it in the deployments:

```bash
kubectl -n mandiri-api create secret docker-registry ghcr-credentials \
  --docker-server=ghcr.io \
  --docker-username=<your_github_username> \
  --docker-password="$CR_PAT" \
  --docker-email=<your_email>
```

In both `api-deployment.yaml` and `worker-deployment.yaml` under `spec.template.spec`:

```yaml
imagePullSecrets:
  - name: ghcr-credentials
```

Re-apply the deployments after editing.

---

## 7. End-to-End Apply Order

From the repo root:

```bash
kubectl apply -f deploy/k8s/namespace.yaml
kubectl apply -f deploy/k8s/configmap.yaml
kubectl apply -f deploy/k8s/secret.yaml
kubectl apply -f deploy/k8s/redis.yaml
kubectl apply -f deploy/k8s/api-deployment.yaml
kubectl apply -f deploy/k8s/worker-deployment.yaml
kubectl apply -f deploy/k8s/hpa-worker.yaml        # optional
kubectl apply -f deploy/k8s/ingress.yaml           # optional
```

Verify:

```bash
kubectl -n mandiri-api get pods
```

You should see:

- One `mandiri-api-...` pod `Running`
- Two `mandiri-worker-...` pods `Running`
- One `redis-0` pod `Running`

---

## 8. Testing the API

### 8.1 From the cluster node (port-forward)

```bash
kubectl -n mandiri-api port-forward svc/mandiri-api 8080:80
curl http://localhost:8080/health
```

You should get an `ok` health response.

### 8.2 From your laptop via SSH tunnel

On the cluster node:

```bash
kubectl -n mandiri-api port-forward svc/mandiri-api 8080:80
```

On your laptop:

```bash
ssh -i /path/to/key.pem -L 8081:localhost:8080 ec2-user@<cluster-node-ip>
```

Then in a browser on your laptop:

- `http://localhost:8081/health`
- `http://localhost:8081/docs` (Swagger UI for all endpoints)

---

## 9. Operational Notes

- **Queue behavior**: API enqueues payment confirmation jobs into Redis; workers consume them and call existing DB logic.
- **Scaling**: Use `kubectl scale` or adjust `spec.replicas` for `mandiri-worker`.
- **Updates**:
  - Build & push new image tag.
  - Update `image:` in `api-deployment.yaml` and `worker-deployment.yaml`.
  - `kubectl apply -f` the deployments.
- **Monitoring**:
  - `kubectl -n mandiri-api get pods`
  - `kubectl -n mandiri-api logs deploy/mandiri-api -f`
  - `kubectl -n mandiri-api logs deploy/mandiri-worker -f`

