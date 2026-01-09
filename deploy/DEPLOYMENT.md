# Deploying KKI Mandiri API (k3s on Proxmox)

## Build & push image to GHCR
1. Login once:
   ```
   export CR_PAT=<ghcr_token>
   echo $CR_PAT | docker login ghcr.io -u <github-username> --password-stdin
   ```
2. Build & push:
   ```
   cd /home/ec2-user/workspace/KKI_Ukom_Mandiri_API
   make build TAG=v0.1.0 IMAGE=ghcr.io/<org>/kkimandiri-api
   make push TAG=v0.1.0 IMAGE=ghcr.io/<org>/kkimandiri-api
   ```
3. Update `deploy/k8s/api-deployment.yaml` and `worker-deployment.yaml` with the pushed tag.

## k3s bootstrap (summary)
- Provision VMs on Proxmox and install k3s as in `deploy/PROXMOX_K3S.md`.
- Ensure `kubectl` on the control-plane has cluster admin access.

## Apply manifests (order matters)
```
kubectl apply -f deploy/k8s/namespace.yaml
kubectl apply -f deploy/k8s/configmap.yaml
kubectl apply -f deploy/k8s/secret.yaml      # edit DATABASE_URL/REDIS_URL first
kubectl apply -f deploy/k8s/redis.yaml
kubectl apply -f deploy/k8s/api-deployment.yaml
kubectl apply -f deploy/k8s/worker-deployment.yaml
kubectl apply -f deploy/k8s/hpa-worker.yaml
kubectl apply -f deploy/k8s/ingress.yaml     # update host before applying
```

## Runtime configuration
- `APP_MODE`: `api` or `worker` (set per Deployment).
- `WORKER_CONCURRENCY`: parallel workers inside each worker pod.
- `QUEUE_KEY`: Redis list used for jobs. Default `mandiri:payments`.
- `QUEUE_POP_TIMEOUT_SECS`: BRPOP timeout to avoid hot looping.
- `SERVICE_NAME` / `APP_PORT`: used by the API server and health endpoints.
- Secrets: `DATABASE_URL`, `REDIS_URL` (see `deploy/k8s/secret.yaml`).

## Operations
- Check pods: `kubectl -n mandiri-api get pods`
- Tail logs:
  - API: `kubectl -n mandiri-api logs deploy/mandiri-api -f`
  - Worker: `kubectl -n mandiri-api logs deploy/mandiri-worker -f`
- Scale workers manually: `kubectl -n mandiri-api scale deploy/mandiri-worker --replicas=3`
- HPA: CPU-based in `deploy/k8s/hpa-worker.yaml`; replace with custom queue-depth metrics if available.
- Update image: `kubectl -n mandiri-api set image deploy/mandiri-api api=<image>:<tag>` (same for worker).

