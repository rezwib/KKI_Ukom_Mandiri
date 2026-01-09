# k3s on Proxmox (quick start)

## Topology
- 1x k3s server node (control-plane) VM.
- 2x k3s agent nodes (workers) VM.
- VM OS: Ubuntu 22.04 cloud image (recommended), 2 vCPU / 4GB RAM for server, 2 vCPU / 3GB RAM for workers.

## Cloud-init user-data (apply per VM)
```yaml
#cloud-config
hostname: k3s-node
package_upgrade: true
packages:
  - curl
  - ca-certificates
  - gnupg
users:
  - name: ubuntu
    sudo: ALL=(ALL) NOPASSWD:ALL
    ssh_authorized_keys:
      - ssh-rsa AAAA...your-key
runcmd:
  - sysctl -w net.ipv4.ip_forward=1
```

## Install k3s server (control-plane)
```
curl -sfL https://get.k3s.io | \
  INSTALL_K3S_EXEC="--write-kubeconfig-mode 644 --disable traefik" \
  sh -
sudo cat /var/lib/rancher/k3s/server/node-token
# save NODE_TOKEN and server IP (e.g., 10.0.0.10)
```

## Install k3s agents (workers)
```
export K3S_URL=https://10.0.0.10:6443   # control-plane IP
export K3S_TOKEN=<NODE_TOKEN_FROM_SERVER>
curl -sfL https://get.k3s.io | \
  K3S_URL=$K3S_URL K3S_TOKEN=$K3S_TOKEN sh -
```

## Validate cluster from server
```
kubectl get nodes -o wide
kubectl get pods -A
```

## Install metrics server (for HPA)
```
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
```

## Deploy ingress (Traefik)
- Traefik comes enabled by default on k3s. If you disabled it, deploy any ingress controller you prefer.
- Update `deploy/k8s/ingress.yaml` host to match your DNS (e.g., `api.example.com`) and point DNS to your ingress LB.

