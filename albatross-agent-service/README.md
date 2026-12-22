# Albatross Agent (albatross-agent) - Quay + Podman + GKE

Separate production agent service (`albatross-agent-service/`).  
**Egress-only**: connects outbound to control plane; no inbound ports.

## 1. What it does
- Registers with control plane (`ALBATROSS_CONTROL_ADDR`)
- Supports admission: PENDING / ACCEPTED / REJECTED (300s backoff) / BLOCKED
- Sends heartbeats/snapshots after acceptance
- Applies Feature Gateway config pushed by control plane

## 2. Prerequisites
- Podman
- kubectl + gcloud (GKE access)
- Quay.io account/namespace
- Control plane deployed and reachable from GKE

## 3. Build and push image to Quay (Podman)
```powershell
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross-agent-service"

# Login to Quay
podman login quay.io

# Build
podman build -t quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0 -f deploy/Dockerfile .

# Push
podman push quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0
```

## 4. Connect to GKE
```powershell
gcloud auth login
gcloud config set project <GCP_PROJECT_ID>
gcloud container clusters get-credentials <GKE_CLUSTER_NAME> --region <REGION> --project <GCP_PROJECT_ID>
kubectl get nodes
```

## 5. Quay pull secret (if Quay repo is private)
```powershell
kubectl create namespace albatross-system --dry-run=client -o yaml | kubectl apply -f -
kubectl -n albatross-system create secret docker-registry quay-pull-secret `
  --docker-server=quay.io `
  --docker-username='<QUAY_USER_OR_ROBOT>' `
  --docker-password='<QUAY_PASSWORD_OR_ROBOT_TOKEN>' `
  --docker-email='<email>'
```
Then uncomment `imagePullSecrets` in `deploy/k8s/agent-deployment.yaml`.

## 6. Configure manifest
Edit `deploy/k8s/agent-deployment.yaml`:
- `image: quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0`
- `ALBATROSS_CONTROL_ADDR`:
  - same cluster: `albatrossd.albatross-system.svc.cluster.local:9090`
  - external control plane: `<host>:9090`
- `ALBATROSS_AGENT_ID` (unique/stable)
- `ALBATROSS_CLUSTER` (cluster name)

## 7. Deploy
```powershell
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross-agent-service"
kubectl apply -f deploy/k8s/rbac.yaml
kubectl apply -f deploy/k8s/agent-deployment.yaml

kubectl -n albatross-system rollout status deploy/albatross-agent
kubectl -n albatross-system get pods -o wide
```

## 8. Verify
```powershell
kubectl -n albatross-system logs deploy/albatross-agent -f
```
Expected:
- dialing control plane
- registration sent
- `PENDING` until accepted
- after accept: `ACCEPTED` + snapshots

Accept agent from control plane API/UI:
```powershell
# after port-forwarding albatrossd 8090:8090
Invoke-RestMethod -Method Post http://localhost:8090/api/v1/agents/agent-gke-01/admission `
  -ContentType "application/json" `
  -Body '{"status":"ACCEPTED","reason":"verified","actor":"ops-admin"}'
```

## 9. Troubleshooting
- `ImagePullBackOff`: image/tag wrong or missing Quay pull secret.
- Dial timeout: control plane not reachable on 9090.
- No snapshots: agent not accepted yet.
- Blocked: remove blocklist entry in control plane, restart agent pod.