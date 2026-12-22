# Albatross on GKE with Quay + Podman + PostgreSQL (End-to-End)

This uses the **two separate services**:
- `albatross-control-plane/` -> image `quay.io/<QUAY_NAMESPACE>/albatrossd:1.0.0`
- `albatross-agent-service/` -> image `quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0`

Control plane is **PostgreSQL-backed** (`DATABASE_URL` required, no in-memory store).

## 0) Prerequisites
- Podman desktop/CLI
- gcloud CLI authenticated
- kubectl
- Quay.io namespace + repo permissions
- GKE cluster

## 1) Build and push images to Quay (Podman)

```powershell
podman login quay.io

# Control plane
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross-control-plane"
podman build -t quay.io/<QUAY_NAMESPACE>/albatrossd:1.0.0 -f deploy/Dockerfile .
podman push quay.io/<QUAY_NAMESPACE>/albatrossd:1.0.0

# Agent
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross-agent-service"
podman build -t quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0 -f deploy/Dockerfile .
podman push quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0
```

## 2) Connect to GKE

```powershell
gcloud auth login
gcloud config set project <GCP_PROJECT_ID>
gcloud container clusters get-credentials <GKE_CLUSTER_NAME> --region <REGION> --project <GCP_PROJECT_ID>
kubectl get nodes
```

## 3) Create namespace + Quay pull secret (if private)

```powershell
kubectl create namespace albatross-system --dry-run=client -o yaml | kubectl apply -f -

# Only needed when Quay repos are private
kubectl -n albatross-system create secret docker-registry quay-pull-secret `
  --docker-server=quay.io `
  --docker-username='<QUAY_USER_OR_ROBOT>' `
  --docker-password='<QUAY_PASSWORD_OR_ROBOT_TOKEN>' `
  --docker-email='<email>'
```
If private, uncomment `imagePullSecrets` in:
- `albatross-control-plane/deploy/k8s/albatrossd.yaml`
- `albatross-agent-service/deploy/k8s/agent-deployment.yaml`

## 4) Deploy PostgreSQL and control-plane DB secret

```powershell
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross-control-plane"
kubectl apply -f deploy/k8s/postgres.yaml
kubectl -n albatross-system rollout status statefulset/postgres
```

Set the same password as in `deploy/k8s/postgres.yaml` (`CHANGE_ME_STRONG_PASSWORD`) and create the app secret:

```powershell
kubectl -n albatross-system create secret generic albatross-db `
  --from-literal=DATABASE_URL="postgres://albatross:CHANGE_ME_STRONG_PASSWORD@postgres.albatross-system.svc.cluster.local:5432/albatross?sslmode=disable" `
  --dry-run=client -o yaml | kubectl apply -f -
```

## 5) Configure manifests

- `albatross-control-plane/deploy/k8s/albatrossd.yaml`
  - image: `quay.io/<QUAY_NAMESPACE>/albatrossd:1.0.0`
- `albatross-agent-service/deploy/k8s/agent-deployment.yaml`
  - image: `quay.io/<QUAY_NAMESPACE>/albatross-agent:1.0.0`
  - `ALBATROSS_CONTROL_ADDR=albatrossd.albatross-system.svc.cluster.local:9090`
  - set unique `ALBATROSS_AGENT_ID` and real `ALBATROSS_CLUSTER`

## 6) Deploy control plane and agent

```powershell
kubectl apply -f "C:\Users\diwak\Documents\Garuda Agent Development\albatross-control-plane\deploy\k8s\albatrossd.yaml"
kubectl apply -f "C:\Users\diwak\Documents\Garuda Agent Development\albatross-agent-service\deploy\k8s\rbac.yaml"
kubectl apply -f "C:\Users\diwak\Documents\Garuda Agent Development\albatross-agent-service\deploy\k8s\agent-deployment.yaml"

kubectl -n albatross-system rollout status deploy/albatrossd
kubectl -n albatross-system rollout status deploy/albatross-agent
kubectl -n albatross-system get pods,svc -o wide
```

## 7) Verify

```powershell
kubectl -n albatross-system logs deploy/albatrossd --tail=200
kubectl -n albatross-system logs deploy/albatross-agent --tail=200

# Console/UI
kubectl -n albatross-system port-forward svc/albatrossd 8090:8090
# Open http://localhost:8090
```

Accept agent (if pending):
```powershell
Invoke-RestMethod -Method Post http://localhost:8090/api/v1/agents/agent-gke-01/admission `
  -ContentType "application/json" `
  -Body '{"status":"ACCEPTED","reason":"verified","actor":"ops-admin"}'
```

## 8) Confirm PostgreSQL data (no in-memory)

```powershell
kubectl -n albatross-system exec -it statefulset/postgres -- psql -U albatross -d albatross -c "SELECT agent_id, admission_status, last_heartbeat_at FROM agent_registrations;"
kubectl -n albatross-system exec -it statefulset/postgres -- psql -U albatross -d albatross -c "SELECT agent_id, received_at, resource_count FROM agent_snapshots ORDER BY received_at DESC LIMIT 10;"
```

## 9) Cleanup (optional)
```powershell
kubectl delete namespace albatross-system
```