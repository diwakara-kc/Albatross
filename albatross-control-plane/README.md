# Albatross Control Plane (albatrossd) - Quay + Podman + PostgreSQL + GKE

Separate production service (`albatross-control-plane/`).  
**No in-memory store**: `DATABASE_URL` (PostgreSQL) is required.

## 1. What it does
- Agent stream: `:9090`
- REST API + console UI: `:8090`
- Admission: PENDING / ACCEPTED / REJECTED (300s retry) / BLOCKED
- Persists agents/features/blocklist/heartbeats/snapshots in PostgreSQL

## 2. Prerequisites
- Podman
- kubectl + gcloud (GKE access)
- Quay.io account/namespace (robot account for CI/pull)
- GKE cluster
- PostgreSQL (use included `deploy/k8s/postgres.yaml` for in-cluster Postgres, or managed Postgres)

## 3. Build and push image to Quay (Podman)
```powershell
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross-control-plane"

# Login to Quay
podman login quay.io

# Build
podman build -t quay.io/<QUAY_NAMESPACE>/albatrossd:1.0.0 -f deploy/Dockerfile .

# Push
podman push quay.io/<QUAY_NAMESPACE>/albatrossd:1.0.0
```

## 4. Connect to GKE
```powershell
gcloud auth login
gcloud config set project <GCP_PROJECT_ID>
gcloud container clusters get-credentials <GKE_CLUSTER_NAME> --region <REGION> --project <GCP_PROJECT_ID>
kubectl get nodes
```

## 5. Deploy PostgreSQL (in-cluster)
```powershell
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross-control-plane"
kubectl create namespace albatross-system --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/postgres.yaml
kubectl -n albatross-system rollout status statefulset/postgres
```

Create DB secret for albatrossd (required key: `DATABASE_URL`):
```powershell
kubectl -n albatross-system create secret generic albatross-db `
  --from-literal=DATABASE_URL="postgres://albatross:CHANGE_ME_STRONG_PASSWORD@postgres.albatross-system.svc.cluster.local:5432/albatross?sslmode=disable" `
  --dry-run=client -o yaml | kubectl apply -f -
```
> Use the same password you set in `deploy/k8s/postgres.yaml`. For managed PostgreSQL, use its URI with `sslmode=require`.

## 6. Quay pull secret (if Quay repo is private)
```powershell
kubectl -n albatross-system create secret docker-registry quay-pull-secret `
  --docker-server=quay.io `
  --docker-username='<QUAY_USER_OR_ROBOT>' `
  --docker-password='<QUAY_PASSWORD_OR_ROBOT_TOKEN>' `
  --docker-email='<email>'
```
Then uncomment `imagePullSecrets` in `deploy/k8s/albatrossd.yaml`.

## 7. Configure and deploy control plane
Edit `deploy/k8s/albatrossd.yaml`:
- `image: quay.io/<QUAY_NAMESPACE>/albatrossd:1.0.0`

Deploy:
```powershell
kubectl apply -f deploy/k8s/albatrossd.yaml
kubectl -n albatross-system rollout status deploy/albatrossd
kubectl -n albatross-system get pods,svc -o wide
```

## 8. Verify
```powershell
kubectl -n albatross-system logs deploy/albatrossd --tail=200
kubectl -n albatross-system port-forward svc/albatrossd 8090:8090
```
Open http://localhost:8090

Health:
- `GET /healthz`
- `GET /readyz` (checks PostgreSQL)

## 9. Important env vars
- `DATABASE_URL` (required)
- `ALBATROSS_GRPC_ADDR` (default `:9090`)
- `ALBATROSS_HTTP_ADDR` (default `:8090`)

## 10. Production notes
- Keep DB credentials in K8s Secret / Secret Manager.
- Restrict console (8090) with Ingress+TLS+auth; keep agent port (9090) private.
- Use managed PostgreSQL for HA/backups, or PVC-backed Postgres with backup policy.
- `albatrossd` auto-creates schema on startup (also in `deploy/schema.sql`).