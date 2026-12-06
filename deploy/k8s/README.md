# AtlasStream on Kubernetes

These manifests run the API and worker as independent, horizontally scalable
deployments. They expect managed PostgreSQL with PostGIS and managed NATS
JetStream; the database and broker are deliberately not bundled into the
cluster.

## Prerequisites

- Kubernetes 1.27+
- an ingress controller (manifests assume ingress-nginx)
- cert-manager or a pre-created TLS secret
- a PostgreSQL 16 database with PostGIS 3.4+
- NATS 2.10+ with JetStream enabled
- an image published from this repository; the manifests reference
  `ghcr.io/fetachino/atlasstream:v0.2.0`

## Deploy

1. Create the namespace and copy the secret template. Replace the database
   URL, NATS URL, admin token, failure-lab token, and API-key hashes. Generate
   a new key with `atlasstream keygen <name> <tenant>`.

   ```sh
   kubectl apply -f deploy/k8s/namespace.yaml
   cp deploy/k8s/secret.example.yaml deploy/k8s/secret.yaml
   # edit deploy/k8s/secret.yaml
   kubectl apply -f deploy/k8s/secret.yaml
   ```

2. Set the image and hostname for your environment, then apply the rest:

   ```sh
   kustomize edit set image ghcr.io/fetachino/atlasstream=ghcr.io/fetachino/atlasstream:v0.2.0
   # edit deploy/k8s/ingress.yaml: host, TLS secret, issuer
   kubectl apply -k deploy/k8s
   ```

3. Verify the rollout and that both replicas are serving:

   ```sh
   kubectl -n atlasstream rollout status deploy/atlasstream-api
   kubectl -n atlasstream rollout status deploy/atlasstream-worker
   kubectl -n atlasstream get pods -l app.kubernetes.io/name=atlasstream -o wide
   kubectl -n atlasstream port-forward svc/atlasstream-api 8080:80
   curl -fsS http://localhost:8080/health
   ```

The API and worker both run forward migrations at startup. A PostgreSQL
advisory lock serializes the migration runners, so concurrent pod starts are
safe. The reconciler and retention worker use the same mechanism to elect one
active owner per pass; scaling workers does not duplicate those jobs.

## Rolling updates and rollback

Both deployments use RollingUpdate. The API keeps `maxUnavailable: 0` so
readiness checks gate traffic. Rollback is a normal Kubernetes rollout:

```sh
kubectl -n atlasstream rollout undo deploy/atlasstream-api
kubectl -n atlasstream rollout status deploy/atlasstream-api
```

Schema rollback is explicit and destructive when it removes data:

```sh
kubectl -n atlasstream exec deploy/atlasstream-api -- atlasstream migrate-down 1 --yes
```

Take a backup first. The rollback command refuses to run if any selected
migration lacks a down file, and it applies the check before changing the
schema.

## Backups

`backup-cronjob.yaml` runs a daily custom-format `pg_dump` to a 20 Gi
PersistentVolumeClaim and keeps 14 days. Verify a backup restores before
relying on it:

```sh
kubectl -n atlasstream create job --from=cronjob/atlasstream-backup backup-now
kubectl -n atlasstream logs job/backup-now
```

To restore, stop API and worker writes, then run `pg_restore` from a dedicated
pod or a machine with network access to PostgreSQL:

```sh
pg_restore --clean --if-exists --no-owner --dbname "$DATABASE_URL" backup.dump
```

After restore, run `atlasstream migrate-down` only when intentionally rolling
back a schema version; otherwise start the application and let forward
migrations reconcile the schema.

## Scaling

API replicas scale on CPU with the included HPA. Worker replicas are scaled
manually because the right signal is JetStream pending messages and database
latency, not CPU:

```sh
kubectl -n atlasstream scale deploy/atlasstream-worker --replicas=4
```

All workers share the durable consumer. JetStream divides deliveries among
them, and `MaxAckPending` bounds each replica. Database connection pools must
be sized for the total replica count.

## Dashboard

The API manifests do not serve the static dashboard. Build `web/` and deploy
it to a static host or CDN, then set `VITE_API_BASE` to the public API origin
and add that origin to `ATLAS_CORS_ALLOWED_ORIGINS`. The dashboard prompts for
an API key and keeps it in session storage; it is never compiled into the
bundle.
