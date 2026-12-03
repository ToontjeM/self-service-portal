# Postgres Self-Service Portal

Self-service portal for **PostgreSQL**, **Postgres Extended** and **EDB Postgres Advanced Server (EPAS)**,
deployable to **Kubernetes (Kind)**, **Docker** or **VirtualBox**. EDB Blue Coal / Gold Leaf theme.

## Roles

| Role | Does | Dashboard |
|------|------|-----------|
| **Admin** | Creates, edits and deletes cluster templates (flavor, version, nodes, storage, CPU/memory, allowed targets) | Every cluster, with owner |
| **User** | Picks a template, names the cluster, chooses where to deploy it (among the targets the template allows) | Only their own clusters |

Sign-in is a persona picker (`admin`, `alice`, `bob`), not real authentication.

## Targets

- **Kubernetes (Kind)**: a 3-node Kind cluster (`ssp`) with an operator. Honors the template's node count (HA, failover).
  Each cluster gets a NodePort on `localhost:30100-30139`.
- **Docker**: one `ssp-<name>` container plus volume per cluster on `localhost:31100-31139`. Always single node,
  CPU/memory limits applied from the template. PostgreSQL uses the official image. Postgres Extended and EPAS use EDB's
  multi-arch `-standard-ubi9` operand images (arm64 and amd64), which have no entrypoint, so the portal initialises and
  starts the server itself. They need `docker login docker.enterprisedb.com`, which `00-provision.sh` does with your token.

- **VirtualBox**: one Vagrant VM per cluster (`ssp-<name>`, box `bento/almalinux-9.5`, override with `VBOX_BOX`; it must match
  the host CPU architecture) on `localhost:32100-32139`. Single node. The VM gets the template's CPU and memory (minimum 1 GB),
  installs PostgreSQL from PGDG or Postgres Extended / EPAS from the EDB repos (using your subscription token), and the dashboard
  shows progress (a first deploy takes about 1-3 minutes). VM definitions live in `data/vms/<name>/`.

## Usage

```bash
./00-provision.sh      # Kind cluster + operator + portal on http://localhost:5001
./99-deprovision.sh    # removes the portal, the Kind cluster, all Docker clusters and all VirtualBox VMs
```

Provisioning installs the **EDB Postgres for Kubernetes** operator, which runs PostgreSQL, Postgres Extended and EPAS.
It reads your EDB subscription token from `~/.tokens/edb_subscription_token` (or `EDB_SUBSCRIPTION_TOKEN`) and uses it
to pull EDB images. No operator license is needed.
`OPERATOR=cnpg ./00-provision.sh` installs community CloudNativePG instead (PostgreSQL only, no token).
Override Docker images with `DOCKER_IMAGE_PG`, `DOCKER_IMAGE_PGE`, `DOCKER_IMAGE_EPAS` (use `{v}` for the version).

## Files

- `app.py` Flask API (templates, clusters, credentials, role checks)
- `static/index.html` single-page UI
- `k8s/kind-config.yaml` Kind cluster with published NodePorts
- `data/templates.json` template store (created on first run, git-ignored)

Requires Docker, kind, kubectl, python3, and for the VirtualBox target VirtualBox plus Vagrant.
