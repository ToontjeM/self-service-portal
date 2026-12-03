"""
Postgres Self-Service Portal.

Two roles:
  * admin - creates/edits cluster templates, sees every running cluster
  * user  - deploys templates, sees only their own clusters

Clusters are CloudNativePG / EDB Postgres for Kubernetes `Cluster` resources on a Kind
cluster. State lives in Kubernetes (labels on the Cluster), so the portal is stateless
apart from data/templates.json. Sign-in is a demo persona picker, not real auth.
"""
import argparse
import json
import os
import re
import secrets
import subprocess
import threading
import time
import uuid
from pathlib import Path

import yaml
from flask import Flask, jsonify, request, session, send_from_directory

BASE = Path(__file__).parent
DATA = BASE / "data"
TEMPLATES_FILE = DATA / "templates.json"
KUBECONFIG = os.environ.get("K8S_KUBECONFIG", str(BASE / "kubeconfig-kind"))
NAMESPACE = "pg-clusters"
NODEPORT_MIN, NODEPORT_MAX = 30100, 30139   # must match k8s/kind-config.yaml
OPERATOR = os.environ.get("OPERATOR", "edb")  # edb | cnpg
API_GROUP = "postgresql.k8s.enterprisedb.io" if OPERATOR == "edb" else "postgresql.cnpg.io"
CRD = f"clusters.{API_GROUP}"
POD_LBL = "k8s.enterprisedb.io" if OPERATOR == "edb" else "cnpg.io"   # pod label prefix differs per operator
LBL_OWNER, LBL_TPL, LBL_MANAGED = "ssp/owner", "ssp/template", "ssp/managed"

# Deployment targets: Kubernetes (Kind + operator) or plain Docker containers.
TARGETS = {
    "kind":   {"label": "Kubernetes (Kind)", "note": "Operator-managed, supports HA with automatic failover."},
    "docker": {"label": "Docker", "note": "One container per cluster; always a single node."},
    "vbox":   {"label": "VirtualBox", "note": "One VM per cluster (Vagrant); always a single node. First deploy downloads packages and takes a few minutes."},
}
DOCKER_PORT_MIN, DOCKER_PORT_MAX = 31100, 31139
# Docker images. PostgreSQL uses the official image. Postgres Extended and EPAS use EDB's
# operand images (multi-arch -standard-ubi9 tags, incl. arm64): they ship the server binaries but no
# entrypoint, so DOCKER_START below initialises and starts the server. Needs
# `docker login docker.enterprisedb.com` (00-provision.sh does it with your subscription token).
DOCKER_IMAGES = {
    "pg":   os.environ.get("DOCKER_IMAGE_PG",   "postgres:{v}"),
    "pge":  os.environ.get("DOCKER_IMAGE_PGE",  "docker.enterprisedb.com/k8s/edb-postgres-extended:{v}-standard-ubi9"),
    "epas": os.environ.get("DOCKER_IMAGE_EPAS", "docker.enterprisedb.com/k8s/edb-postgres-advanced:{v}-standard-ubi9"),
}
# VirtualBox target: one Vagrant VM per cluster under data/vms/<name>/.
VBOX_PORT_MIN, VBOX_PORT_MAX = 32100, 32139
VBOX_BOX = os.environ.get("VBOX_BOX", "bento/almalinux-9.5")      # must match the host CPU architecture
VMS = DATA / "vms"
DOCKER_PG_PORT = 5432                       # container port for every flavor
DOCKER_BIN = {"pge": "/usr/edb/pge{v}/bin", "epas": "/usr/edb/as{v}/bin"}
DOCKER_SERVER = {"pge": "postgres", "epas": "edb-postgres"}
DOCKER_START = r"""set -e
D=/var/lib/pgdata/data
if [ ! -s "$D/PG_VERSION" ]; then
  umask 077; printf '%s' "$SSP_PASSWORD" > /tmp/pw
  "$SSP_BIN/initdb" -D "$D" -U app --pwfile=/tmp/pw --auth-local=trust --auth-host=scram-sha-256 >/dev/null
  rm -f /tmp/pw
  echo "host all all all scram-sha-256" >> "$D/pg_hba.conf"
  echo "listen_addresses = '*'" >> "$D/postgresql.conf"
fi
exec "$SSP_BIN/$SSP_SERVER" -D "$D" -c port=5432
"""

USERS = {
    "admin": {"name": "Ada Admin", "role": "admin"},
    "alice": {"name": "Alice Anderson", "role": "user"},
    "bob": {"name": "Bob Brown", "role": "user"},
}

FLAVORS = {
    "pg":   {"label": "PostgreSQL", "versions": ["18", "17", "16", "15"],
             "image": "ghcr.io/cloudnative-pg/postgresql:{v}"},
    "pge":  {"label": "Postgres Extended", "versions": ["18", "17", "16"],
             "image": "docker.enterprisedb.com/k8s/edb-postgres-extended:{v}-standard-ubi9"},
    "epas": {"label": "EDB Postgres Advanced Server", "versions": ["18", "17", "16"],
             "image": "docker.enterprisedb.com/k8s/edb-postgres-advanced:{v}-standard-ubi9"},
}

DEFAULT_TEMPLATES = [
    {"id": "pg-dev", "name": "PostgreSQL Dev", "flavor": "pg", "version": "17", "instances": 1,
     "storage_gb": 1, "cpu": "500m", "memory": "512Mi",
     "description": "Single-node community PostgreSQL for development and testing.", "targets": ["kind", "docker", "vbox"]},
    {"id": "pge-ha", "name": "Postgres Extended HA", "flavor": "pge", "version": "17", "instances": 3,
     "storage_gb": 2, "cpu": "1", "memory": "1Gi",
     "description": "Three-node Postgres Extended with automatic failover.", "targets": ["kind", "docker"]},
    {"id": "epas-ha", "name": "EPAS HA", "flavor": "epas", "version": "17", "instances": 3,
     "storage_gb": 2, "cpu": "1", "memory": "1Gi",
     "description": "Three-node EDB Postgres Advanced Server with Oracle compatibility.", "targets": ["kind", "docker"]},
]

app = Flask(__name__, static_folder=str(BASE / "static"), static_url_path="/static")
def _secret_key():
    """Stable across restarts, so signed-in browsers stay signed in."""
    if os.environ.get("SECRET_KEY"):
        return os.environ["SECRET_KEY"]
    DATA.mkdir(exist_ok=True)
    f = DATA / "secret_key"
    if not f.exists():
        f.write_text(secrets.token_hex(32))
        f.chmod(0o600)
    return f.read_text().strip()


app.secret_key = _secret_key()
_lock = threading.Lock()


# ----------------------------------------------------------------- helpers
class ApiError(Exception):
    def __init__(self, msg, status=400):
        super().__init__(msg)
        self.status = status


@app.errorhandler(ApiError)
def _api_error(e):
    return jsonify(error=str(e)), e.status


def kubectl(*args, input_data=None, timeout=30):
    if not Path(KUBECONFIG).exists():
        raise ApiError("No kubeconfig; run ./00-provision.sh", 503)
    try:
        p = subprocess.run(["kubectl", "--kubeconfig", KUBECONFIG, "--request-timeout=10s", *args],
                           input=input_data, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise ApiError("Timed out talking to Kubernetes", 504)
    if p.returncode != 0:
        err = (p.stderr or p.stdout).strip()
        m = re.search(r'denied the request: (.*)', err)
        raise ApiError(m.group(1) if m else (err.splitlines()[-1] if err else "kubectl failed"), 502)
    return p.stdout


def current_user():
    uid = session.get("user")
    if uid not in USERS:
        raise ApiError("Not signed in", 401)
    return uid, USERS[uid]


def require_admin():
    uid, u = current_user()
    if u["role"] != "admin":
        raise ApiError("Admin only", 403)
    return uid


def load_templates():
    DATA.mkdir(exist_ok=True)
    if not TEMPLATES_FILE.exists():
        TEMPLATES_FILE.write_text(json.dumps(DEFAULT_TEMPLATES, indent=2))
    return json.loads(TEMPLATES_FILE.read_text())


def save_templates(items):
    DATA.mkdir(exist_ok=True)
    TEMPLATES_FILE.write_text(json.dumps(items, indent=2))


def clean_template(body, tid=None):
    f = body.get("flavor")
    if f not in FLAVORS:
        raise ApiError("Unknown flavor")
    name = (body.get("name") or "").strip()
    if not name:
        raise ApiError("Name is required")
    ver = str(body.get("version") or FLAVORS[f]["versions"][0])
    if ver not in FLAVORS[f]["versions"]:
        raise ApiError(f"Version {ver} not available for {FLAVORS[f]['label']}")
    try:
        instances = int(body.get("instances", 1))
        storage = int(body.get("storage_gb", 1))
    except (TypeError, ValueError):
        raise ApiError("Instances and storage must be numbers")
    if not 1 <= instances <= 5:
        raise ApiError("Instances must be 1-5")
    if not 1 <= storage <= 100:
        raise ApiError("Storage must be 1-100 GB")
    targets = [t for t in (body.get("targets") or list(TARGETS)) if t in TARGETS]
    if not targets:
        raise ApiError("Pick at least one deployment target")
    cpu, mem = str(body.get("cpu", "500m")), str(body.get("memory", "512Mi"))
    if not re.fullmatch(r"\d+m?|\d+\.\d+", cpu) or not re.fullmatch(r"\d+(Mi|Gi)", mem):
        raise ApiError("CPU like 500m or 1; memory like 512Mi or 1Gi")
    return {"id": tid or re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") + "-" + uuid.uuid4().hex[:4],
            "name": name, "flavor": f, "version": ver, "instances": instances,
            "storage_gb": storage, "cpu": cpu, "memory": mem,
            "targets": targets,
            "description": (body.get("description") or "").strip()}


def used_nodeports():
    out = kubectl("get", "svc", "-A", "-l", f"{LBL_MANAGED}=true", "-o", "json")
    return {p.get("nodePort") for s in json.loads(out)["items"] for p in s["spec"].get("ports", [])}


# ----------------------------------------------------------------- manifests
def cluster_manifest(name, tpl, owner):
    flavor = FLAVORS[tpl["flavor"]]
    spec = {
        "instances": tpl["instances"],
        "imageName": flavor["image"].format(v=tpl["version"]),
        "storage": {"size": f"{tpl['storage_gb']}Gi"},
        "resources": {"requests": {"cpu": tpl["cpu"], "memory": tpl["memory"]},
                      "limits": {"cpu": tpl["cpu"], "memory": tpl["memory"]}},
        "enableSuperuserAccess": True,
    }
    if tpl["flavor"] != "pg" or OPERATOR == "edb":
        # the EDB operator's init container comes from docker.enterprisedb.com, even for community PostgreSQL
        spec["imagePullSecrets"] = [{"name": "edb-pull"}]
    return {
        "apiVersion": f"{API_GROUP}/v1", "kind": "Cluster",
        "metadata": {"name": name, "namespace": NAMESPACE,
                     "labels": {LBL_MANAGED: "true", LBL_OWNER: owner, LBL_TPL: tpl["id"],
                                "ssp/flavor": tpl["flavor"]},
                     "annotations": {"ssp/template-name": tpl["name"]}},
        "spec": spec,
    }


def service_manifest(name, owner, port):
    return {
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": f"{name}-ext", "namespace": NAMESPACE,
                     "labels": {LBL_MANAGED: "true", LBL_OWNER: owner}},
        "spec": {"type": "NodePort", "selector": {f"{POD_LBL}/cluster": name, f"{POD_LBL}/instanceRole": "primary"},
                 "ports": [{"port": 5432, "targetPort": 5432, "nodePort": port}]},
    }


# ----------------------------------------------------------------- cluster view
def summarise(cr, pods, ports):
    md, st, sp = cr["metadata"], cr.get("status", {}), cr.get("spec", {})
    name, labels = md["name"], md.get("labels", {})
    want, ready = sp.get("instances", 0), st.get("readyInstances", 0)
    phase = st.get("phase", "Creating")
    if ready == want and want and "healthy" in phase.lower():
        state = "running"
    elif "fail" in phase.lower() or "unrecover" in phase.lower():
        state = "failed"
    elif any(p.get("problem") for p in pods.get(name, [])):
        state = "failed"
        phase = "Pod problem: " + next(p["problem"] for p in pods[name] if p.get("problem"))
    else:
        state = "provisioning"
    return {
        "name": name, "owner": labels.get(LBL_OWNER, "?"), "template_id": labels.get(LBL_TPL),
        "template": md.get("annotations", {}).get("ssp/template-name", labels.get(LBL_TPL)),
        "flavor": labels.get("ssp/flavor", "pg"), "image": sp.get("imageName"),
        "instances": want, "ready": ready, "phase": phase, "state": state,
        "primary": st.get("currentPrimary"), "port": ports.get(name),
        "storage": sp.get("storage", {}).get("size"), "created": md.get("creationTimestamp"),
        "pods": sorted(pods.get(name, []), key=lambda p: p["name"]),
    }


def kind_list(owner=None):
    sel = f"{LBL_MANAGED}=true" + (f",{LBL_OWNER}={owner}" if owner else "")
    crs = json.loads(kubectl("get", CRD, "-n", NAMESPACE, "-l", sel, "-o", "json") or "{}").get("items", [])
    pods = {}
    for p in json.loads(kubectl("get", "pods", "-n", NAMESPACE, "-l", f"{POD_LBL}/cluster", "-o", "json"))["items"]:
        c = p["metadata"]["labels"][f"{POD_LBL}/cluster"]
        cs = p.get("status", {}).get("containerStatuses") or [{}]
        pods.setdefault(c, []).append({
            "name": p["metadata"]["name"], "role": p["metadata"]["labels"].get(f"{POD_LBL}/instanceRole", ""),
            "phase": p["status"].get("phase"), "ready": all(c.get("ready") for c in cs),
            "problem": next((w.get("reason") for c in (p["status"].get("initContainerStatuses") or []) + (p["status"].get("containerStatuses") or [])
                             for w in [(c.get("state") or {}).get("waiting") or {}]
                             if w.get("reason") in ("ImagePullBackOff", "ErrImagePull", "CrashLoopBackOff", "CreateContainerConfigError")), None),
            "node": p["spec"].get("nodeName")})
    ports = {}
    for s in json.loads(kubectl("get", "svc", "-n", NAMESPACE, "-l", f"{LBL_MANAGED}=true", "-o", "json"))["items"]:
        n = s["metadata"]["name"]
        if n.endswith("-ext"):
            ports[n[:-4]] = s["spec"]["ports"][0].get("nodePort")
    out = [summarise(c, pods, ports) for c in crs]
    for c in out:
        c["target"] = "kind"
    return out


# ----------------------------------------------------------------- docker target
def docker(*args, input_data=None, timeout=60):
    try:
        p = subprocess.run(["docker", *args], input=input_data, capture_output=True, text=True, timeout=timeout)
    except FileNotFoundError:
        raise ApiError("Docker is not installed", 503)
    except subprocess.TimeoutExpired:
        raise ApiError("Timed out talking to Docker", 504)
    if p.returncode != 0:
        lines = [l for l in (p.stderr or p.stdout).strip().splitlines()
                 if l.strip() and not l.startswith("Run 'docker") and not l.startswith("Unable to find image")]
        msg = " ".join(lines).replace("docker: Error response from daemon: ", "")
        raise ApiError(msg or "docker failed", 502)
    return p.stdout


def docker_cpus(cpu):
    return str(int(cpu[:-1]) / 1000) if cpu.endswith("m") else cpu


def docker_deploy(name, tpl, owner):
    flavor = tpl["flavor"]
    pw = secrets.token_urlsafe(14).replace("-", "x").replace("_", "y")
    used = {int(p) for p in docker("ps", "-a", "--filter", "label=ssp.managed=true", "--format",
                                   '{{.Label "ssp.port"}}').split() if p.isdigit()}
    free = next((p for p in range(DOCKER_PORT_MIN, DOCKER_PORT_MAX + 1) if p not in used), None)
    if free is None:
        raise ApiError("No free Docker ports left; delete a cluster first", 507)
    image = DOCKER_IMAGES[flavor].format(v=tpl["version"])
    try:
        _docker_run(name, tpl, owner, free, pw, image)
    except ApiError as e:
        subprocess.run(["docker", "volume", "rm", "-f", f"ssp-{name}"], capture_output=True)
        if flavor != "pg" and re.search(r"not found|denied|unauthorized|no such|pull access", str(e), re.I):
            raise ApiError(f"Cannot pull {image}: {e}. Run `docker login docker.enterprisedb.com` "
                           f"(user k8s, your EDB subscription token) or re-run ./00-provision.sh.", 502)
        raise
    return free


def _docker_run(name, tpl, owner, free, pw, image):
    flavor = tpl["flavor"]
    labels = ["--label", "ssp.managed=true", "--label", f"ssp.owner={owner}", "--label", f"ssp.template={tpl['id']}",
              "--label", f"ssp.template-name={tpl['name']}", "--label", f"ssp.flavor={flavor}",
              "--label", f"ssp.port={free}", "--label", f"ssp.version={tpl['version']}"]
    limits = ["--cpus", docker_cpus(tpl["cpu"]), "--memory", tpl["memory"].replace("Mi", "m").replace("Gi", "g")]
    vol = f"ssp-{name}"
    if flavor == "pg":
        docker("run", "-d", "--name", f"ssp-{name}", "--restart", "unless-stopped", *limits,
               "-p", f"{free}:{DOCKER_PG_PORT}", "-v", f"{vol}:/var/lib/postgresql", *labels,
               "-e", "POSTGRES_USER=app", "-e", "POSTGRES_DB=app", "-e", f"POSTGRES_PASSWORD={pw}", "-e", "SSP_DB=app",
               image)
        return
    # EDB operand image: volume must be writable by uid 26 (postgres), then init + start the server.
    docker("volume", "create", vol)
    docker("run", "--rm", "-u", "0", "-v", f"{vol}:/var/lib/pgdata", "--entrypoint", "chown", image, "26:26", "/var/lib/pgdata")
    docker("run", "-d", "--name", f"ssp-{name}", "--restart", "unless-stopped", *limits,
           "-p", f"{free}:{DOCKER_PG_PORT}", "-v", f"{vol}:/var/lib/pgdata", *labels,
           "-e", f"SSP_PASSWORD={pw}", "-e", "SSP_DB=postgres",
           "-e", "SSP_BIN=" + DOCKER_BIN[flavor].format(v=tpl["version"]), "-e", f"SSP_SERVER={DOCKER_SERVER[flavor]}",
           "--entrypoint", "sh", image, "-c", DOCKER_START)


def docker_list(owner=None):
    args = ["ps", "-a", "--filter", "label=ssp.managed=true"]
    if owner:
        args += ["--filter", f"label=ssp.owner={owner}"]
    ids = docker(*args, "-q").split()
    if not ids:
        return []
    out = []
    for c in json.loads(docker("inspect", *ids)):
        lb, st = c["Config"]["Labels"], c["State"]
        name = c["Name"].lstrip("/")[4:]
        flavor = lb.get("ssp.flavor", "pg")
        state, phase = "provisioning", "Starting"
        if st.get("Running"):
            isready = (DOCKER_BIN[flavor].format(v=lb.get("ssp.version", "")) + "/pg_isready") if flavor in DOCKER_BIN else "pg_isready"
            ready = subprocess.run(["docker", "exec", c["Id"], isready, "-p", str(DOCKER_PG_PORT)],
                                   capture_output=True).returncode == 0
            state, phase = ("running", "Healthy") if ready else ("provisioning", "Starting database")
        elif st.get("Status") in ("exited", "dead"):
            state, phase = "failed", f"Exited ({st.get('ExitCode')})"
        out.append({
            "name": name, "owner": lb.get("ssp.owner", "?"), "template_id": lb.get("ssp.template"),
            "template": lb.get("ssp.template-name"), "flavor": flavor, "image": c["Config"]["Image"],
            "instances": 1, "ready": 1 if state == "running" else 0, "phase": phase, "state": state,
            "primary": None, "port": int(lb.get("ssp.port", 0)) or None, "storage": None,
            "created": c["Created"], "target": "docker",
            "pods": [{"name": c["Name"].lstrip("/"), "role": "primary", "phase": st.get("Status"),
                      "ready": state == "running", "node": "docker"}]})
    return out



# ----------------------------------------------------------------- virtualbox target
VAGRANTFILE = """# generated by the self-service portal
Vagrant.configure("2") do |c|
  c.vm.box = ENV.fetch("SSP_BOX")
  c.vm.hostname = "ssp-" + ENV.fetch("SSP_NAME")
  c.vm.network "forwarded_port", guest: Integer(ENV.fetch("SSP_GUEST_PORT")), host: Integer(ENV.fetch("SSP_PORT")), host_ip: "127.0.0.1", auto_correct: false
  c.vm.synced_folder ".", "/vagrant", disabled: true
  c.vbguest.auto_update = false if Vagrant.has_plugin?("vagrant-vbguest")
  c.vm.provider "virtualbox" do |v|
    v.name = "ssp-" + ENV.fetch("SSP_NAME")
    v.cpus = Integer(ENV.fetch("SSP_CPUS"))
    v.memory = Integer(ENV.fetch("SSP_MEMORY_MB"))
    v.gui = false
  end
  c.vm.provision "shell", path: "provision.sh", env: {
    "SSP_FLAVOR" => ENV.fetch("SSP_FLAVOR"), "SSP_VERSION" => ENV.fetch("SSP_VERSION"),
    "SSP_PASSWORD" => ENV.fetch("SSP_PASSWORD"), "EDB_SUBSCRIPTION_TOKEN" => ENV.fetch("EDB_SUBSCRIPTION_TOKEN", "")
  }
end
"""

VBOX_PROVISION = r"""#!/usr/bin/env bash
set -euo pipefail
V=$SSP_VERSION
systemctl disable --now firewalld >/dev/null 2>&1 || true
retry() { for i in 1 2 3 4 5; do "$@" && return 0; echo "retry $i: $*" >&2; dnf clean metadata >/dev/null 2>&1 || true; sleep 10; done; return 1; }
for _ in $(seq 1 30); do curl -sf -m 5 -o /dev/null https://download.postgresql.org/ && break; sleep 3; done
case "$SSP_FLAVOR" in
  pg)
    retry dnf install -y "https://download.postgresql.org/pub/repos/yum/reporpms/EL-9-$(uname -m)/pgdg-redhat-repo-latest.noarch.rpm"
    # the repo file uses $releasever_minor (e.g. rhel-9.5) but PGDG only publishes rhel-9
    sed -i 's/\$releasever_major\.\$releasever_minor/$releasever_major/g' /etc/yum.repos.d/pgdg-redhat-all.repo
    dnf -qy module disable postgresql || true
    retry dnf install -y "postgresql${V}-server"
    BIN=/usr/pgsql-$V/bin; SVC=postgresql-$V; OSU=postgres; DATA=/var/lib/pgsql/$V/data
    "$BIN/postgresql-$V-setup" initdb ;;
  pge|epas)
    [ -n "$EDB_SUBSCRIPTION_TOKEN" ] || { echo "EDB_SUBSCRIPTION_TOKEN is required for EDB packages" >&2; exit 1; }
    retry bash -c 'curl -1sLf "https://downloads.enterprisedb.com/${EDB_SUBSCRIPTION_TOKEN}/enterprise/setup.rpm.sh" | bash'
    if [ "$SSP_FLAVOR" = epas ]; then
      retry dnf install -y "edb-as${V}-server"
      BIN=/usr/edb/as$V/bin; SVC=edb-as-$V; OSU=enterprisedb; DATA=/var/lib/edb/as$V/data
      PGSETUP_INITDB_OPTIONS="-E UTF-8" "$BIN/edb-as-$V-setup" initdb
    else
      retry dnf install -y "edb-postgresextended${V}-server"
      BIN=/usr/edb/pge$V/bin; SVC=edb-pge-$V; OSU=postgres; DATA=/var/lib/edb-pge/$V/data
      PGSETUP_INITDB_OPTIONS="-E UTF-8" "$BIN/edb-pge-$V-setup" initdb
    fi ;;
  *) echo "unknown flavor $SSP_FLAVOR" >&2; exit 1 ;;
esac
echo "listen_addresses = '*'" >> "$DATA/postgresql.conf"
echo "host all all 0.0.0.0/0 scram-sha-256" >> "$DATA/pg_hba.conf"
systemctl enable --now "$SVC"
for _ in $(seq 1 30); do "$BIN/pg_isready" -q && break; sleep 2; done
su - "$OSU" -c "$BIN/psql -d postgres -qc \"CREATE ROLE app SUPERUSER LOGIN PASSWORD '$SSP_PASSWORD'\""
su - "$OSU" -c "$BIN/psql -d postgres -qc \"CREATE DATABASE app OWNER app\""
echo "SSP_READY"
"""

_vbox_running = set()          # clusters whose `vagrant up` is running in this portal process


def vbox_tools():
    for t in ("VBoxManage", "vagrant"):
        if subprocess.run(["which", t], capture_output=True).returncode != 0:
            raise ApiError(f"{t} is not installed", 503)


def _edb_token():
    tok = os.environ.get("EDB_SUBSCRIPTION_TOKEN")
    if not tok:
        f = Path(os.environ.get("EDB_TOKEN_FILE", Path.home() / ".tokens" / "edb_subscription_token"))
        tok = f.read_text().strip() if f.is_file() else ""
    return tok


def _vbox_write(path, obj):
    path.write_text(json.dumps(obj))
    path.chmod(0o600)


def _vbox_up(d, name, env):
    with open(d / "up.log", "w") as log:
        rc = subprocess.run(["vagrant", "up", "--provider", "virtualbox", "--no-tty"], cwd=d, env=env,
                            stdout=log, stderr=subprocess.STDOUT).returncode
    st = {"state": "ready"} if rc == 0 else {"state": "failed", "error": _vbox_error(d)}
    _vbox_write(d / "status.json", st)
    _vbox_running.discard(name)


def _vbox_error(d):
    lines = [l.strip() for l in (d / "up.log").read_text(errors="replace").splitlines() if l.strip()]
    errs = [l for l in lines if re.search(r"error|failed|cannot|denied|not found|No match", l, re.I)]
    return " | ".join((errs or lines)[-2:])[:300] or "vagrant up failed"


def vbox_deploy(name, tpl, owner):
    vbox_tools()
    if tpl["flavor"] != "pg" and not _edb_token():
        raise ApiError("EDB packages need your subscription token (~/.tokens/edb_subscription_token).", 422)
    used = set()
    for m in VMS.glob("*/meta.json"):
        used.add(json.loads(m.read_text()).get("port"))
    free = next((p for p in range(VBOX_PORT_MIN, VBOX_PORT_MAX + 1) if p not in used), None)
    if free is None:
        raise ApiError("No free VirtualBox ports left; delete a cluster first", 507)
    d = VMS / name
    d.mkdir(parents=True)
    pw = secrets.token_urlsafe(14).replace("-", "x").replace("_", "y")
    (d / "Vagrantfile").write_text(VAGRANTFILE)
    (d / "provision.sh").write_text(VBOX_PROVISION)
    _vbox_write(d / "meta.json", {"name": name, "owner": owner, "template_id": tpl["id"], "template": tpl["name"],
                                  "flavor": tpl["flavor"], "version": tpl["version"], "port": free, "password": pw,
                                  "cpu": tpl["cpu"], "memory": tpl["memory"], "created": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
    _vbox_write(d / "status.json", {"state": "provisioning"})
    mem_mb = max(1024, int(tpl["memory"][:-2]) * (1024 if tpl["memory"].endswith("Gi") else 1))
    cpus = max(1, int(float(docker_cpus(tpl["cpu"])) + 0.999))
    env = {**os.environ, "SSP_BOX": VBOX_BOX, "SSP_NAME": name, "SSP_PORT": str(free), "SSP_CPUS": str(cpus),
           "SSP_MEMORY_MB": str(mem_mb), "SSP_FLAVOR": tpl["flavor"], "SSP_VERSION": tpl["version"],
           "SSP_PASSWORD": pw, "EDB_SUBSCRIPTION_TOKEN": _edb_token(), "VAGRANT_CWD": str(d),
           "SSP_GUEST_PORT": "5444" if tpl["flavor"] == "epas" else "5432"}
    _vbox_running.add(name)
    threading.Thread(target=_vbox_up, args=(d, name, env), daemon=True).start()
    return free


def _vm_state(name):
    p = subprocess.run(["VBoxManage", "showvminfo", f"ssp-{name}", "--machinereadable"], capture_output=True, text=True)
    m = re.search(r'^VMState="?(\w+)"?', p.stdout, re.M)
    return m.group(1) if m else "missing"


def vbox_list(owner=None):
    if not VMS.exists():
        return []
    vbox_tools()
    out = []
    for mf in sorted(VMS.glob("*/meta.json")):
        m = json.loads(mf.read_text())
        if owner and m["owner"] != owner:
            continue
        name, d = m["name"], mf.parent
        try:
            st = json.loads((d / "status.json").read_text())
        except (OSError, ValueError):
            st = {"state": "provisioning"}
        state, phase, vm = "provisioning", "Starting VM", "n/a"
        if st["state"] == "failed":
            state, phase = "failed", st.get("error", "failed")
        elif st["state"] == "provisioning" and name not in _vbox_running:
            state, phase = "failed", "Interrupted (portal restarted). Delete and redeploy."
        elif st["state"] == "provisioning":
            log = (d / "up.log").read_text(errors="replace") if (d / "up.log").exists() else ""
            phase = ("Installing " + FLAVORS[m["flavor"]]["label"]) if "Running provisioner" in log else \
                    ("Booting VM" if "Booting VM" in log else "Importing base box")
        else:
            vm = _vm_state(name)
            state, phase = ("running", "Healthy") if vm == "running" else ("failed", f"VM {vm}")
        out.append({"name": name, "owner": m["owner"], "template_id": m["template_id"], "template": m["template"],
                    "flavor": m["flavor"], "image": VBOX_BOX, "instances": 1, "ready": 1 if state == "running" else 0,
                    "phase": phase, "state": state, "primary": None, "port": m["port"], "storage": None,
                    "created": m["created"], "target": "vbox",
                    "pods": [{"name": f"ssp-{name}", "role": "primary", "phase": vm, "ready": state == "running",
                              "node": "virtualbox"}]})
    return out


def vbox_delete(name):
    d = VMS / name
    env = {**os.environ, "VAGRANT_CWD": str(d)}
    subprocess.run(["vagrant", "destroy", "-f"], cwd=d, env=env, capture_output=True, timeout=180)
    if _vm_state(name) != "missing":      # destroy failed or no .vagrant dir: remove the VM directly
        subprocess.run(["VBoxManage", "controlvm", f"ssp-{name}", "poweroff"], capture_output=True)
        subprocess.run(["VBoxManage", "unregistervm", f"ssp-{name}", "--delete"], capture_output=True)
    import shutil
    shutil.rmtree(d, ignore_errors=True)
    _vbox_running.discard(name)


def list_clusters(owner=None):
    """All clusters across targets. A target that is down becomes a warning, not an error."""
    clusters, warnings = [], []
    for key, fn in (("kind", kind_list), ("docker", docker_list), ("vbox", vbox_list)):
        try:
            clusters += fn(owner)
        except ApiError as e:
            warnings.append({"target": key, "message": str(e)})
    return clusters, warnings


def find_cluster(name):
    """Look a cluster up across targets and check the caller may touch it."""
    uid, u = current_user()
    if not re.fullmatch(r"[a-z0-9-]{1,40}", name):
        raise ApiError("Bad name")
    for c in list_clusters(None if u["role"] == "admin" else uid)[0]:
        if c["name"] == name:
            return c
    raise ApiError("Cluster not found", 404)


# ----------------------------------------------------------------- routes
@app.get("/")
def index():
    return send_from_directory(BASE / "static", "index.html")


@app.get("/api/me")
def me():
    uid = session.get("user")
    return jsonify(user=None if uid not in USERS else {"id": uid, **USERS[uid]},
                   users=[{"id": k, **v} for k, v in USERS.items()],
                   flavors=FLAVORS, targets=TARGETS, operator=OPERATOR)


@app.post("/api/login")
def login():
    uid = (request.get_json(silent=True) or {}).get("user")
    if uid not in USERS:
        raise ApiError("Unknown user", 404)
    session["user"] = uid
    return jsonify(user={"id": uid, **USERS[uid]})


@app.post("/api/logout")
def logout():
    session.clear()
    return jsonify(ok=True)


@app.get("/api/templates")
def templates_list():
    current_user()
    return jsonify(load_templates())


@app.post("/api/templates")
def template_create():
    require_admin()
    t = clean_template(request.get_json(force=True))
    with _lock:
        items = load_templates()
        items.append(t)
        save_templates(items)
    return jsonify(t), 201


@app.put("/api/templates/<tid>")
def template_update(tid):
    require_admin()
    with _lock:
        items = load_templates()
        for i, t in enumerate(items):
            if t["id"] == tid:
                items[i] = clean_template(request.get_json(force=True), tid)
                save_templates(items)
                return jsonify(items[i])
    raise ApiError("Template not found", 404)


@app.delete("/api/templates/<tid>")
def template_delete(tid):
    require_admin()
    with _lock:
        items = load_templates()
        save_templates([t for t in items if t["id"] != tid])
    return jsonify(ok=True)


@app.get("/api/clusters")
def clusters():
    uid, u = current_user()
    items, warnings = list_clusters(None if u["role"] == "admin" else uid)
    return jsonify(clusters=items, warnings=warnings)


@app.post("/api/clusters")
def cluster_deploy():
    uid, u = current_user()
    body = request.get_json(force=True)
    name = (body.get("name") or "").strip().lower()
    if not re.fullmatch(r"[a-z]([a-z0-9-]{0,28}[a-z0-9])?", name):
        raise ApiError("Name: lowercase letters, digits and dashes, starting with a letter (max 30)")
    tpl = next((t for t in load_templates() if t["id"] == body.get("template_id")), None)
    if not tpl:
        raise ApiError("Template not found", 404)
    target = body.get("target") or tpl.get("targets", list(TARGETS))[0]
    if target not in tpl.get("targets", list(TARGETS)):
        raise ApiError("This template cannot be deployed to that target")
    with _lock:
        if any(c["name"] == name for c in list_clusters()[0]):
            raise ApiError(f"A cluster named '{name}' already exists", 409)
        if target == "docker":
            port = docker_deploy(name, tpl, uid)
        elif target == "vbox":
            port = vbox_deploy(name, tpl, uid)
        else:
            free = [p for p in range(NODEPORT_MIN, NODEPORT_MAX + 1) if p not in used_nodeports()]
            if not free:
                raise ApiError("No free ports left; delete a cluster first", 507)
            port = free[0]
            docs = [cluster_manifest(name, tpl, uid), service_manifest(name, uid, port)]
            kubectl("apply", "-f", "-", input_data=yaml.safe_dump_all(docs))
    return jsonify(name=name, port=port, target=target), 201


@app.delete("/api/clusters/<name>")
def cluster_delete(name):
    c = find_cluster(name)
    if c["target"] == "vbox":
        vbox_delete(name)
    elif c["target"] == "docker":
        docker("rm", "-f", "-v", f"ssp-{name}")
        subprocess.run(["docker", "volume", "rm", "-f", f"ssp-{name}"], capture_output=True)
    else:
        kubectl("delete", CRD, name, "-n", NAMESPACE, "--wait=false")
        kubectl("delete", "svc", f"{name}-ext", "-n", NAMESPACE, "--ignore-not-found")
    return jsonify(ok=True)


@app.get("/api/clusters/<name>/credentials")
def cluster_credentials(name):
    import base64
    c = find_cluster(name)
    if c["target"] == "vbox":
        m = json.loads((VMS / name / "meta.json").read_text())
        user, pw, db = "app", m["password"], "app"
    elif c["target"] == "docker":
        env = dict(e.split("=", 1) for e in json.loads(docker("inspect", f"ssp-{name}"))[0]["Config"]["Env"])
        user, pw, db = "app", env.get("SSP_PASSWORD") or env.get("POSTGRES_PASSWORD"), env.get("SSP_DB", "postgres")
    else:
        out = json.loads(kubectl("get", "secret", f"{name}-app", "-n", NAMESPACE, "-o", "json"))
        d = {k: base64.b64decode(v).decode() for k, v in out["data"].items()}
        user, pw, db = d.get("username"), d.get("password"), d.get("dbname")
    return jsonify(user=user, password=pw, database=db, port=c["port"], target=c["target"],
                   uri=f"postgresql://{user}:{pw}@localhost:{c['port']}/{db}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=5001)
    args = ap.parse_args()
    app.run(host="0.0.0.0", port=args.port, threaded=True)
