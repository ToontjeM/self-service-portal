#!/usr/bin/env bash
# 99-deprovision.sh - Stop the portal and delete the Kind cluster (and every
# Postgres cluster deployed in it) plus all Docker and VirtualBox clusters.
set -uo pipefail
cd "$(dirname "$0")"
PORT=${PORT:-5001}
KIND_CLUSTER=${KIND_CLUSTER:-ssp}
KUBECONFIG_FILE=${K8S_KUBECONFIG:-$PWD/kubeconfig-kind}

PIDS=$(lsof -ti tcp:"$PORT" 2>/dev/null || true)
if [ -n "$PIDS" ]; then
  echo "Stopping portal on port ${PORT} (pid: ${PIDS})"
  kill $PIDS 2>/dev/null || true
  sleep 1
  PIDS=$(lsof -ti tcp:"$PORT" 2>/dev/null || true)
  [ -n "$PIDS" ] && kill -9 $PIDS 2>/dev/null || true
else
  echo "No portal listening on port ${PORT}."
fi

if command -v kind >/dev/null && kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER"; then
  echo "Deleting Kind cluster '$KIND_CLUSTER' ..."
  kind delete cluster --name "$KIND_CLUSTER"
fi
# Docker-target clusters (containers + volumes created by the portal)
if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  IDS=$(docker ps -aq --filter label=ssp.managed=true)
  if [ -n "$IDS" ]; then
    echo "Removing Docker-target clusters ..."
    docker rm -f -v $IDS >/dev/null
  fi
  VOLS=$(docker volume ls -q --filter name=^ssp-)
  [ -n "$VOLS" ] && docker volume rm -f $VOLS >/dev/null
fi
# VirtualBox-target clusters (Vagrant VMs created by the portal)
if command -v VBoxManage >/dev/null; then
  for vm in $(VBoxManage list vms 2>/dev/null | sed -n 's/^"\(ssp-[^"]*\)".*/\1/p'); do
    echo "Removing VirtualBox VM $vm ..."
    VBoxManage controlvm "$vm" poweroff >/dev/null 2>&1 || true
    VBoxManage unregistervm "$vm" --delete >/dev/null 2>&1 || true
  done
fi
rm -f "$KUBECONFIG_FILE" portal.log
rm -rf data
