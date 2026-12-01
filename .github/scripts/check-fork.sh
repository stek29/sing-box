#!/usr/bin/env bash
set -euo pipefail

python3 .github/scripts/test-maintenance.py
upstream=$(cat UPSTREAM_VERSION)
version=$(cat FORK_VERSION)
if [[ ! "$upstream" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ||
      ! "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+-ss\.[1-9][0-9]*$ ||
      "${version%-ss.*}" != "$upstream" ]]; then
  echo 'Invalid upstream/fork version pair' >&2
  exit 1
fi
git fetch --no-tags https://github.com/SagerNet/sing-box.git "refs/tags/$upstream"
git merge-base --is-ancestor 'FETCH_HEAD^{commit}' HEAD

tags=with_quic,with_utls,with_wireguard,with_gvisor,with_clash_api,badlinkname,tfogo_checklinkname0
go test -race -tags "$tags" -ldflags=-checklinkname=0 . ./adapter ./adapter/outbound ./protocol/group ./route/rule ./option ./dns ./include
go test -race -tags "$tags,without_api_service" -ldflags=-checklinkname=0 ./include
go vet -tags "$tags" . ./adapter ./adapter/outbound ./protocol/group ./route/rule ./option ./dns ./include
go build -tags "$tags" -ldflags=-checklinkname=0 -o "${RUNNER_TEMP:-/tmp}/spoofskipper-sing-box" ./cmd/sing-box
