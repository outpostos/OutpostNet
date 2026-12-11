#!/bin/sh
# Preserve commit ancestry without transferring obsolete evidence blobs.
set -eu
umask 077
git config --global remote.origin.promisor true
git config --global remote.origin.partialclonefilter blob:none

# Private Git uses SSH; route it through the same proxy as HTTPS downloads.
# Hosted fallback keeps its direct SSH configuration when no proxy is set.
proxy_url=${https_proxy:-${HTTPS_PROXY:-${http_proxy:-${HTTP_PROXY:-}}}}
if [ -z "$proxy_url" ]; then exit 0; fi
if [ "$#" -ne 1 ]; then
  echo 'usage: ci-private-go.sh <job SSH config path>' >&2
  exit 2
fi
config=$1
config_dir=$(dirname "$config")
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
mkdir -p "$config_dir"
proxy_binary="$config_dir/ci-ssh-proxy"
GO111MODULE=off GOTOOLCHAIN=local go build -o "$proxy_binary" "$script_dir/ci-ssh-proxy.go"
cat > "$config" <<CONFIG
Host github-*
  HostName ssh.github.com
  Port 443
  HostKeyAlias github.com
  ProxyCommand "$proxy_binary" %h %p
  ServerAliveInterval 30
  ServerAliveCountMax 3
CONFIG
