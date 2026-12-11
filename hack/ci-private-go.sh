#!/bin/sh
# Go may fetch every head/tag to resolve a pseudo-version's abbreviated hash.
# Keep commit ancestry, but fetch file contents only when Go archives its module.
# This avoids transferring old evidence blobs; go.sum verification still applies.
set -eu
git config --global remote.origin.promisor true
git config --global remote.origin.partialclonefilter blob:none
