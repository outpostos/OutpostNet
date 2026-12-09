#!/usr/bin/env python3
"""Reproduce NET-121's race using main plus the behavior-neutral dial seam."""
import json
from pathlib import Path
import subprocess
import tempfile

repo = Path(__file__).resolve().parents[3]
base = subprocess.check_output(
    ["git", "show", "ff145e4:pkg/tunnel/lifecycle.go"], cwd=repo, text=True
)
old = "func (mc *ManagedClient) Connect(ctx context.Context) error {"
new = """func (mc *ManagedClient) Connect(ctx context.Context) error {
    return mc.connect(ctx, dialAndAuth)
}
func (mc *ManagedClient) connect(ctx context.Context, dial func(context.Context, ClientConfig) (*quic.Conn, error)) error {"""
assert base.count(old) == 1
base = base.replace(old, new, 1).replace(
    "conn, err := dialAndAuth(ctx, cfg)", "conn, err := dial(ctx, cfg)", 1
)
with tempfile.TemporaryDirectory(prefix="net121-red-") as temp:
    source = Path(temp) / "lifecycle.go"
    source.write_text(base)
    overlay = Path(temp) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(repo / "pkg/tunnel/lifecycle.go"): str(source)}}))
    result = subprocess.run(
        ["go", "test", "-overlay=" + str(overlay), "-race", "-count=500", "-failfast",
         "./pkg/tunnel", "-run", "^TestManagedClientConnectCloseHandoff$"],
        cwd=repo,
    )
    # A failing Go/race exit is the expected red result; preserve it for callers.
    raise SystemExit(result.returncode)
