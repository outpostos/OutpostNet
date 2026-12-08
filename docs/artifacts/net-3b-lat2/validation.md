# Local static gates

On source head `b42c622`, local `go build ./...`, `go vet ./...`, `make fmt`, `make build-agent`, and `go test -tags integration ./internal/meshdirectory -run '^$'` pass. Formatting changes no Go source; `git diff --check` passes. The Mesh command compiles opt-in tests; no external gateway run is claimed.

`python3 -m unittest discover -s hack -p 'test_*.py' -v`: 5/5 pass. `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 .github/workflows/ci.yml`: pass. The validation-only dependency is not added to go.mod/go.sum. Real chrony/NTS requires Linux and is verified by every hosted job.

The deterministic released-port regression is red before the fix; the full local suites exercise its corrected fixture and all other audited fixtures. Local complete race logs and load reports are retained alongside this file. Only the load reports determine whether local timing counts. Functional failures are always retained and require diagnosis.

All new commits have noreply author and committer identities. VM access, baseline changes, merge and original scale qualification are outside this run.
