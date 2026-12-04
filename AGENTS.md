# Repository Guidelines

## Project Stage

The operator is in development and has not been released. Unless explicitly requested, do not add or require upgrade, migration, or backward-compatibility paths for earlier operator builds, CRD schemas, or development installations. Validate the current branch from a clean installation. This does not remove the ZooKeeper rolling-upgrade and data-retention behavior the operator explicitly supports.

## Project Structure

- `cmd/main.go` starts the operator manager. `api/v1alpha1/` defines the `ZookeeperCluster` API, Kubebuilder markers, and generated deepcopy code.
- `internal/controller/` contains reconciliation, status, and finalization code. `internal/build/` renders ZooKeeper configuration and Kubernetes resources. `internal/ensemble/` contains the ZooKeeper client.
- `config/` holds the CRD, RBAC, manager deployment, Kustomize entry point, and sample cluster. See `docs/design/` for design and implementation notes. Unit tests live beside the code.

## Build and Development

Use Go 1.27.4 or newer. For CI-equivalent checks, use the `make` targets, which select the exact Go version from `go.mod`. Docker and `kubectl` are needed for the local cluster workflow.

- `make build` formats and vets the Go code, then writes `bin/manager`.
- `make test` runs all Go tests. `make vet` runs static checks without building the manager.
- `make generate manifests` regenerates deepcopy code, CRD schema, and RBAC. Run it after changing API types or Kubebuilder markers and include the resulting changes.
- `make docker-build` builds `zookeeper-operator:dev`. Load it into a local cluster, then run `make deploy` and `make sample`. Verify readiness with `kubectl get zk -w`. The sample uses the `local-path` StorageClass. Adjust it to match your test cluster.

## Coding Style

Run `make fmt` for standard Go formatting, including tabs for indentation. Follow existing Go naming and lower-camel-case JSON field names such as `readyReplicas`. Keep resource construction in `internal/build/` and ZooKeeper communication in `internal/ensemble/`. Update generated artifacts through their source types and markers.

## Testing

Use Go's `testing` package in same-package `*_test.go` files. Name tests for the behavior they exercise, such as `TestPlanScaleUp`. Run `go test -race ./...` for concurrency changes and `go test ./internal/controller -run TestPlan` for planner changes. Verify affected rollout or scaling behavior on a local cluster when changing those paths.

## Commits and Pull Requests

Use concise, imperative commit subjects such as “Fix rollout quorum check.” In the PR, explain the behavior change, link the relevant issue if available, and record the tests or cluster checks you ran. Call out changes to the CRD, RBAC, or existing cluster behavior.
