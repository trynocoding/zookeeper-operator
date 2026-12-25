SHELL := /bin/bash
# Match the toolchain installed by CI from go.mod, even with a newer host Go.
export GOTOOLCHAIN := go$(shell awk '$$1 == "go" { print $$2; exit }' go.mod)
LOCALBIN ?= $(PWD)/bin
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
IMG ?= zookeeper-operator:dev
DEPLOY_CONFIG ?= config/default
CERTTOOL ?= go run ./cmd/certtool

.PHONY: all
all: build

.PHONY: fmt
fmt:
	go fmt ./...

.PHONY: vet
vet:
	go vet ./...

.PHONY: build
build: fmt vet
	go build -o bin/manager ./cmd
	go build -o bin/certtool ./cmd/certtool

.PHONY: test
test:
	go test ./...

.PHONY: test-envtest
test-envtest:
	@set -e; \
	assets="$${KUBEBUILDER_ASSETS:-}"; \
	if [[ -z "$$assets" ]]; then \
		assets=$$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.3 use -p path 1.34.1); \
	fi; \
	if [[ ! -x "$$assets/kube-apiserver" || ! -x "$$assets/etcd" ]]; then \
		echo "Missing kube-apiserver or etcd in $$assets" >&2; exit 1; \
	fi; \
	KUBEBUILDER_ASSETS="$$assets" go test -count=1 -v ./internal/controller -run '^TestAPIServer$$'

.PHONY: test-e2e
test-e2e:
	bash hack/test-e2e.sh

.PHONY: test-helm
test-helm:
	helm lint --namespace zookeeper-operator-system charts/zookeeper-operator
	ZK_TEST_HELM=1 go test ./test/chart

.PHONY: test-e2e-helm
test-e2e-helm:
	bash hack/test-e2e-helm.sh

.PHONY: controller-gen
controller-gen:
	@mkdir -p $(LOCALBIN)
	@test -x $(CONTROLLER_GEN) || GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.19.0

.PHONY: generate
generate: controller-gen
	$(CONTROLLER_GEN) object paths=./api/...

.PHONY: manifests
manifests: controller-gen
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:artifacts:config=config/crd/bases
	$(CONTROLLER_GEN) rbac:roleName=zookeeper-operator-manager paths=./internal/controller/... output:rbac:artifacts:config=config/rbac
	$(CONTROLLER_GEN) webhook paths=./internal/webhook/... output:webhook:artifacts:config=config/webhook
	$(MAKE) chart-sync

.PHONY: chart-sync
chart-sync:
	test -d config/crd/bases
	rm -rf charts/zookeeper-operator/crds
	mkdir -p charts/zookeeper-operator/crds
	shopt -s nullglob; crds=(config/crd/bases/*.yaml); \
		if (( $${#crds[@]} )); then cp "$${crds[@]}" charts/zookeeper-operator/crds/; fi
	cp config/webhook/manifests.yaml charts/zookeeper-operator/generated/webhook.yaml
	cp config/rbac/role.yaml charts/zookeeper-operator/generated/manager-role.yaml

.PHONY: docker-build
docker-build:
	docker build -t $(IMG) .

.PHONY: webhook-certs
webhook-certs:
	go run ./cmd/certtool renew --force

.PHONY: webhook-ca
webhook-ca:
	go run ./cmd/certtool inject-ca

.PHONY: deploy
deploy:
	kubectl create namespace zookeeper-operator-system --dry-run=client -o yaml | kubectl apply -f -
	$(CERTTOOL) bootstrap
	kubectl apply -k "$(DEPLOY_CONFIG)"
	$(CERTTOOL) inject-ca
	kubectl -n zookeeper-operator-system rollout status deployment/zookeeper-operator --timeout=180s

.PHONY: undeploy
undeploy:
	kubectl delete -k config/default --ignore-not-found

.PHONY: install-crds
install-crds:
	kubectl apply -f config/crd/bases

.PHONY: sample
sample:
	kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml

.PHONY: clean
clean:
	rm -rf bin
