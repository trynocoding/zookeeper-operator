SHELL := /bin/bash
# Match the toolchain installed by CI from go.mod, even with a newer host Go.
export GOTOOLCHAIN := go$(shell awk '$$1 == "go" { print $$2; exit }' go.mod)
LOCALBIN ?= $(PWD)/bin
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
IMG ?= zookeeper-operator:dev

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

.PHONY: test
test:
	go test ./...

.PHONY: test-e2e
test-e2e:
	bash hack/test-e2e.sh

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

.PHONY: docker-build
docker-build:
	docker build -t $(IMG) .

.PHONY: webhook-certs
webhook-certs:
	./hack/webhook-certs.sh --renew

.PHONY: webhook-ca
webhook-ca:
	./hack/webhook-certs.sh --ca-only

.PHONY: deploy
deploy:
	./hack/webhook-certs.sh --ensure
	kubectl apply -k config/default
	./hack/webhook-certs.sh --ca-only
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