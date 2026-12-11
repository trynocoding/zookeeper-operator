package main

import (
	"bytes"
	"encoding/json"
	"errors"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

type crdResult struct {
	Object any    `json:"object,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Registered only in the archived baseline build with the controller test adapter.
var evaluateController func([]byte) (any, error)

func evaluate(raw []byte) (any, error) {
	var input struct {
		Op string `json:"op"`
	}
	if err := json.Unmarshal(raw, &input); err != nil {
		return nil, err
	}
	switch input.Op {
	case "crd_cluster":
		return roundTripCRD(raw, &v1alpha1.ZookeeperCluster{})
	case "crd_cluster_list":
		return roundTripCRD(raw, &v1alpha1.ZookeeperClusterList{})
	case "render_config", "render_config_maps", "hash_config", "render_resources", "load_balancer_endpoints", "render_jaas":
		return evaluateConfigRenderer(raw, input.Op)
	case "controller_snapshot", "controller_operation", "controller_entry", "controller_storage":
		if evaluateController == nil {
			return nil, errors.New("controller oracle is unavailable")
		}
		return evaluateController(raw)
	default:
		return evaluateEnsemble(raw)
	}
}

func roundTripCRD(raw []byte, target any) (crdResult, error) {
	var operation struct {
		Op     string          `json:"op"`
		Object json.RawMessage `json:"object"`
	}
	if err := decodeJSON(raw, &operation); err != nil {
		return crdResult{}, err
	}
	if !bytes.HasPrefix(operation.Object, []byte("{")) {
		return crdResult{}, errors.New("expected a CRD object")
	}
	if err := json.Unmarshal(operation.Object, target); err != nil {
		return crdResult{Error: "invalid_crd_json"}, nil
	}
	return crdResult{Object: target}, nil
}
