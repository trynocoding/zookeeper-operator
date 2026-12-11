//go:build parity_controller_oracle

package main

import "github.com/zookeeper-operator/zookeeper-operator/internal/controller"

func init() {
	evaluateController = controller.EvaluateParity
}
