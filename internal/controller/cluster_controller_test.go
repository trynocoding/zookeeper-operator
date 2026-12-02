package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func TestTemplateUsesDigestRejectsDuplicateOverride(t *testing.T) {
	const prefix = "-Dzookeeper.DigestAuthenticationProvider.superDigest="
	template := &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: build.ZookeeperContainerName,
		Env: []corev1.EnvVar{{
			Name:  "SERVER_JVMFLAGS",
			Value: prefix + "super:original " + prefix + "super:override",
		}},
	}}}}
	if templateUsesDigest(template, "super:original") {
		t.Fatal("a duplicate superDigest override must invalidate the template check")
	}
}
