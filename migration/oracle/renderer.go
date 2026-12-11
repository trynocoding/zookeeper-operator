package main

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func evaluateConfigRenderer(raw []byte, op string) (map[string]any, error) {
	if op == "render_jaas" {
		var input struct {
			Op            string            `json:"op"`
			Users         map[string][]byte `json:"users_b64"`
			AdminPassword []byte            `json:"admin_password_b64"`
		}
		if err := decodeJSON(raw, &input); err != nil {
			return nil, err
		}
		jaas, err := build.RenderServerJAAS(input.Users, string(input.AdminPassword))
		if err != nil {
			return map[string]any{"error": err.Error()}, nil
		}
		return map[string]any{"jaas_b64": base64.StdEncoding.EncodeToString([]byte(jaas))}, nil
	}
	if op == "hash_config" {
		return evaluateConfigHash(raw)
	}
	if op == "load_balancer_endpoints" {
		var input struct {
			Op         string         `json:"op"`
			Service    corev1.Service `json:"service"`
			ClientPort int32          `json:"client_port"`
		}
		if err := decodeJSON(raw, &input); err != nil {
			return nil, err
		}
		return map[string]any{"endpoints": build.LoadBalancerClientEndpoints(&input.Service, input.ClientPort)}, nil
	}
	var input struct {
		Op              string          `json:"op"`
		Cluster         json.RawMessage `json:"cluster"`
		ClusterDomain   string          `json:"cluster_domain"`
		Members         []memberInput   `json:"members"`
		JAASSecretName  string          `json:"jaas_secret_name"`
		JAASAdminHash   string          `json:"jaas_admin_hash"`
		ClientTLSCAHash string          `json:"client_tls_ca_hash"`
		SuperUserDigest string          `json:"super_user_digest"`
		ExternalClient  string          `json:"external_client"`
		Replicas        *int32          `json:"replicas"`
		DisruptionFloor int32           `json:"disruption_floor"`
	}
	if err := decodeJSON(raw, &input); err != nil {
		return nil, err
	}
	var cluster *v1alpha1.ZookeeperCluster
	if err := json.Unmarshal(input.Cluster, &cluster); err != nil {
		return nil, fmt.Errorf("invalid cluster input: %w", err)
	}
	if cluster == nil {
		return nil, errors.New("cluster is required")
	}

	var members []ensemble.Member
	if input.Members == nil {
		members = build.SeedMembers(cluster, input.ClusterDomain)
	} else {
		members = make([]ensemble.Member, 0, len(input.Members))
		for _, value := range input.Members {
			member, err := value.ensembleMember()
			if err != nil {
				return nil, err
			}
			members = append(members, member)
		}
	}
	if op == "render_config_maps" || op == "render_resources" {
		replicas := cluster.Spec.Replicas
		if input.Replicas != nil {
			replicas = *input.Replicas
		}
		res, err := build.Build(build.BuildInput{
			Cluster: cluster, Seed: members, ClusterDomain: input.ClusterDomain,
			JAASSecretName: input.JAASSecretName, JAASAdminHash: input.JAASAdminHash,
			ClientTLSCAHash: input.ClientTLSCAHash, SuperUserDigest: input.SuperUserDigest,
			ExternalClient: input.ExternalClient, Replicas: replicas, DisruptionFloor: input.DisruptionFloor,
		})
		if err != nil {
			return configRenderError(err), nil
		}
		// Compare ConfigMaps as typed Kubernetes wire objects in both languages.
		gvk := metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
		res.ConfigMap.TypeMeta = gvk
		res.StaticConfig.TypeMeta = gvk
		result := map[string]any{"dynamic": res.ConfigMap, "static_config": res.StaticConfig, "config_hash": res.ConfigHash}
		if op == "render_resources" {
			if err := addRenderedResources(result, res); err != nil {
				return nil, err
			}
		}
		return result, nil
	}
	config, err := build.RenderZooCfg(cluster)
	if err != nil {
		return configRenderError(err), nil
	}
	logging := cluster.Spec.Observability.Logging
	logback := build.RenderLogback(logging.Level, logging.Format)
	return map[string]any{
		"zoo_cfg_b64": []byte(config), "logback_b64": []byte(logback),
		"dynamic_seed_b64": []byte(build.RenderDynamicSeed(members)), "config_hash": build.ConfigHash(config, logback),
	}, nil
}

func evaluateConfigHash(raw []byte) (map[string]any, error) {
	var input struct {
		Op      string  `json:"op"`
		ZooCfg  *string `json:"zoo_cfg_b64"`
		Logback *string `json:"logback_b64"`
	}
	if err := decodeJSON(raw, &input); err != nil {
		return nil, err
	}
	if input.ZooCfg == nil || input.Logback == nil {
		return nil, errors.New("hash_config requires zoo_cfg_b64 and logback_b64")
	}
	config, err := decodeBytes("zoo_cfg_b64", *input.ZooCfg)
	if err != nil {
		return nil, err
	}
	logback, err := decodeBytes("logback_b64", *input.Logback)
	if err != nil {
		return nil, err
	}
	return map[string]any{"config_hash": build.ConfigHash(config, logback)}, nil
}

func configRenderError(err error) map[string]any {
	return map[string]any{"error": map[string]any{"message_b64": []byte(err.Error())}}
}

// Verify that the captured bytes are the bytes hashed by the fixed builder.
func addRenderedResources(result map[string]any, res *build.Resources) error {
	res.StatefulSet.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"}
	res.PodDisruptionBudget.TypeMeta = metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"}
	for _, svc := range []*corev1.Service{res.HeadlessService, res.ClientService, res.AdminService, res.MetricsService} {
		svc.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Service"}
	}
	if res.Discovery != nil {
		res.Discovery.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
	}
	template := res.StatefulSet.Spec.Template.DeepCopy()
	revision := template.Annotations[build.RevisionAnnotation]
	delete(template.Annotations, build.RevisionAnnotation)
	revisionInput, err := json.Marshal(template)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(revisionInput)
	if hex.EncodeToString(hash[:8]) != revision {
		return errors.New("captured PodTemplate JSON differs from Go revision hash input")
	}
	result["stateful_set"] = res.StatefulSet
	result["headless_service"] = res.HeadlessService
	result["client_service"] = res.ClientService
	result["admin_service"] = res.AdminService
	result["metrics_service"] = res.MetricsService
	result["pdb"] = res.PodDisruptionBudget
	result["discovery"] = res.Discovery
	result["revision_input_b64"] = revisionInput
	result["init_script_b64"] = []byte(template.Spec.InitContainers[0].Args[0])
	result["zoo_cfg_b64"] = []byte(res.StaticConfig.Data["zoo.cfg"])
	result["logback_b64"] = []byte(res.StaticConfig.Data["logback.xml"])
	result["dynamic_seed_b64"] = []byte(res.ConfigMap.Data[build.DynamicConfigSeedKey])
	return nil
}
