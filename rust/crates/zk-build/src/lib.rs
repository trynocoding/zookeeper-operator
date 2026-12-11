//! Pure Kubernetes resource and configuration rendering for `ZookeeperCluster`.

mod client_auth;
mod config;
mod config_maps;
mod duration;

pub use config::{
    ConfigError, RenderedConfig, config_hash, ensemble_member, render_config, render_dynamic_seed,
    render_logback, render_zoo_cfg, seed_members,
};
pub use config_maps::{
    ConfigMapError, ConfigMaps, claim_labels, common_labels, render_config_maps, selector_labels,
    static_config_map, validate_jvm_options,
};

mod resources;
mod revision;
mod stateful_set;

pub use client_auth::{
    JAAS_ADMIN_HASH_ANNOTATION, JAAS_ADMIN_USER, JAAS_CONFIG_KEY, JAAS_USERS_SECRET_TYPE,
    render_server_jaas,
};
pub use resources::{
    BuildError, BuildInput, Resources, build_resources, client_hostname, client_port,
    load_balancer_client_endpoints, pod_disruption_budget, stateful_set_wire,
};
pub use revision::{REVISION_ANNOTATION, revision_input, short_hash};
pub use stateful_set::build_stateful_set;
