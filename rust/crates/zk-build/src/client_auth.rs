use std::{collections::BTreeMap, fmt::Write};

use ensemble_config::GoQuoted;
use k8s_openapi::ByteString;

pub const JAAS_ADMIN_USER: &str = "super";
pub const JAAS_CONFIG_KEY: &str = "jaas.conf";
pub const JAAS_USERS_SECRET_TYPE: &str = "zookeeper.operator.io/jaas-users";
pub const JAAS_ADMIN_HASH_ANNOTATION: &str = "zookeeper.operator.io/jaas-admin-hash";

/// Business users are sorted by name so the resulting immutable Secret is reproducible.
pub fn render_server_jaas(
    users: &BTreeMap<String, ByteString>,
    admin_password: &[u8],
) -> Result<String, String> {
    if !(1..=1000).contains(&users.len()) {
        return Err("expected 1 to 1000 business accounts".into());
    }
    if !valid_password(admin_password) {
        return Err("invalid operator SASL password".into());
    }
    let mut result =
        String::from("Server {\n  org.apache.zookeeper.server.auth.DigestLoginModule required\n");
    writeln!(
        &mut result,
        "  user_{JAAS_ADMIN_USER}={}",
        GoQuoted(admin_password)
    )
    .expect("formatting into a String");
    for (user, password) in users {
        if user == JAAS_ADMIN_USER
            || !(1..=64).contains(&user.len())
            || !user
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(format!(
                "invalid or reserved SASL username {}",
                GoQuoted(user.as_bytes())
            ));
        }
        if !valid_password(&password.0) || password.0 == admin_password {
            return Err(format!(
                "invalid password for SASL username {}",
                GoQuoted(user.as_bytes())
            ));
        }
        writeln!(&mut result, "  user_{user}={}", GoQuoted(&password.0))
            .expect("formatting into a String");
    }
    result.push_str("  ;\n};\n");
    Ok(result)
}

fn valid_password(value: &[u8]) -> bool {
    // Java performs property expansion even inside JAAS quoted values.
    (1..=256).contains(&value.len())
        && value.iter().all(|byte| matches!(byte, b' '..=b'~'))
        && !value.windows(2).any(|pair| pair == b"${")
}
