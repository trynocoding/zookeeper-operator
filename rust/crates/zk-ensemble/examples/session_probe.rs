use std::{error::Error, net::SocketAddr};

use zk_ensemble::{Auth, Client, MemberProbe, PodRef, Tls};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let endpoints = std::env::var("ZK_ENDPOINTS")?
        .split(',')
        .map(str::parse::<SocketAddr>)
        .collect::<Result<Vec<_>, _>>()?;
    let username = std::env::var("ZK_USERNAME")?;
    let password = std::env::var("ZK_PASSWORD")?;
    let ca = std::env::var("ZK_CA_FILE")
        .ok()
        .map(std::fs::read_to_string)
        .transpose()?;
    let server_name = std::env::var("ZK_SERVER_NAME").unwrap_or_default();
    let fault = std::env::var("ZK_FAULT_ENDPOINT")
        .ok()
        .map(|value| value.parse::<SocketAddr>())
        .transpose()?;
    let dial_endpoints = fault.as_ref().map_or(&endpoints[..2], std::slice::from_ref);
    let remove_id = std::env::var("ZK_REMOVE_ID").map_or(Ok(3), |value| value.parse::<i32>())?;
    let auth = if ca.is_some() {
        Auth::Sasl {
            username: &username,
            password: &password,
        }
    } else {
        Auth::Digest {
            username: username.as_bytes(),
            password: password.as_bytes(),
        }
    };
    let connect = || {
        Client::dial(
            dial_endpoints,
            auth,
            ca.as_ref().map(|pem| Tls {
                ca_pem: pem,
                server_name: &server_name,
            }),
        )
    };
    let session = connect().await?;
    let before = session.config().await?;
    assert_eq!(
        before
            .members
            .iter()
            .map(|member| member.id)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );

    let probe = MemberProbe::new(8080)?;
    let mut leaders = 0;
    for (ordinal, endpoint) in endpoints.iter().enumerate() {
        let pod = PodRef {
            id: ordinal as i32 + 1,
            name: format!("zk{}", ordinal + 1),
            ip: Some(endpoint.ip()),
            admin_port: None,
        };
        let (status, error) = probe.observe(&pod).await;
        if let Some(error) = error {
            return Err(error.into());
        }
        assert!(status.synced && status.voting == Some(true));
        leaders += usize::from(status.role == "leader");
    }
    assert_eq!(leaders, 1);
    if ca.is_none() {
        let pod = PodRef {
            id: 1,
            name: "zk1".into(),
            ip: Some(endpoints[0].ip()),
            admin_port: Some(0),
        };
        let (status, error) = probe.observe(&pod).await;
        if let Some(error) = error {
            return Err(error.into());
        }
        assert!(status.synced && status.voting.is_none() && status.leader_id == 0);
    }
    session.confirm_config(before.version).await?;
    let stale = session
        .remove_member(remove_id, before.version.wrapping_add(1))
        .await
        .unwrap_err();
    assert!(matches!(stale, zk_ensemble::Error::Conflict(_)));
    assert_eq!(session.config().await?.version, before.version);
    let outcome = session.remove_member(remove_id, before.version).await;
    if fault.is_some() {
        assert!(
            matches!(outcome, Err(zk_ensemble::Error::DeadlineExceeded)),
            "expected deadline with committed reply withheld, got {outcome:?}"
        );
    }
    match outcome {
        Ok(()) => eprintln!("Rust reconfiguration reply received"),
        Err(
            error @ zk_ensemble::Error::Request {
                source:
                    zookeeper_client::Error::ConnectionLoss | zookeeper_client::Error::ClientClosed,
                ..
            },
        )
        | Err(error @ zk_ensemble::Error::DeadlineExceeded) => {
            eprintln!("Rust reconfiguration reply uncertain: {error}")
        }
        Err(error) => return Err(error.into()),
    }
    session.close();
    let session = connect().await?;
    let after = session.config().await?;
    assert_eq!(
        after
            .members
            .iter()
            .map(|member| member.id)
            .collect::<Vec<_>>(),
        (1..=3).filter(|id| *id != remove_id).collect::<Vec<_>>()
    );
    assert_ne!(before.version, after.version);
    session.confirm_config(after.version).await?;
    session.close();

    if let Some(pem) = &ca {
        let wrong = Client::dial(
            &endpoints[..2],
            Auth::Sasl {
                username: &username,
                password: &password,
            },
            Some(Tls {
                ca_pem: pem,
                server_name: "wrong-identity.invalid",
            }),
        )
        .await;
        assert!(
            wrong.is_err(),
            "a wrong SNI or certificate identity must prevent the connection"
        );
    }
    println!(
        "members=3->2 config_version_changed=true stale_cas=Conflict quorum_confirmation=true admin_leaders={leaders} tls={} forced_timeout={}",
        ca.is_some(),
        fault.is_some()
    );
    Ok(())
}
