# ZooKeeper client dependency

The source, test files, license and published manifest come from the `zookeeper-client` 0.11.3 crates.io release. Its source revision is `0739fd59ebeac7fb2685bb33ac2670b81dc6843c`. The release archive SHA-256 is `5d823562c5dcadce8fce9081a42a3a1ea10f947b75d175e28793203ee978e195`. [Published crate](https://crates.io/crates/zookeeper-client/0.11.3)

The local changes add `TlsOptions::with_server_name` and carry the name to the TLS handshake on each dial. A client can dial a Pod IP while sending SNI and verifying the shared Service DNS name. The manifest selects rustls's ring provider like the Kubernetes adapter. The endpoint string and SASL configuration use their existing behavior. [Upstream TLS dial](https://github.com/kezhuw/zookeeper-client-rust/blob/0739fd59ebeac7fb2685bb33ac2670b81dc6843c/src/tls/client.rs#L165-L168)
