/// A configured member. String fields preserve the original Go string bytes.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Member {
    pub id: i32,
    pub host: Vec<u8>,
    pub role: Vec<u8>,
    pub quorum_port: i32,
    pub election_port: i32,
    pub client_port: i32,
    pub client_host: Vec<u8>,
}

impl Member {
    /// Formats the member for the reconfiguration API, defaulting zero values.
    pub fn server_line(&self) -> Vec<u8> {
        let role = if self.role.is_empty() {
            b"participant"
        } else {
            self.role.as_slice()
        };
        let quorum = default_port(self.quorum_port, 2888);
        let election = default_port(self.election_port, 3888);
        let client = default_port(self.client_port, 2181);

        let mut line = format!("server.{}=", self.id).into_bytes();
        line.extend_from_slice(&self.host);
        line.extend_from_slice(format!(":{quorum}:{election}:").as_bytes());
        line.extend_from_slice(role);
        line.push(b';');

        if !self.client_host.is_empty() {
            if self.client_host.contains(&b':') {
                line.push(b'[');
                line.extend_from_slice(&self.client_host);
                line.push(b']');
            } else {
                line.extend_from_slice(&self.client_host);
            }
            line.push(b':');
        }
        line.extend_from_slice(client.to_string().as_bytes());
        line
    }
}

fn default_port(port: i32, default: i32) -> i32 {
    if port == 0 { default } else { port }
}
