use std::collections::HashSet;
use std::net::IpAddr;

use crate::{Member, ParseError, PortKind};

/// The contents of `/zookeeper/config`, including the unmodified input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub raw: Vec<u8>,
    pub version: i64,
    pub members: Vec<Member>,
}

/// Parses an ensemble configuration and returns its members in ascending ID order.
pub fn parse_config(raw: &[u8]) -> Result<Config, ParseError> {
    let mut version = None;
    let mut members = Vec::new();
    let mut seen_ids = HashSet::new();

    for line in raw.split(|&b| b == b'\n').map(trim_space) {
        if line.starts_with(b"#") {
            continue;
        }
        let Some((key, value)) = split_once(line, b'=') else {
            continue;
        };
        if key == b"version" {
            if version.is_some() {
                return Err(ParseError::InvalidConfigVersion(value.to_vec()));
            }
            version = Some(parse_version(value)?);
        } else if let Some(id) = key.strip_prefix(b"server.") {
            let member = parse_member(id, value)?;
            if !seen_ids.insert(member.id) {
                return Err(ParseError::DuplicateMemberId(member.id));
            }
            members.push(member);
        }
    }

    let Some(version) = version.filter(|_| !members.is_empty()) else {
        return Err(ParseError::NoDynamicConfig);
    };
    members.sort_unstable_by_key(|member| member.id);
    Ok(Config {
        raw: raw.to_vec(),
        version,
        members,
    })
}

fn parse_version(value: &[u8]) -> Result<i64, ParseError> {
    if value.first().is_some_and(u8::is_ascii_hexdigit)
        && let Ok(text) = std::str::from_utf8(value)
        && let Ok(version) = i64::from_str_radix(text, 16)
    {
        return Ok(version);
    }
    Err(ParseError::InvalidConfigVersion(value.to_vec()))
}

fn parse_member(id: &[u8], value: &[u8]) -> Result<Member, ParseError> {
    let id = parse_i32(id)
        .filter(|&number| number > 0)
        .ok_or_else(|| ParseError::InvalidMemberId(id.to_vec()))?;
    let (address, client) = split_once(value, b';').unwrap_or((value, b""));
    let mut parts = address.split(|&b| b == b':');
    let (Some(host), Some(quorum), Some(election)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(ParseError::InvalidServerAddress(value.to_vec()));
    };
    let role = parts.next().unwrap_or_default();
    if host.is_empty() || parts.next().is_some() {
        return Err(ParseError::InvalidServerAddress(value.to_vec()));
    }

    let quorum_port = parse_port(id, PortKind::Quorum, quorum)?;
    let election_port = parse_port(id, PortKind::Election, election)?;
    let role: &[u8] = match role {
        b"" | b"participant" => b"participant",
        b"observer" => b"observer",
        _ => {
            return Err(ParseError::InvalidRole {
                id,
                value: role.to_vec(),
            });
        }
    };

    let (client_host, client_port) = if client.is_empty() {
        (&b""[..], 0)
    } else {
        let (host, port) = split_host_port(client).unwrap_or((b"", client));
        let host = if is_unspecified_ip(host) { b"" } else { host };
        (host, parse_port(id, PortKind::Client, port)?)
    };
    Ok(Member {
        id,
        host: host.to_vec(),
        role: role.to_vec(),
        quorum_port,
        election_port,
        client_port,
        client_host: client_host.to_vec(),
    })
}

fn parse_i32(bytes: &[u8]) -> Option<i32> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn parse_port(id: i32, kind: PortKind, bytes: &[u8]) -> Result<i32, ParseError> {
    parse_i32(bytes)
        .filter(|number| (1..=65535).contains(number))
        .ok_or_else(|| ParseError::InvalidPort {
            id,
            kind,
            value: bytes.to_vec(),
        })
}

fn split_once(bytes: &[u8], delimiter: u8) -> Option<(&[u8], &[u8])> {
    let index = bytes.iter().position(|&b| b == delimiter)?;
    Some((&bytes[..index], &bytes[index + 1..]))
}

fn split_host_port(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let separator = bytes.iter().rposition(|&b| b == b':')?;
    let (host, port) = (&bytes[..separator], &bytes[separator + 1..]);
    let host = if let Some(bracketed) = host.strip_prefix(b"[") {
        bracketed.strip_suffix(b"]")?
    } else if host.contains(&b':') {
        return None;
    } else {
        host
    };
    let has_bracket = |bytes: &[u8]| bytes.iter().any(|&b| matches!(b, b'[' | b']'));
    (!has_bracket(host) && !has_bracket(port)).then_some((host, port))
}

fn is_unspecified_ip(host: &[u8]) -> bool {
    let Some(ip) = std::str::from_utf8(host)
        .ok()
        .and_then(|host| host.parse::<IpAddr>().ok())
    else {
        return false;
    };
    ip.to_canonical().is_unspecified()
}

fn trim_space(line: &[u8]) -> &[u8] {
    // Malformed UTF-8 is retained and also stops whitespace trimming at that edge.
    let prefix = line.utf8_chunks().next().map_or("", |chunk| chunk.valid());
    let line = &line[prefix.len() - prefix.trim_start().len()..];
    let suffix = line
        .utf8_chunks()
        .last()
        .filter(|chunk| chunk.invalid().is_empty())
        .map_or("", |chunk| chunk.valid());
    &line[..line.len() - (suffix.len() - suffix.trim_end().len())]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_error_retains_position_and_bytes() {
        let config = b"server.7=host:2888:3888;[::1]:\xff\nversion=1";
        assert_eq!(
            parse_config(config),
            Err(ParseError::InvalidPort {
                id: 7,
                kind: PortKind::Client,
                value: vec![0xff],
            }),
        );
    }
}
