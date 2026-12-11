use std::fmt::{self, Write};
use unicode_properties::{GeneralCategoryGroup, UnicodeGeneralCategory};

/// Identifies which member port failed to parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortKind {
    Quorum,
    Election,
    Client,
}

/// A rejected dynamic configuration, with the bytes needed for its diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    NoDynamicConfig,
    InvalidConfigVersion(Vec<u8>),
    DuplicateMemberId(i32),
    InvalidMemberId(Vec<u8>),
    InvalidServerAddress(Vec<u8>),
    InvalidPort {
        id: i32,
        kind: PortKind,
        value: Vec<u8>,
    },
    InvalidRole {
        id: i32,
        value: Vec<u8>,
    },
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoDynamicConfig => f.write_str("zookeeper ensemble has no dynamic configuration"),
            Self::InvalidConfigVersion(value) => {
                write!(
                    f,
                    "invalid ZooKeeper configuration version {}",
                    GoQuoted(value)
                )
            }
            Self::DuplicateMemberId(id) => write!(f, "duplicate ZooKeeper member id {id}"),
            Self::InvalidMemberId(value) => write!(f, "invalid server id {}", GoQuoted(value)),
            Self::InvalidServerAddress(value) => {
                write!(f, "invalid server address {}", GoQuoted(value))
            }
            Self::InvalidPort { id, value, .. } => {
                write!(f, "server {id}: invalid port {}", GoQuoted(value))
            }
            Self::InvalidRole { id, value } => {
                write!(f, "server {id}: invalid role {}", GoQuoted(value))
            }
        }
    }
}

impl std::error::Error for ParseError {}

/// Formats arbitrary bytes with Go's `%q` string escaping rules.
pub struct GoQuoted<'a>(pub &'a [u8]);

impl fmt::Display for GoQuoted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Go's %q uses Unicode printability and escapes each invalid UTF-8 byte.
        f.write_char('"')?;
        for chunk in self.0.utf8_chunks() {
            for ch in chunk.valid().chars() {
                match ch {
                    '"' => f.write_str(r#"\""#)?,
                    '\\' => f.write_str(r"\\")?,
                    '\x07' => f.write_str(r"\a")?,
                    '\x08' => f.write_str(r"\b")?,
                    '\x0c' => f.write_str(r"\f")?,
                    '\n' => f.write_str(r"\n")?,
                    '\r' => f.write_str(r"\r")?,
                    '\t' => f.write_str(r"\t")?,
                    '\x0b' => f.write_str(r"\v")?,
                    '\0'..='\x1f' | '\x7f' => write!(f, r"\x{:02x}", ch as u32)?,
                    ' ' => f.write_char(ch)?,
                    _ => match ch.general_category_group() {
                        GeneralCategoryGroup::Letter
                        | GeneralCategoryGroup::Mark
                        | GeneralCategoryGroup::Number
                        | GeneralCategoryGroup::Punctuation
                        | GeneralCategoryGroup::Symbol => f.write_char(ch)?,
                        _ if ch <= '\u{ffff}' => write!(f, r"\u{:04x}", ch as u32)?,
                        _ => write!(f, r"\U{:08x}", ch as u32)?,
                    },
                }
            }
            for byte in chunk.invalid() {
                write!(f, r"\x{byte:02x}")?;
            }
        }
        f.write_char('"')
    }
}
