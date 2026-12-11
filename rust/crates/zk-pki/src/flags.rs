use std::{num::IntErrorKind, path::PathBuf};

use ensemble_config::GoQuoted;
use zk_pki::{Error, Options};

#[derive(Clone, Copy)]
pub enum Command {
    Bootstrap,
    Renew,
    Inject,
}

pub enum Invocation {
    Version,
    Help,
    NewRoot(Options, PathBuf),
    Cluster(Options, Command),
}

enum Kind {
    String,
    Integer,
    Boolean,
}

struct Flag {
    name: &'static str,
    kind: Kind,
    usage: &'static str,
    default: &'static str,
}

fn flag(name: &'static str, kind: Kind, usage: &'static str, default: &'static str) -> Flag {
    Flag {
        name,
        kind,
        usage,
        default,
    }
}

pub fn parse(args: &[String]) -> Result<Invocation, Error> {
    let Some((mode, args)) = args.split_first() else {
        return Err(usage());
    };
    let mode = mode.as_str();
    if mode == "version" && args.is_empty() {
        return Ok(Invocation::Version);
    }
    let command = match mode {
        "bootstrap" => Some(Command::Bootstrap),
        "inject-ca" => Some(Command::Inject),
        "renew" => Some(Command::Renew),
        "new-root" => None,
        _ => return Err(usage()),
    };

    let mut fields = vec![
        flag(
            "namespace",
            Kind::String,
            "Webhook Service and Secrets namespace.",
            "zookeeper-operator-system",
        ),
        flag(
            "service",
            Kind::String,
            "Webhook Service name.",
            "zookeeper-operator-webhook-service",
        ),
        flag(
            "serving-secret",
            Kind::String,
            "TLS Secret name.",
            "zookeeper-operator-webhook-cert",
        ),
        flag(
            "signing-secret",
            Kind::String,
            "Signing Secret name (default: serving Secret name + -ca).",
            "",
        ),
        flag(
            "configuration",
            Kind::String,
            "ValidatingWebhookConfiguration name.",
            "zookeeper-operator-validating-webhook-configuration",
        ),
        flag(
            "webhook",
            Kind::String,
            "Webhook entry name.",
            "zookeepercluster-validate.zookeeper.operator.io",
        ),
        flag(
            "release",
            Kind::String,
            "Expected Helm release name, in --namespace.",
            "",
        ),
    ];
    if mode == "inject-ca" {
        fields.push(flag(
            "ca-file",
            Kind::String,
            "Read the public CA from this file instead of the serving Secret API.",
            "",
        ));
    } else {
        fields.extend([
            flag("ca-validity-days", Kind::Integer, "New signing CA lifetime in days; never rewrites an existing CA.", "36500"),
            flag("serving-validity-days", Kind::Integer, "New serving certificate lifetime in days.", "3650"),
            flag("renew-before-days", Kind::Integer, "Renew when the remaining serving certificate lifetime is at or below this many days.", "90"),
        ]);
    }
    if mode == "renew" {
        fields.push(flag(
            "force",
            Kind::Boolean,
            "Reissue a healthy serving certificate under the same CA.",
            "",
        ));
    }
    if mode == "new-root" {
        fields.push(flag(
            "out-dir",
            Kind::String,
            "New private directory for replacement PKI; no cluster writes.",
            "",
        ));
    }
    fields.sort_unstable_by_key(|field| field.name);
    let mut options = Options::default();
    let mut dir = String::new();
    let mut args = args.iter().peekable();
    while let Some(arg) = args.next() {
        let Some(body) = arg.strip_prefix('-').filter(|body| !body.is_empty()) else {
            return Err(unexpected(std::iter::once(arg).chain(args)));
        };
        if body == "-" {
            if args.peek().is_some() {
                return Err(unexpected(args));
            }
            break;
        }
        let body = body.strip_prefix('-').unwrap_or(body);
        let (name, attached) = body
            .split_once('=')
            .map_or((body, None), |(name, value)| (name, Some(value)));
        if name.is_empty() || name.starts_with('-') {
            return Err(flag_error(mode, &fields, format!("bad flag syntax: {arg}")));
        }
        if matches!(name, "help" | "h") {
            print_usage(mode, &fields);
            return Ok(Invocation::Help);
        }
        let field = fields
            .iter()
            .find(|field| field.name == name)
            .ok_or_else(|| {
                flag_error(
                    mode,
                    &fields,
                    format!("flag provided but not defined: -{name}"),
                )
            })?;
        let value = match field.kind {
            Kind::Boolean => attached.unwrap_or("true"),
            _ => attached
                .or_else(|| args.next().map(String::as_str))
                .ok_or_else(|| {
                    flag_error(mode, &fields, format!("flag needs an argument: -{name}"))
                })?,
        };
        match name {
            "namespace" => options.namespace = value.into(),
            "service" => options.service = value.into(),
            "serving-secret" => options.serving_secret = value.into(),
            "signing-secret" => options.signing_secret = value.into(),
            "configuration" => options.configuration = value.into(),
            "webhook" => options.webhook = value.into(),
            "release" => options.release = value.into(),
            "ca-file" => options.ca_file = (!value.is_empty()).then(|| value.into()),
            "out-dir" => dir = value.into(),
            "force" => {
                options.force = match value {
                    "1" | "t" | "T" | "TRUE" | "true" | "True" => true,
                    "0" | "f" | "F" | "FALSE" | "false" | "False" => false,
                    _ => {
                        return Err(flag_error(
                            mode,
                            &fields,
                            format!(
                                "invalid boolean value {} for -force: parse error",
                                GoQuoted(value.as_bytes())
                            ),
                        ));
                    }
                }
            }
            "ca-validity-days" | "serving-validity-days" | "renew-before-days" => {
                let days = go_integer(value).map_err(|reason| {
                    flag_error(
                        mode,
                        &fields,
                        format!(
                            "invalid value {} for flag -{name}: {reason}",
                            GoQuoted(value.as_bytes())
                        ),
                    )
                })?;
                match name {
                    "ca-validity-days" => options.policy.ca_days = days,
                    "serving-validity-days" => options.policy.serving_days = days,
                    _ => options.policy.renew_before_days = days,
                }
            }
            _ => unreachable!("known CLI flag"),
        }
    }
    options.resolve_signing_name();
    options.validate()?;
    if !matches!(command, Some(Command::Inject)) {
        options.policy.validate()?;
    }
    match command {
        Some(command) => Ok(Invocation::Cluster(options, command)),
        None if dir.is_empty() => Err(Error::Invalid("new-root requires --out-dir".into())),
        None => Ok(Invocation::NewRoot(options, dir.into())),
    }
}

fn go_integer(value: &str) -> Result<i64, &'static str> {
    const PARSE: &str = "parse error";
    let (sign, unsigned) = match value.as_bytes().first() {
        Some(b'-') => ("-", &value[1..]),
        Some(b'+') => ("", &value[1..]),
        _ => ("", value),
    };
    let (radix, digits, prefix) = match unsigned.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, &unsigned[2..], true),
        [b'0', b'o' | b'O', ..] => (8, &unsigned[2..], true),
        [b'0', b'b' | b'B', ..] => (2, &unsigned[2..], true),
        [b'0', ..] => (8, unsigned, false),
        _ => (10, unsigned, false),
    };
    let mut normalized = String::from(sign);
    let mut digit_seen = prefix;
    for c in digits.chars() {
        if c == '_' {
            if !digit_seen {
                return Err(PARSE);
            }
            digit_seen = false;
        } else if c.is_digit(radix) {
            normalized.push(c);
            digit_seen = true;
        } else {
            return Err(PARSE);
        }
    }
    if !digit_seen || normalized == sign {
        return Err(PARSE);
    }
    i64::from_str_radix(&normalized, radix).map_err(|error| match error.kind() {
        IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => "value out of range",
        _ => PARSE,
    })
}

fn unexpected<'a>(args: impl Iterator<Item = &'a String>) -> Error {
    Error::Invalid(format!(
        "unexpected arguments: [{}]",
        args.map(String::as_str).collect::<Vec<_>>().join(" ")
    ))
}

fn usage() -> Error {
    Error::Invalid("usage: certtool {bootstrap|inject-ca|renew|new-root|version}".into())
}

fn print_usage(mode: &str, fields: &[Flag]) {
    eprintln!("Usage of {mode}:");
    for field in fields {
        let kind = match field.kind {
            Kind::Boolean => "",
            Kind::Integer => " int",
            Kind::String => " string",
        };
        let suffix = match (&field.kind, field.default) {
            (_, "") => String::new(),
            (Kind::String, value) => format!(" (default {})", GoQuoted(value.as_bytes())),
            (_, value) => format!(" (default {value})"),
        };
        eprintln!("  -{}{kind}\n    \t{}{suffix}", field.name, field.usage);
    }
}

fn flag_error(mode: &str, fields: &[Flag], message: String) -> Error {
    eprintln!("{message}");
    print_usage(mode, fields);
    Error::Invalid(message)
}
