use std::{collections::BTreeMap, env};

type Flag = (&'static str, &'static str, &'static str, &'static str);
const FLAGS: [Flag; 13] = [
    (
        "cluster-domain",
        "string",
        "Kubernetes cluster DNS domain.",
        "cluster.local",
    ),
    (
        "health-probe-bind-address",
        "string",
        "The address the health probe endpoint binds to.",
        ":8081",
    ),
    (
        "kubeconfig",
        "string",
        "Paths to a kubeconfig. Only required if out-of-cluster.",
        "",
    ),
    (
        "leader-elect",
        "",
        "Enable leader election for controller manager.",
        "true",
    ),
    (
        "metrics-bind-address",
        "string",
        "The address the metrics endpoint binds to.",
        ":8080",
    ),
    (
        "watch-namespace",
        "string",
        "Namespace to watch. Empty means all namespaces.",
        "",
    ),
    (
        "webhook-cert-dir",
        "string",
        "Directory containing the webhook TLS certificate and key.",
        "/tmp/k8s-webhook-server/serving-certs",
    ),
    (
        "webhook-port",
        "int",
        "Port the validating webhook server listens on.",
        "9443",
    ),
    (
        "zap-devel",
        "",
        "Development Mode defaults(encoder=consoleEncoder,logLevel=Debug,stackTraceLevel=Warn). Production Mode defaults(encoder=jsonEncoder,logLevel=Info,stackTraceLevel=Error)",
        "false",
    ),
    (
        "zap-encoder",
        "value",
        "Zap log encoding (one of 'json' or 'console')",
        "",
    ),
    (
        "zap-log-level",
        "value",
        "Zap Level to configure the verbosity of logging. Can be one of 'debug', 'info', 'error', 'panic'or any integer value > 0 which corresponds to custom debug levels of increasing verbosity",
        "",
    ),
    (
        "zap-stacktrace-level",
        "value",
        "Zap Level at and above which stacktraces are captured (one of 'info', 'error', 'panic').",
        "",
    ),
    (
        "zap-time-encoding",
        "value",
        "Zap time encoding (one of 'epoch', 'millis', 'nano', 'iso8601', 'rfc3339' or 'rfc3339nano'). Defaults to 'epoch'.",
        "",
    ),
];

pub struct Options {
    values: BTreeMap<&'static str, String>,
}

impl Options {
    pub fn get(&self, name: &str) -> &str {
        &self.values[name]
    }
}

pub fn read() -> Result<Option<Options>, String> {
    let mut args = env::args().skip(1);
    let mut values: BTreeMap<_, _> = FLAGS
        .iter()
        .map(|(name, _, _, default)| (*name, (*default).into()))
        .collect();
    while let Some(arg) = args.next() {
        let Some(flag) = arg.strip_prefix('-').filter(|flag| !flag.is_empty()) else {
            break;
        };
        if flag == "-" {
            break;
        }
        let flag = flag.strip_prefix('-').unwrap_or(flag);
        let (name, value) = flag
            .split_once('=')
            .map_or((flag, None), |(name, value)| (name, Some(value)));
        if name.is_empty() || name.starts_with('-') {
            return Err(format!("bad flag syntax: {arg}"));
        }
        if name == "h" || name == "help" {
            usage();
            return Ok(None);
        }
        let &(key, kind, _, _) = FLAGS
            .iter()
            .find(|(key, ..)| *key == name)
            .ok_or_else(|| format!("flag provided but not defined: -{name}"))?;
        let value = match value {
            Some(value) => value.into(),
            None if kind.is_empty() => "true".into(),
            None => args
                .next()
                .ok_or_else(|| format!("flag needs an argument: -{name}"))?,
        };
        let lower = value.to_ascii_lowercase();
        let parsed = match kind {
            "" => match value.as_str() {
                "1" | "t" | "T" | "true" | "TRUE" | "True" => Some("true".into()),
                "0" | "f" | "F" | "false" | "FALSE" | "False" => Some("false".into()),
                _ => {
                    return Err(format!(
                        "invalid boolean value {value:?} for -{name}: parse error"
                    ));
                }
            },
            "int" => Some(
                go_int(&value)
                    .map_err(|message| {
                        format!("invalid value {value:?} for flag -{name}: {message}")
                    })?
                    .to_string(),
            ),
            _ => None,
        };
        let invalid = match key {
            "zap-encoder" if !matches!(lower.as_str(), "json" | "console") => Some("encoder value"),
            "zap-log-level"
                if !matches!(lower.as_str(), "debug" | "info" | "error" | "panic")
                    && !value.parse::<i64>().is_ok_and(|level| level > 0) =>
            {
                Some("log level")
            }
            "zap-stacktrace-level"
                if !matches!(lower.as_str(), "info" | "warn" | "error" | "panic") =>
            {
                Some("stacktrace level")
            }
            "zap-time-encoding"
                if !matches!(
                    lower.as_str(),
                    "epoch" | "millis" | "nanos" | "iso8601" | "rfc3339" | "rfc3339nano"
                ) =>
            {
                Some("time-encoding value")
            }
            _ => None,
        };
        if let Some(invalid) = invalid {
            return Err(format!(
                "invalid value {value:?} for flag -{name}: invalid {invalid} \"{value}\""
            ));
        }
        values.insert(key, parsed.unwrap_or(value));
    }
    Ok(Some(Options { values }))
}

fn go_int(value: &str) -> Result<i64, &'static str> {
    let unsigned = value.strip_prefix(['+', '-']).unwrap_or(value);
    let (radix, digits) = if let Some(digits) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        (16, digits.strip_prefix('_').unwrap_or(digits))
    } else if let Some(digits) = unsigned
        .strip_prefix("0b")
        .or_else(|| unsigned.strip_prefix("0B"))
    {
        (2, digits.strip_prefix('_').unwrap_or(digits))
    } else if let Some(digits) = unsigned
        .strip_prefix("0o")
        .or_else(|| unsigned.strip_prefix("0O"))
    {
        (8, digits.strip_prefix('_').unwrap_or(digits))
    } else if unsigned.starts_with('0') {
        (8, unsigned)
    } else {
        (10, unsigned)
    };
    if digits
        .split('_')
        .any(|part| part.is_empty() || !part.chars().all(|c| c.is_digit(radix)))
    {
        return Err("parse error");
    }
    let sign = if value.starts_with('-') { "-" } else { "" };
    i64::from_str_radix(&format!("{sign}{}", digits.replace('_', "")), radix)
        .map_err(|_| "value out of range")
}

pub fn usage() {
    eprintln!(
        "Usage of {}:",
        env::args().next().unwrap_or_else(|| "manager".into())
    );
    for (name, kind, description, default) in FLAGS {
        let kind_label = if kind.is_empty() {
            String::new()
        } else {
            format!(" {kind}")
        };
        let default_label = match default {
            "" | "false" => String::new(),
            _ if kind == "string" => format!(" (default {default:?})"),
            _ => format!(" (default {default})"),
        };
        eprintln!("  -{name}{kind_label}\n    \t{description}{default_label}");
    }
}
