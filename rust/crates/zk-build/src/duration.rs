use std::fmt::{self, Write as _};

const MAX_MAGNITUDE: u64 = 1 << 63;
pub(crate) const HOUR: u64 = 3_600_000_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DurationError<'a> {
    Invalid,
    MissingUnit,
    UnknownUnit(&'a str),
}

impl fmt::Display for DurationError<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid => out.write_str("invalid duration"),
            Self::MissingUnit => out.write_str("missing unit in duration"),
            Self::UnknownUnit(unit) => write!(out, "unknown unit {} in duration", TimeQuoted(unit)),
        }
    }
}

pub(crate) fn parse_duration(input: &str) -> Result<i64, DurationError<'_>> {
    let negative = input.starts_with('-');
    let mut rest = input.strip_prefix(['+', '-']).unwrap_or(input);
    if rest == "0" {
        return Ok(0);
    }
    if rest.is_empty() {
        return Err(DurationError::Invalid);
    }

    let mut total = 0_u64;
    while !rest.is_empty() {
        let (whole, suffix) = take_digits(rest);
        let (fraction, suffix) = suffix
            .strip_prefix('.')
            .map(take_digits)
            .unwrap_or(("", suffix));
        if whole.is_empty() && fraction.is_empty() {
            return Err(DurationError::Invalid);
        }
        let whole = if whole.is_empty() {
            0
        } else {
            whole.parse::<u64>().map_err(|_| DurationError::Invalid)?
        };
        if whole > MAX_MAGNITUDE {
            return Err(DurationError::Invalid);
        }
        let end = suffix
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(suffix.len());
        let (unit, next) = suffix.split_at(end);
        let nanos = match unit {
            "" => return Err(DurationError::MissingUnit),
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => HOUR,
            _ => return Err(DurationError::UnknownUnit(unit)),
        };

        let segment = whole
            .checked_mul(nanos)
            .and_then(|value| value.checked_add(fraction_nanos(fraction, nanos)))
            .filter(|&value| value <= MAX_MAGNITUDE)
            .ok_or(DurationError::Invalid)?;
        // Go accumulates unsigned nanoseconds and then checks the signed limit.
        total = total.wrapping_add(segment);
        if total > MAX_MAGNITUDE {
            return Err(DurationError::Invalid);
        }
        rest = next;
    }
    if negative {
        Ok((total as i64).wrapping_neg())
    } else {
        i64::try_from(total).map_err(|_| DurationError::Invalid)
    }
}

fn take_digits(input: &str) -> (&str, &str) {
    input.split_at(
        input
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(input.len()),
    )
}

fn fraction_nanos(fraction: &str, unit: u64) -> u64 {
    let mut digits = 0_u64;
    let mut scale = 1.0;
    for byte in fraction.bytes() {
        if digits > (MAX_MAGNITUDE - 1) / 10 {
            break;
        }
        let next = digits * 10 + u64::from(byte - b'0');
        if next > MAX_MAGNITUDE {
            break;
        }
        digits = next;
        scale *= 10.0;
    }
    (digits as f64 * (unit as f64 / scale)) as u64
}

/// The Go `time` package quotes error inputs byte by byte.
pub(crate) struct TimeQuoted<'a>(pub &'a str);

impl fmt::Display for TimeQuoted<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_char('"')?;
        for byte in self.0.bytes() {
            match byte {
                b'"' | b'\\' => write!(out, "\\{}", char::from(byte))?,
                0x20..=0x7f => out.write_char(char::from(byte))?,
                _ => write!(out, "\\x{byte:02x}")?,
            }
        }
        out.write_char('"')
    }
}
