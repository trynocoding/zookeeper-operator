use std::{fmt, str::FromStr};

use num_bigint::BigUint;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_json::value::RawValue;

const DECIMAL_SUFFIXES: [&str; 10] = ["n", "u", "m", "", "k", "M", "G", "T", "P", "E"];
const BINARY_SUFFIXES: [&str; 7] = ["", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei"];

/// A Kubernetes resource quantity in the form emitted by Go apimachinery v0.34.1.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quantity {
    wire: String,
    value: i64,
}

impl Quantity {
    pub fn as_str(&self) -> &str {
        &self.wire
    }

    /// Returns the whole-unit value used by Go's resource.Quantity.Value.
    pub fn value(&self) -> i64 {
        self.value
    }

    /// Whether two serialized quantities represent the same exact amount.
    pub fn same_amount(&self, other: &Self) -> bool {
        self.wire == other.wire || canonical_amount(&self.wire) == canonical_amount(&other.wire)
    }
}

impl Default for Quantity {
    fn default() -> Self {
        Self {
            wire: "0".into(),
            value: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuantityError;

impl fmt::Display for QuantityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid Kubernetes quantity")
    }
}

impl std::error::Error for QuantityError {}

#[derive(Clone, Copy)]
enum Format {
    DecimalSi(i32),
    DecimalExponent(i32),
    BinarySi(u32),
}

impl Format {
    fn parse(suffix: &str) -> Result<Self, QuantityError> {
        if let Some(index) = DECIMAL_SUFFIXES.iter().position(|&unit| unit == suffix) {
            return Ok(Self::DecimalSi((index as i32 - 3) * 3));
        }
        if let Some(index) = BINARY_SUFFIXES.iter().position(|&unit| unit == suffix) {
            return Ok(Self::BinarySi(index as u32 * 10));
        }
        let exponent = suffix
            .strip_prefix(['e', 'E'])
            .ok_or(QuantityError)?
            .parse::<i64>()
            .map_err(|_| QuantityError)?;
        // apimachinery parses a 64-bit exponent and stores it in its 32-bit Scale.
        Ok(Self::DecimalExponent(exponent as i32))
    }
}

impl FromStr for Quantity {
    type Err = QuantityError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        if input.is_empty() {
            return Err(QuantityError);
        }
        let negative = input.starts_with('-');
        let unsigned = input.strip_prefix(['-', '+']).unwrap_or(input);
        let (whole, rest) = take_digits(unsigned);
        let (fraction, suffix) = rest
            .strip_prefix('.')
            .map(take_digits)
            .unwrap_or(("", rest));
        let format = Format::parse(suffix)?;
        let significant = whole.trim_start_matches('0');
        // The Go scanner inserts a zero numerator before computing its fast-path precision.
        let significant = if significant.is_empty() {
            "0"
        } else {
            significant
        };
        let digits = format!("{significant}{fraction}");
        let mut coefficient = digits.parse::<BigUint>().map_err(|_| QuantityError)?;
        if coefficient == BigUint::ZERO {
            return Ok(Self::default());
        }

        let fraction_len: i64 = fraction.len().try_into().map_err(|_| QuantityError)?;
        let sign = if negative { "-" } else { "" };
        let (scale, exponent_notation, fast) = match format {
            Format::DecimalSi(exponent) | Format::DecimalExponent(exponent) => {
                let scale = i64::from(exponent) - fraction_len;
                let fast = digits.len() <= 18 && scale >= -9;
                // Go caches the original spelling for this fast path, including + and E.
                if fast && scale % 3 == 0 && !digits.ends_with("000") && !digits.starts_with('0') {
                    return Ok(Self {
                        wire: input.into(),
                        value: int64_value(low_i64(&coefficient, negative), scale),
                    });
                }
                (scale, matches!(format, Format::DecimalExponent(_)), fast)
            }
            Format::BinarySi(exponent) => {
                let precision = 14_i64 - i64::from(exponent * 3 / 10);
                let fast = fraction.is_empty() && significant.len() as i64 <= precision;
                let cached = fast && &coefficient % 8_u32 != BigUint::ZERO;
                coefficient <<= exponent;
                if cached {
                    return Ok(Self {
                        wire: input.into(),
                        value: low_i64(&coefficient, negative),
                    });
                }
                return Ok(binary_quantity(coefficient, -fraction_len, sign, fast));
            }
        };
        let (coefficient, scale) = round_to_nanos(coefficient, scale);
        let value = if fast {
            int64_value(low_i64(&coefficient, negative), scale)
        } else {
            decimal_value(&coefficient, scale, negative)
        };
        Ok(Self {
            wire: decimal_wire(&coefficient, scale, exponent_notation, sign),
            value,
        })
    }
}

fn take_digits(text: &str) -> (&str, &str) {
    let end = text
        .as_bytes()
        .iter()
        .position(|byte| !byte.is_ascii_digit())
        .unwrap_or(text.len());
    text.split_at(end)
}

fn canonical_amount(wire: &str) -> (bool, String, i64) {
    let negative = wire.starts_with('-');
    let (whole, rest) = take_digits(wire.strip_prefix(['-', '+']).unwrap_or(wire));
    let (fraction, suffix) = rest
        .strip_prefix('.')
        .map(take_digits)
        .unwrap_or(("", rest));
    let mut digits = format!("{whole}{fraction}");
    let mut scale = -(fraction.len() as i64);
    match Format::parse(suffix).expect("quantity has a validated suffix") {
        Format::DecimalSi(exponent) | Format::DecimalExponent(exponent) => {
            scale += i64::from(exponent);
        }
        Format::BinarySi(exponent) => {
            let value = digits.parse::<BigUint>().expect("quantity contains digits") << exponent;
            digits = value.to_str_radix(10);
        }
    }
    let significant = digits.trim_start_matches('0');
    let trimmed = significant.trim_end_matches('0');
    if trimmed.is_empty() {
        return (false, "0".into(), 0);
    }
    (
        negative,
        trimmed.into(),
        scale + (significant.len() - trimmed.len()) as i64,
    )
}

fn round_to_nanos(coefficient: BigUint, scale: i64) -> (BigUint, i64) {
    if scale >= -9 {
        return (coefficient, scale);
    }
    let discarded = -9 - scale;
    if discarded >= coefficient.to_str_radix(10).len() as i64 {
        return (BigUint::from(1_u32), -9);
    }
    let divisor = BigUint::from(10_u32).pow(discarded as u32);
    let mut rounded = &coefficient / &divisor;
    if coefficient % divisor != BigUint::ZERO {
        rounded += 1_u32;
    }
    (rounded, -9)
}

fn low_i64(value: &BigUint, negative: bool) -> i64 {
    let magnitude = value.iter_u64_digits().next().unwrap_or(0) as i64;
    if negative {
        magnitude.wrapping_neg()
    } else {
        magnitude
    }
}

fn int64_value(value: i64, scale: i64) -> i64 {
    if scale < 0 {
        let divisor = 10_i64.pow((-scale) as u32);
        return value / divisor
            + if value % divisor == 0 {
                0
            } else {
                value.signum()
            };
    }
    let scaled = 10_i64
        .checked_pow(scale as u32)
        .and_then(|factor| value.checked_mul(factor));
    // apimachinery returns the wrapped product for its specialized scale cases.
    scaled.unwrap_or_else(|| match scale {
        1 | 2 | 3 | 6 | 9 => value.wrapping_mul(10_i64.pow(scale as u32)),
        _ => 0,
    })
}

fn decimal_value(coefficient: &BigUint, scale: i64, negative: bool) -> i64 {
    const NANOS: i64 = 1_000_000_000;
    let nanos_exponent = (scale + 9) as u32;
    if negative {
        // The Go decimal path converts negative unscaled nanos to int64 first.
        let nanos = low_i64(coefficient, true).wrapping_mul(10_i64.wrapping_pow(nanos_exponent));
        return nanos / NANOS + i64::from(nanos % NANOS != 0);
    }
    if scale >= 0 {
        return low_i64(coefficient, false).wrapping_mul(10_i64.wrapping_pow(scale as u32));
    }
    let divisor = 10_u32.pow((-scale) as u32);
    let rounded = low_i64(&(coefficient / divisor), false);
    rounded.wrapping_add(i64::from(coefficient % divisor != BigUint::ZERO))
}

fn binary_quantity(coefficient: BigUint, scale: i64, sign: &str, fast: bool) -> Quantity {
    let (mut coefficient, scale) = round_to_nanos(coefficient, scale);
    let divisor = BigUint::from(10_u32).pow((-scale) as u32);
    let cap = BigUint::from(i64::MAX as u64);
    let limit = &cap * &divisor;
    let negative = !sign.is_empty();
    let value = if coefficient > limit {
        coefficient = limit;
        low_i64(&cap, negative)
    } else if fast {
        low_i64(&coefficient, negative)
    } else {
        decimal_value(&coefficient, scale, negative)
    };
    if coefficient < &divisor * 1024_u32 || &coefficient % &divisor != BigUint::ZERO {
        return Quantity {
            wire: decimal_wire(&coefficient, scale, false, sign),
            value,
        };
    }
    let mut whole = coefficient / divisor;
    let mut unit = 0;
    while &whole % 1024_u32 == BigUint::ZERO {
        whole /= 1024_u32;
        unit += 1;
    }
    Quantity {
        wire: format!("{sign}{whole}{}", BINARY_SUFFIXES[unit]),
        value,
    }
}

fn decimal_wire(coefficient: &BigUint, scale: i64, exponent_notation: bool, sign: &str) -> String {
    let digits = coefficient.to_str_radix(10);
    let significant = digits.trim_end_matches('0');
    let exponent = scale + (digits.len() - significant.len()) as i64;
    let extra_zeros = exponent.rem_euclid(3);
    let exponent = exponent - extra_zeros;
    let mantissa = format!("{sign}{significant}{}", "0".repeat(extra_zeros as usize));
    if exponent_notation && exponent != 0 {
        return format!("{mantissa}e{exponent}");
    }
    let suffix = usize::try_from(exponent / 3 + 3)
        .ok()
        .and_then(|index| DECIMAL_SUFFIXES.get(index))
        .copied()
        .unwrap_or_default();
    format!("{mantissa}{suffix}")
}

impl Serialize for Quantity {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.wire)
    }
}

impl<'de> Deserialize<'de> for Quantity {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Keep the JSON number token intact. A float would round its significand.
        let value = Box::<RawValue>::deserialize(deserializer)?;
        let value = value.get();
        if value == "null" {
            return Ok(Self::default());
        }
        let value = value
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(value);
        value.trim().parse().map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::Quantity;

    #[test]
    fn whole_units_match_apimachinery_fast_and_decimal_paths() {
        // Pinned apimachinery v0.34.1 Quantity.Value results. JVM heap
        // clamping would hide several of these signed or overflow cases.
        for (input, expected) in [
            ("0", 0),
            ("1.5Gi", 1_610_612_736),
            ("1073741823.1", 1_073_741_824),
            ("-5m", -1),
            ("-0.0000000001", 1),
            ("999999999999999999G", -6_930_898_828_444_486_144),
            ("999999999999999999E", 0),
            ("18446744074783293440", 1_073_741_824),
        ] {
            assert_eq!(
                input.parse::<Quantity>().unwrap().value(),
                expected,
                "{input}"
            );
        }
    }
}
