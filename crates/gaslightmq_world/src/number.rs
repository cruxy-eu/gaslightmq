//! Numbers as Kafka reads them from text and writes them as text.
//!
//! Kafka reads a number with `Integer.parseInt`, `Long.parseLong` and `Double.parseDouble` of Java, and writes one
//! with `Double.toString`. Their rules are not those of Rust: Java reads the digits of every script, `1d` and
//! `0x1p-1`, and it reads no `inf`.

/// The zero of every script whose ten digits Java reads, as `Character.digit` knows them: the decimal digits of
/// Unicode that fit one unit of UTF-16. The other nine digits of a script follow its zero.
const ZEROS: [char; 37] = [
    '0', '\u{660}', '\u{6f0}', '\u{7c0}', '\u{966}', '\u{9e6}', '\u{a66}', '\u{ae6}', '\u{b66}', '\u{be6}', '\u{c66}',
    '\u{ce6}', '\u{d66}', '\u{de6}', '\u{e50}', '\u{ed0}', '\u{f20}', '\u{1040}', '\u{1090}', '\u{17e0}', '\u{1810}',
    '\u{1946}', '\u{19d0}', '\u{1a80}', '\u{1a90}', '\u{1b50}', '\u{1bb0}', '\u{1c40}', '\u{1c50}', '\u{a620}',
    '\u{a8d0}', '\u{a900}', '\u{a9d0}', '\u{a9f0}', '\u{aa50}', '\u{abf0}', '\u{ff10}',
];

/// How many digits a script has, and what a digit is worth more than the one behind it.
const TEN: u32 = 10;

/// The base of a number that Java reads behind `0x`, and how many bits one of its digits holds.
const SIXTEEN: u32 = 16;
const BITS_OF_A_HEXADECIMAL_DIGIT: u32 = 4;

/// How many bits of a number with a fraction hold its digits, the leading one among them.
const PRECISION: i64 = f64::MANTISSA_DIGITS as i64;

/// The power of two of the smallest number that keeps all of those bits, and of the largest number.
const SMALLEST_FULL_POWER: i64 = f64::MIN_EXP as i64 - 1;
const LARGEST_POWER: i64 = f64::MAX_EXP as i64 - 1;

/// From here on down, and from here on up, Java writes a number with an exponent.
const SMALLEST_PLAIN: f64 = 1e-3;
const FIRST_LARGE: f64 = 1e7;

/// What a digit is worth, in any script that Java reads.
fn digit(character: char) -> Option<u32> {
    ZEROS.iter().find_map(|zero| {
        let worth = u32::from(character).checked_sub(u32::from(*zero))?;
        (worth < TEN).then_some(worth)
    })
}

/// The text without what Java's `String.trim` takes off its ends: every character up to the space.
pub(crate) fn trimmed(text: &str) -> &str {
    text.trim_matches(|character| character <= ' ')
}

/// The number that Java's `Long.parseLong` reads from a text without white space around it: a sign or none, and
/// then digits of any script, as `١٢` is 12.
pub(crate) fn long_of(text: &str) -> Option<i64> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    if digits.is_empty() {
        return None;
    }
    // Counted below zero, as Java counts, so that the smallest number is read too.
    let mut number: i64 = 0;
    for character in digits.chars() {
        let worth = i64::from(digit(character)?);
        number = number.checked_mul(i64::from(TEN))?.checked_sub(worth)?;
    }
    if negative { Some(number) } else { number.checked_neg() }
}

/// The whole number that Kafka reads from `text` where it reads one with `Integer.parseInt` of Java, as it reads
/// the ID of a broker: a sign or none, and then digits of any script, as `١٢` is 12. `None` for every other text,
/// white space around a number among them.
///
/// ```
/// assert_eq!(gaslightmq_world::int_of("+12"), Some(12));
/// assert_eq!(gaslightmq_world::int_of("١٢"), Some(12));
/// assert_eq!(gaslightmq_world::int_of(" 12"), None);
/// assert_eq!(gaslightmq_world::int_of("2147483648"), None);
/// ```
pub fn int_of(text: &str) -> Option<i32> {
    long_of(text).and_then(|number| i32::try_from(number).ok())
}

/// The number that Java's `Double.parseDouble` reads from a text without white space around it.
///
/// It reads `NaN` and `Infinity` in this case alone, a number with `d` or `f` behind it, and a number in base 16
/// with an exponent of two, as `0x1p-1`.
pub(crate) fn double_of(text: &str) -> Option<f64> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let magnitude = match unsigned {
        "NaN" => f64::NAN,
        "Infinity" => f64::INFINITY,
        _ => {
            let digits = unsigned.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(unsigned);
            match digits.strip_prefix("0x").or_else(|| digits.strip_prefix("0X")) {
                Some(hexadecimal) => hexadecimal_double_of(hexadecimal)?,
                None => decimal_double_of(digits)?,
            }
        }
    };
    Some(if negative { -magnitude } else { magnitude })
}

/// The number that Java reads from digits of base 10: digits, a point among them or none, and an exponent or none.
fn decimal_double_of(text: &str) -> Option<f64> {
    let decimal = text
        .bytes()
        .all(|byte| byte.is_ascii_digit() || matches!(byte, b'.' | b'e' | b'E' | b'+' | b'-'));
    let starts = text.starts_with(|first: char| first.is_ascii_digit() || first == '.');
    if decimal && starts { text.parse().ok() } else { None }
}

/// The number that Java reads from the digits of base 16 behind `0x`: digits, a point among them or none, and
/// `p` with the power of two that the digits are multiplied by. It is the number nearest to what the text says,
/// however many digits the text has, and an exponent that no number has makes it endless or nothing.
fn hexadecimal_double_of(text: &str) -> Option<f64> {
    let (digits, exponent) = text.split_once(['p', 'P'])?;
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let (shrinks, exponent) = match exponent.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, exponent.strip_prefix('+').unwrap_or(exponent)),
    };
    if exponent.is_empty() || !exponent.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let exponent: i64 = exponent.parse().unwrap_or(i64::MAX);
    // The digits as one whole number, times two to the `power`. `beyond` says whether the digits that the whole
    // number has no room for hold anything.
    let mut significand: u64 = 0;
    let mut beyond = false;
    let mut power: i64 = 0;
    let behind_the_point = whole.chars().map(|_| false).chain(fraction.chars().map(|_| true));
    for (character, behind_the_point) in whole.chars().chain(fraction.chars()).zip(behind_the_point) {
        let worth = u64::from(character.to_digit(SIXTEEN)?);
        let room = significand.leading_zeros() >= BITS_OF_A_HEXADECIMAL_DIGIT;
        if room {
            significand = significand << BITS_OF_A_HEXADECIMAL_DIGIT | worth;
        } else {
            beyond |= worth != 0;
        }
        if room && behind_the_point {
            power -= i64::from(BITS_OF_A_HEXADECIMAL_DIGIT);
        }
        if !room && !behind_the_point {
            power += i64::from(BITS_OF_A_HEXADECIMAL_DIGIT);
        }
    }
    let power = if shrinks {
        power.saturating_sub(exponent)
    } else {
        power.saturating_add(exponent)
    };
    Some(nearest_double(significand, beyond, power))
}

/// The number with a fraction that is nearest to `significand` times two to the `power`, and the even one of two
/// that are as near. `beyond` says that the number is a little more than that.
fn nearest_double(significand: u64, beyond: bool, power: i64) -> f64 {
    if significand == 0 {
        return 0.0;
    }
    let leading = significand.leading_zeros();
    let aligned = significand << leading;
    // The number is `aligned`, read as a number from 1 up to 2, times two to this power.
    let power = power
        .saturating_sub(i64::from(leading))
        .saturating_add(i64::from(u64::BITS - 1));
    if power > LARGEST_POWER {
        return f64::INFINITY;
    }
    // A number below the smallest one with all of its bits keeps fewer of them, and the field of its power is 0.
    let (field, kept) = if power >= SMALLEST_FULL_POWER {
        (power - SMALLEST_FULL_POWER, PRECISION)
    } else {
        (0, PRECISION.saturating_sub(SMALLEST_FULL_POWER.saturating_sub(power)))
    };
    let dropped = i64::from(u64::BITS).saturating_sub(kept);
    let (bits, rest, half) = match u32::try_from(dropped) {
        Ok(dropped) if dropped < u64::BITS => (aligned >> dropped, aligned & ((1 << dropped) - 1), 1 << (dropped - 1)),
        Ok(dropped) if dropped == u64::BITS => (0, aligned, 1 << (u64::BITS - 1)),
        // Less than half of the smallest number.
        _ => return 0.0,
    };
    let up = rest > half || (rest == half && (beyond || bits & 1 == 1));
    let field = u64::try_from(field).unwrap_or(0);
    // The leading bit of a number with all of its bits counts the field up by one, and so does a round up to the
    // next power of two.
    f64::from_bits((field << (f64::MANTISSA_DIGITS - 1)) + bits + u64::from(up))
}

/// A number with a fraction as Java's `Double.toString` writes it, which is how Kafka shows one: `1.0`, `0.5`,
/// `1.0E-4`.
pub(crate) fn double_text(number: f64) -> String {
    if number.is_nan() {
        return "NaN".to_owned();
    }
    let sign = if number.is_sign_negative() { "-" } else { "" };
    let magnitude = number.abs();
    if magnitude.is_infinite() {
        return format!("{sign}Infinity");
    }
    let with_fraction = |digits: &str| {
        if digits.contains('.') {
            digits.to_owned()
        } else {
            format!("{digits}.0")
        }
    };
    if magnitude == 0.0 || (SMALLEST_PLAIN..FIRST_LARGE).contains(&magnitude) {
        return format!("{sign}{}", with_fraction(&magnitude.to_string()));
    }
    let shortest = format!("{magnitude:e}");
    // Java writes two digits where one would do: the two that are nearest to the number, when they read as the
    // number. They differ from the one digit for the smallest numbers alone, as `4.9E-324`.
    let two_digits = format!("{magnitude:.1e}");
    let written = if !shortest.contains('.') && two_digits.parse() == Ok(magnitude) {
        two_digits
    } else {
        shortest
    };
    let (digits, exponent) = written.split_once('e').unwrap_or((&written, "0"));
    format!("{sign}{}E{exponent}", with_fraction(digits))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_whole_number_reads_as_java_reads_it() {
        assert_eq!(long_of("007"), Some(7));
        assert_eq!(long_of("+60000"), Some(60_000));
        assert_eq!(long_of("-0"), Some(0));
        assert_eq!(long_of("9223372036854775807"), Some(i64::MAX));
        assert_eq!(long_of("-9223372036854775808"), Some(i64::MIN));
        assert_eq!(int_of("2147483647"), Some(i32::MAX));
        assert_eq!(int_of("-2147483648"), Some(i32::MIN));
    }

    #[test]
    fn a_whole_number_reads_in_the_digits_of_every_script_of_one_unit() {
        // Arabic-Indic, Devanagari and full-width digits, and digits of two scripts in one number.
        assert_eq!(long_of("١٢٣"), Some(123));
        assert_eq!(int_of("-४२"), Some(-42));
        assert_eq!(int_of("１０"), Some(10));
        assert_eq!(int_of("1٢३"), Some(123));
        // The mathematical digits take two units of UTF-16, and Java reads no digit from half of one.
        assert_eq!(int_of("𝟏𝟐"), None);
        // A number that is no decimal digit: the Roman numeral two, and the superscript two.
        assert_eq!(int_of("Ⅱ"), None);
        assert_eq!(int_of("²"), None);
    }

    #[test]
    fn a_text_that_java_reads_no_whole_number_from_is_none() {
        for text in [
            "", "+", "-", "+-1", "--1", "1.0", "1e3", "0x10", "1_000", " 1", "1 ", "1d", "1L",
        ] {
            assert_eq!(long_of(text), None, "{text:?}");
        }
        assert_eq!(long_of("9223372036854775808"), None);
        assert_eq!(long_of("-9223372036854775809"), None);
        assert_eq!(int_of("2147483648"), None);
        assert_eq!(int_of("-2147483649"), None);
    }

    #[test]
    fn a_number_with_a_fraction_reads_as_java_reads_it() {
        let read = [
            ("1", 1.0),
            ("1.", 1.0),
            (".5", 0.5),
            ("+0.25", 0.25),
            ("-0.25", -0.25),
            ("1e-4", 1e-4),
            ("1.E2", 100.0),
            ("1d", 1.0),
            ("1D", 1.0),
            (".25f", 0.25),
            ("1e2F", 100.0),
            ("1e999", f64::INFINITY),
            ("1e-999", 0.0),
            ("Infinity", f64::INFINITY),
            ("-Infinity", f64::NEG_INFINITY),
        ];
        for (text, number) in read {
            assert_eq!(double_of(text), Some(number), "{text:?}");
        }
        assert!(double_of("NaN").is_some_and(f64::is_nan));
        assert!(double_of("-NaN").is_some_and(f64::is_nan));
    }

    #[test]
    fn a_number_in_base_16_reads_as_the_nearest_number() {
        let read = [
            ("0x1p-1", 0.5),
            ("0X1P-1", 0.5),
            ("0x.8p0", 0.5),
            ("0x8.p-4", 0.5),
            ("0x1.8p1", 3.0),
            ("0x1p+1d", 2.0),
            ("0x00ffp0f", 255.0),
            ("0x0p99999999999999999999", 0.0),
            ("0x1p99999999999999999999", f64::INFINITY),
            ("0x1p-99999999999999999999", 0.0),
            ("0x1p1024", f64::INFINITY),
            ("0x1.fffffffffffffp1023", f64::MAX),
            // Half way between the largest number and the next power of two: up, to the even one.
            ("0x1.fffffffffffff8p1023", f64::INFINITY),
            ("0x1.fffffffffffff7p1023", f64::MAX),
            ("0x1p-1022", f64::MIN_POSITIVE),
            ("0x1p-1074", f64::from_bits(1)),
            // Half of the smallest number is nothing, and a little more is the smallest number.
            ("0x1p-1075", 0.0),
            ("0x1.0000000000000000001p-1075", f64::from_bits(1)),
            ("0x1.8p-1074", f64::from_bits(2)),
            // Half way between two numbers: to the even one, and up with anything behind it.
            ("0x1.00000000000008p0", 1.0),
            ("0x1.000000000000080000000001p0", 1.0 + f64::EPSILON),
            ("0x1.00000000000018p0", 1.0 + 2.0 * f64::EPSILON),
            ("0x10000000000000000000p-76", 1.0),
        ];
        for (text, number) in read {
            assert_eq!(double_of(text), Some(number), "{text:?}");
        }
    }

    #[test]
    fn a_text_that_java_reads_no_number_with_a_fraction_from_is_none() {
        for text in [
            "",
            ".",
            "nan",
            "NAN",
            "inf",
            "+inf",
            "infinity",
            "INFINITY",
            "Infinityd",
            "NaNf",
            "1_0",
            "1dd",
            "d",
            "e5",
            ".e5",
            "1e",
            "1e+",
            "1.2.3",
            "--1",
            "+-1",
            "1 ",
            "١",
            "0x10",
            "0x",
            "0xp1",
            "0x.p1",
            "0x1p",
            "0x1p1.5",
            "0x1.2.3p1",
            "0xgp1",
            "0x1p١",
        ] {
            assert_eq!(double_of(text), None, "{text:?}");
        }
    }

    #[test]
    fn a_number_with_a_fraction_is_written_as_java_writes_it() {
        let written = [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (0.5, "0.5"),
            (0.001, "0.001"),
            (0.000_999, "9.99E-4"),
            (1e-4, "1.0E-4"),
            (9_999_999.0, "9999999.0"),
            (1e7, "1.0E7"),
            (1.5e10, "1.5E10"),
            (-1e9, "-1.0E9"),
            (1e23, "1.0E23"),
            (f64::MAX, "1.7976931348623157E308"),
            (f64::MIN_POSITIVE, "2.2250738585072014E-308"),
            (f64::from_bits(1), "4.9E-324"),
            (f64::from_bits(2), "9.9E-324"),
            (f64::from_bits(4), "2.0E-323"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
            (f64::NAN, "NaN"),
        ];
        for (number, text) in written {
            assert_eq!(double_text(number), text);
        }
    }
}
