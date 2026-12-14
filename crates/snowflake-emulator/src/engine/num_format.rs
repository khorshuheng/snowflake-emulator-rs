//! The numeric subset of Snowflake's SQL format models, for `TO_NUMBER` and the
//! fixed-position `TO_CHAR`/`TO_VARCHAR` pictures.
//!
//! The full format-model language is large (hexadecimal `X`, exponent `EE…`,
//! roman `RN`, currency `C`/`L`, `%`, exact `FX` mode, quoted literals, the
//! `TM9(n,g)` parameters). This module implements the elements that actually
//! appear in numeric conversion code — `9`, `0`, `.`, `,`, `D`, `G`, `$`, `S`,
//! `MI`, the `FM` modifier and the text-minimal `TM`/`TM9`/`TME` — and rejects
//! everything else by name, so an unsupported mask is a clear error rather than
//! a silently different number.
//!
//! `TO_NUMBER` parsing follows Snowflake's default *lax* mode: spaces are
//! padding (so they are stripped), digit-group separators are optional, `MI`
//! also matches `+`, and a `0` element still requires a digit in that position.
//! The output side keeps the layout of every element because fill mode is
//! positional: blank `9` positions and unused group separators are spaces in
//! fill mode and disappear under `FM`, while `0` positions and trailing zeros
//! up to a fractional `0` element are always printed.

use std::borrow::Cow;

use crate::error::EmulatorError;

/// A parsed numeric mask, encoded compactly so it can travel to the UDF as a
/// scalar string argument (the rewrite decides the mask, the UDF applies it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NumberMask {
    /// `,` present: group separators are optional in the input (lax mode).
    pub group: bool,
    /// `$` present before the digits: a currency symbol may appear there.
    pub currency: bool,
    /// `S`/`MI` appears after the last digit, so a trailing sign is accepted.
    pub trailing_sign: bool,
    /// `TM9`: text-minimal, a plain number with no fixed digit positions.
    pub tm9: bool,
    /// Number of `0` elements in the integer part: that many digits are required.
    pub integer_zeros: u8,
    /// Number of `0` elements in the fraction part.
    pub fraction_zeros: u8,
    /// Digits between group separators, *right to left* (`999,999` -> `[3, 3]`).
    pub group_sizes: Vec<u8>,
}

impl NumberMask {
    pub(crate) fn encode(&self) -> String {
        let mut flags = String::new();
        if self.group {
            flags.push('g');
        }
        if self.currency {
            flags.push('c');
        }
        if self.trailing_sign {
            flags.push('t');
        }
        if self.tm9 {
            flags.push('m');
        }
        let sizes = self
            .group_sizes
            .iter()
            .map(u8::to_string)
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{flags}|{}|{}|{sizes}",
            self.integer_zeros, self.fraction_zeros
        )
    }

    pub(crate) fn decode(encoded: &str) -> Option<Self> {
        let mut parts = encoded.split('|');
        let flags = parts.next()?;
        let integer_zeros = parts.next()?.parse().ok()?;
        let fraction_zeros = parts.next()?.parse().ok()?;
        let sizes = parts.next()?;
        if parts.next().is_some() {
            return None;
        }
        let group_sizes = sizes
            .split(',')
            .filter(|size| !size.is_empty())
            .map(|size| size.parse().ok())
            .collect::<Option<Vec<u8>>>()?;
        Some(Self {
            group: flags.contains('g'),
            currency: flags.contains('c'),
            trailing_sign: flags.contains('t'),
            tm9: flags.contains('m'),
            integer_zeros,
            fraction_zeros,
            group_sizes,
        })
    }
}

fn unsupported(mask: &str, element: &str) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "TO_NUMBER format model '{mask}': element '{element}' is not supported \
         (supported: 9, 0, ., ,, D, G, $, S, MI, FM, TM9)"
    ))
}

/// Parse and validate a numeric mask.
pub(crate) fn parse_mask(mask: &str) -> Result<NumberMask, EmulatorError> {
    let characters: Vec<char> = mask.chars().collect();
    let mut parsed = NumberMask {
        group: false,
        currency: false,
        trailing_sign: false,
        tm9: false,
        integer_zeros: 0,
        fraction_zeros: 0,
        group_sizes: Vec::new(),
    };
    let mut seen_digit = false;
    let mut after_decimal = false;
    let mut decimal_seen = false;
    let mut currency_seen = false;
    let mut digit_positions: Vec<usize> = Vec::new();
    let mut sign_position: Option<usize> = None;
    let mut digits_since_separator: u8 = 0;
    let mut separators = 0usize;
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if character.is_ascii_alphabetic() {
            let start = index;
            while index < characters.len() && characters[index].is_ascii_alphabetic() {
                index += 1;
            }
            let run: String = characters[start..index].iter().collect();
            match run.to_ascii_uppercase().as_str() {
                "FM" => {}
                "TM" => {
                    // `TM9` splits into the letters `TM` and the digit `9`.
                    if characters.get(index) == Some(&'9') {
                        index += 1;
                        parsed.tm9 = true;
                    } else {
                        return Err(unsupported(mask, &run));
                    }
                }
                // `D`/`G` are the locale decimal and group separators. This
                // emulator has no locale setting, so they mean Snowflake's
                // default `.` and `,`.
                "D" => {
                    if decimal_seen {
                        return Err(unsupported(mask, &run));
                    }
                    decimal_seen = true;
                    after_decimal = true;
                }
                "G" => {
                    if !seen_digit || after_decimal || digits_since_separator == 0 {
                        return Err(unsupported(mask, &run));
                    }
                    parsed.group = true;
                    parsed.group_sizes.push(digits_since_separator);
                    digits_since_separator = 0;
                    separators += 1;
                }
                "S" | "MI" => {
                    if sign_position.is_some() {
                        return Err(unsupported(mask, &run));
                    }
                    sign_position = Some(start);
                }
                other => return Err(unsupported(mask, other)),
            }
            continue;
        }
        index += 1;
        match character {
            '9' | '0' => {
                seen_digit = true;
                digit_positions.push(index - 1);
                if !after_decimal {
                    digits_since_separator = digits_since_separator.saturating_add(1);
                }
                if character == '0' {
                    if after_decimal {
                        parsed.fraction_zeros = parsed.fraction_zeros.saturating_add(1);
                    } else {
                        parsed.integer_zeros = parsed.integer_zeros.saturating_add(1);
                    }
                }
            }
            '.' => {
                if decimal_seen {
                    return Err(unsupported(mask, "."));
                }
                decimal_seen = true;
                after_decimal = true;
            }
            ',' => {
                if !seen_digit || after_decimal || digits_since_separator == 0 {
                    // A group separator only makes sense between integer digits.
                    return Err(unsupported(mask, ","));
                }
                parsed.group = true;
                // Recorded left to right, then reversed for right-aligned checks.
                parsed.group_sizes.push(digits_since_separator);
                digits_since_separator = 0;
                separators += 1;
            }
            '$' => {
                // Snowflake prints the currency symbol before the digits; a `$`
                // after them would be a literal in the middle of the number.
                if currency_seen || seen_digit {
                    return Err(unsupported(mask, "$"));
                }
                currency_seen = true;
                parsed.currency = true;
            }
            other => return Err(unsupported(mask, &other.to_string())),
        }
    }
    if !seen_digit && !parsed.tm9 {
        return Err(EmulatorError::Unsupported(format!(
            "TO_NUMBER format model '{mask}' has no digit element"
        )));
    }
    if parsed.tm9 && seen_digit {
        return Err(EmulatorError::Unsupported(format!(
            "TO_NUMBER format model '{mask}' combines TM9 with fixed digit positions"
        )));
    }
    // A trailing separator has no digits after it.
    if separators > 0 && digits_since_separator == 0 {
        return Err(unsupported(mask, ","));
    }
    // The leftmost group (the digits before the first separator) is the last one
    // recorded; append it and reverse to right-to-left order.
    if separators > 0 {
        parsed.group_sizes.push(digits_since_separator);
        parsed.group_sizes.reverse();
    }
    if let Some(sign) = sign_position {
        let before = digit_positions.iter().any(|position| *position < sign);
        let after = digit_positions.iter().any(|position| *position > sign);
        // A sign placeholder is only valid at the start or the end.
        if before && after {
            return Err(EmulatorError::Unsupported(format!(
                "TO_NUMBER format model '{mask}': a sign element must be leading or trailing"
            )));
        }
        if let Some(last) = digit_positions.last() {
            parsed.trailing_sign = sign > *last;
        }
    }
    Ok(parsed)
}

/// Turn an input string into a plain numeric literal, or `None` when it does not
/// match the mask. `None` becomes an error for `TO_NUMBER` and NULL for
/// `TRY_TO_NUMBER`.
pub(crate) fn clean_input<'a>(mask: &NumberMask, text: &'a str) -> Option<Cow<'a, str>> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if !mask.currency && trimmed.contains('$') {
        return None;
    }
    if mask.currency
        && let Some(currency) = trimmed.find('$')
    {
        // The symbol belongs before the first digit, and never twice.
        let first_digit = trimmed.find(|character: char| character.is_ascii_digit())?;
        if currency > first_digit || trimmed[currency + 1..].contains('$') {
            return None;
        }
    }
    // No mask in the supported subset has an exponent element, so exponent
    // notation never matches a mask.
    if trimmed.contains(['e', 'E']) {
        return None;
    }
    // A leading sign is part of the literal (`parse_decimal` handles it), so it
    // is only taken apart when the mask puts the sign *after* the digits.
    let mut negative = false;
    let mut core = trimmed;
    if mask.trailing_sign {
        if let Some(rest) = core.strip_prefix('-') {
            negative = true;
            core = rest;
        } else if let Some(rest) = core.strip_prefix('+') {
            core = rest;
        }
        if let Some(rest) = core.strip_suffix('-') {
            negative = !negative;
            core = rest;
        } else if let Some(rest) = core.strip_suffix('+') {
            core = rest;
        }
    }
    // Group separators are optional, but where they appear their digit counts
    // must match the mask, and they never appear in the fraction.
    if core.contains(',') {
        if !mask.group {
            return None;
        }
        let (integer, fraction) = match core.split_once('.') {
            Some((integer, fraction)) => (integer, fraction),
            None => (core, ""),
        };
        if fraction.contains(',') || !group_matches(mask, integer) {
            return None;
        }
    }
    let needs_cleanup = core
        .chars()
        .any(|character| character.is_whitespace() || character == '$' || character == ',');
    let body: Cow<'a, str> = if needs_cleanup {
        Cow::Owned(
            core.chars()
                .filter(|character| {
                    !character.is_whitespace() && *character != '$' && *character != ','
                })
                .collect(),
        )
    } else {
        Cow::Borrowed(core)
    };
    if body.is_empty() || !body.chars().any(|character| character.is_ascii_digit()) {
        return None;
    }
    // A `0` element requires a digit in that position (lax mode keeps this rule).
    let (integer, fraction) = match body.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (body.as_ref(), ""),
    };
    let integers = integer.chars().filter(char::is_ascii_digit).count();
    let fractions = fraction.chars().filter(char::is_ascii_digit).count();
    if integers < usize::from(mask.integer_zeros) || fractions < usize::from(mask.fraction_zeros) {
        return None;
    }
    Some(if negative {
        Cow::Owned(format!("-{body}"))
    } else {
        body
    })
}

/// Whether the integer part's separators match the mask's group sizes. Compared
/// from the right, so `999,999` accepts `1,234` and `123` but not `12,34`.
fn group_matches(mask: &NumberMask, integer: &str) -> bool {
    let integer = integer.trim_start_matches(['+', '-']);
    let groups: Vec<&str> = integer.split(',').collect();
    if groups.len() == 1 {
        // Separators are optional in lax mode.
        return true;
    }
    if mask.group_sizes.is_empty() || groups.len() > mask.group_sizes.len() {
        return false;
    }
    for (offset, group) in groups.iter().rev().enumerate() {
        if group.is_empty() || !group.chars().all(|character| character.is_ascii_digit()) {
            return false;
        }
        let expected = usize::from(mask.group_sizes[offset]);
        let length = group.chars().count();
        let leftmost = offset + 1 == groups.len();
        if leftmost {
            // The leading group may be shorter than the mask's, never longer.
            if length > expected {
                return false;
            }
        } else if length != expected {
            return false;
        }
    }
    true
}

/// One digit position of a fixed-position output model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DigitSlot {
    /// `0` preserves a zero in this position; `9` renders an unused leading
    /// (or trailing, in the fraction) position as a space in fill mode.
    zero: bool,
    /// Fill mode is active at this element (`FM` not toggled off).
    fill: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SignKind {
    /// `S`: always prints `+` or `-`.
    PlusMinus,
    /// `MI`: prints `-` or a space.
    MinusSpace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SignSlot {
    kind: SignKind,
    leading: bool,
    fill: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CurrencyPosition {
    Leading,
    Trailing,
}

/// A parsed fixed-position numeric output model for `TO_CHAR`/`TO_VARCHAR`.
///
/// It covers the elements the input side understands (`9`, `0`, `.`, `,`, `D`,
/// `G`, `$`, `S`, `MI`) plus `FM`'s fill/compact toggle. The layout is kept
/// per element because Snowflake's fill mode is positional: blank `9` positions
/// and unused group separators are spaces in fill mode and disappear in compact
/// mode, while `0` positions are always printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutputMask {
    integer: Vec<DigitSlot>,
    fraction: Vec<DigitSlot>,
    /// Group separators as `(number of integer slots to their left, fill)`.
    separators: Vec<(usize, bool)>,
    decimal: bool,
    currency: Option<CurrencyPosition>,
    sign: Option<SignSlot>,
}

fn output_unsupported(mask: &str, element: &str) -> EmulatorError {
    EmulatorError::OutputFormatModel {
        mask: mask.to_string(),
        reason: format!(
            "element '{element}' is not supported \
             (supported: 9, 0, ., ,, D, G, $, S, MI, FM, TM, TM9, TME)"
        ),
    }
}

fn output_invalid(mask: &str, reason: &str) -> EmulatorError {
    EmulatorError::OutputFormatModel {
        mask: mask.to_string(),
        reason: reason.to_string(),
    }
}

/// Parse a fixed-position numeric output model, or reject it by element.
pub(crate) fn parse_output_mask(mask: &str) -> Result<OutputMask, EmulatorError> {
    let characters: Vec<char> = mask.chars().collect();
    let mut parsed = OutputMask {
        integer: Vec::new(),
        fraction: Vec::new(),
        separators: Vec::new(),
        decimal: false,
        currency: None,
        sign: None,
    };
    let mut fill = true;
    let mut seen_digit = false;
    let mut after_decimal = false;
    let mut decimal_seen = false;
    let mut digits_since_separator = 0usize;
    let mut currency_before_digits: Option<usize> = None;
    let mut sign_before_digits: Option<(SignKind, usize, bool)> = None;
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if character.is_ascii_alphabetic() {
            // Adjacent elements are not delimited: `FMS999` is `FM` then `S`,
            // and `FMFM999` toggles fill mode twice.
            let at = |offset: usize, expected: char| {
                characters
                    .get(index + offset)
                    .is_some_and(|value| value.to_ascii_uppercase() == expected)
            };
            if at(0, 'F') && at(1, 'M') {
                fill = !fill;
                index += 2;
                continue;
            }
            if at(0, 'M') && at(1, 'I') {
                if sign_before_digits.is_some() {
                    return Err(output_invalid(mask, "a sign element occurs more than once"));
                }
                sign_before_digits = Some((
                    SignKind::MinusSpace,
                    parsed.integer.len() + parsed.fraction.len(),
                    fill,
                ));
                index += 2;
                continue;
            }
            if at(0, 'S') {
                if sign_before_digits.is_some() {
                    return Err(output_invalid(mask, "a sign element occurs more than once"));
                }
                sign_before_digits = Some((
                    SignKind::PlusMinus,
                    parsed.integer.len() + parsed.fraction.len(),
                    fill,
                ));
                index += 1;
                continue;
            }
            if at(0, 'D') {
                if decimal_seen {
                    return Err(output_unsupported(mask, "D"));
                }
                decimal_seen = true;
                parsed.decimal = true;
                after_decimal = true;
                index += 1;
                continue;
            }
            if at(0, 'G') {
                if !seen_digit
                    || after_decimal
                    || digits_since_separator == 0
                    || parsed.integer.is_empty()
                {
                    return Err(output_unsupported(mask, "G"));
                }
                parsed.separators.push((parsed.integer.len(), fill));
                digits_since_separator = 0;
                index += 1;
                continue;
            }
            let start = index;
            while index < characters.len() && characters[index].is_ascii_alphabetic() {
                index += 1;
            }
            let run: String = characters[start..index].iter().collect();
            return Err(output_unsupported(mask, &run));
        }
        index += 1;
        match character {
            '9' | '0' => {
                seen_digit = true;
                let slot = DigitSlot {
                    zero: character == '0',
                    fill,
                };
                if after_decimal {
                    parsed.fraction.push(slot);
                } else {
                    parsed.integer.push(slot);
                    digits_since_separator += 1;
                }
            }
            '.' => {
                if decimal_seen {
                    return Err(output_unsupported(mask, "."));
                }
                decimal_seen = true;
                parsed.decimal = true;
                after_decimal = true;
            }
            ',' => {
                if !seen_digit
                    || after_decimal
                    || digits_since_separator == 0
                    || parsed.integer.is_empty()
                {
                    return Err(output_unsupported(mask, ","));
                }
                parsed.separators.push((parsed.integer.len(), fill));
                digits_since_separator = 0;
            }
            '$' => {
                if currency_before_digits.is_some() {
                    return Err(output_invalid(
                        mask,
                        "a currency element occurs more than once",
                    ));
                }
                currency_before_digits = Some(parsed.integer.len() + parsed.fraction.len());
            }
            other => return Err(output_unsupported(mask, &other.to_string())),
        }
    }
    if !seen_digit {
        return Err(output_invalid(mask, "the model has no digit element"));
    }
    if parsed.integer.is_empty() {
        return Err(output_invalid(
            mask,
            "a fixed-digit model with no integer digit position is not supported",
        ));
    }
    if !parsed.separators.is_empty() && digits_since_separator == 0 {
        return Err(output_unsupported(mask, ","));
    }
    let total_digits = parsed.integer.len() + parsed.fraction.len();
    if total_digits > 38 {
        return Err(output_invalid(
            mask,
            &format!("too many digits in numeric format: '{mask}'"),
        ));
    }
    if let Some((kind, before, sign_fill)) = sign_before_digits {
        let leading = before == 0;
        let trailing = before == total_digits;
        if !leading && !trailing {
            return Err(output_invalid(
                mask,
                "a sign element must be leading or trailing",
            ));
        }
        parsed.sign = Some(SignSlot {
            kind,
            leading,
            fill: sign_fill,
        });
    }
    if let Some(before) = currency_before_digits {
        let position = if before == 0 {
            CurrencyPosition::Leading
        } else if before == total_digits {
            CurrencyPosition::Trailing
        } else {
            return Err(output_invalid(
                mask,
                "a currency element must be leading or trailing",
            ));
        };
        parsed.currency = Some(position);
    }
    Ok(parsed)
}

/// Round `integer.frac` to `places` fractional digits, half away from zero.
fn round_parts(integer: &str, fraction: &str, places: usize) -> (String, String) {
    if fraction.len() > places {
        let mut combined: Vec<u8> = Vec::with_capacity(integer.len() + places);
        combined.extend_from_slice(integer.as_bytes());
        combined.extend_from_slice(&fraction.as_bytes()[..places]);
        if fraction.as_bytes()[places] >= b'5' {
            increment_digits(&mut combined);
        }
        let split = combined.len() - places;
        let whole = String::from_utf8(combined[..split].to_vec()).unwrap_or_default();
        let digits = String::from_utf8(combined[split..].to_vec()).unwrap_or_default();
        (whole, digits)
    } else {
        let mut digits = String::with_capacity(places);
        digits.push_str(fraction);
        digits.extend(std::iter::repeat_n('0', places - fraction.len()));
        (integer.to_string(), digits)
    }
}

fn increment_digits(digits: &mut Vec<u8>) {
    let mut index = digits.len();
    while index > 0 {
        index -= 1;
        if digits[index] < b'9' {
            digits[index] += 1;
            return;
        }
        digits[index] = b'0';
    }
    digits.insert(0, b'1');
}

impl OutputMask {
    /// Render a signed positional decimal string (`-123.45`, `123`, or a float
    /// special spelling such as `inf`/`NaN`).
    pub(crate) fn render_text(&self, text: &str) -> String {
        let (negative, body) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let well_formed = !body.is_empty()
            && body
                .bytes()
                .all(|byte| byte.is_ascii_digit() || byte == b'.')
            && body.bytes().filter(|byte| *byte == b'.').count() <= 1;
        if !well_formed {
            return self.render_overflow(negative);
        }
        let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
        let trimmed = whole.trim_start_matches('0');
        let integer = if trimmed.is_empty() { "0" } else { trimmed };
        self.render_parts(negative, integer, fraction)
    }

    fn render_parts(&self, negative: bool, integer: &str, fraction: &str) -> String {
        let (mut digits, frac_digits) = round_parts(integer, fraction, self.fraction.len());
        if digits.len() > self.integer.len() {
            return self.render_overflow(negative);
        }
        // The leftmost `0` element fixes the integer width from its position to
        // the least significant slot, so those positions are zero-padded.
        if let Some(zero_index) = self.integer.iter().position(|slot| slot.zero) {
            let required = self.integer.len() - zero_index;
            if digits.len() < required {
                digits = format!("{}{digits}", "0".repeat(required - digits.len()));
            }
        }
        let first_digit = self.integer.len() - digits.len();
        let first_fill = self.integer[first_digit].fill;
        let mut output = String::new();
        if let Some(sign) = self.sign
            && sign.leading
            && sign.kind == SignKind::MinusSpace
        {
            if negative {
                output.push('-');
            } else if sign.fill {
                output.push(' ');
            }
        }
        for slot in &self.integer[..first_digit] {
            if slot.fill {
                output.push(' ');
            }
        }
        for (left, fill) in &self.separators {
            if *left <= first_digit && *fill {
                output.push(' ');
            }
        }
        match self.sign {
            Some(sign) if sign.leading && sign.kind == SignKind::PlusMinus => {
                output.push(if negative { '-' } else { '+' });
            }
            Some(_) => {}
            None => {
                if negative {
                    output.push('-');
                } else if first_fill {
                    output.push(' ');
                }
            }
        }
        if self.currency == Some(CurrencyPosition::Leading) {
            output.push('$');
        }
        for (offset, digit) in digits.chars().enumerate() {
            let slot = first_digit + offset;
            output.push(digit);
            if slot + 1 < self.integer.len()
                && self.separators.iter().any(|(left, _)| *left == slot + 1)
            {
                output.push(',');
            }
        }
        if self.decimal {
            output.push('.');
        }
        let last_nonzero = frac_digits
            .rfind(|character| character != '0')
            .map_or(0, |index| index + 1);
        let rightmost_zero = self
            .fraction
            .iter()
            .rposition(|slot| slot.zero)
            .map_or(0, |index| index + 1);
        let cutoff = last_nonzero.max(rightmost_zero);
        for (index, slot) in self.fraction.iter().enumerate() {
            if index < cutoff {
                output.push(frac_digits.as_bytes()[index] as char);
            } else if slot.fill {
                output.push(' ');
            }
        }
        if self.currency == Some(CurrencyPosition::Trailing) {
            output.push('$');
        }
        if let Some(sign) = self.sign
            && !sign.leading
        {
            match sign.kind {
                SignKind::PlusMinus => output.push(if negative { '-' } else { '+' }),
                SignKind::MinusSpace => {
                    if negative {
                        output.push('-');
                    } else if sign.fill {
                        output.push(' ');
                    }
                }
            }
        }
        output
    }

    fn render_overflow(&self, negative: bool) -> String {
        let mut output = String::new();
        if let Some(sign) = self.sign
            && sign.leading
            && sign.kind == SignKind::MinusSpace
        {
            if negative {
                output.push('-');
            } else if sign.fill {
                output.push(' ');
            }
        }
        match self.sign {
            Some(sign) if sign.leading && sign.kind == SignKind::PlusMinus => {
                output.push(if negative { '-' } else { '+' });
            }
            Some(_) => {}
            None => {
                if negative {
                    output.push('-');
                } else if self.integer.first().is_some_and(|slot| slot.fill) {
                    output.push(' ');
                }
            }
        }
        if self.currency == Some(CurrencyPosition::Leading) {
            output.push('$');
        }
        let length = self.integer.len();
        for index in 0..length {
            output.push('#');
            if index + 1 < length && self.separators.iter().any(|(left, _)| *left == index + 1) {
                output.push(',');
            }
        }
        if self.decimal {
            output.push('.');
        }
        for _ in 0..self.fraction.len() {
            output.push('#');
        }
        if self.currency == Some(CurrencyPosition::Trailing) {
            output.push('$');
        }
        if let Some(sign) = self.sign
            && !sign.leading
        {
            match sign.kind {
                SignKind::PlusMinus => output.push(if negative { '-' } else { '+' }),
                SignKind::MinusSpace => {
                    if negative {
                        output.push('-');
                    } else if sign.fill {
                        output.push(' ');
                    }
                }
            }
        }
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mask(text: &str) -> NumberMask {
        parse_mask(text).expect("mask")
    }

    fn clean(text_mask: &str, input: &str) -> Option<String> {
        clean_input(&mask(text_mask), input).map(|value| value.into_owned())
    }

    #[test]
    fn supported_elements_round_trip() {
        assert_eq!(clean("999.99", "-1234.56"), Some("-1234.56".into()));
        assert_eq!(clean("999,999.99", "1,234.56"), Some("1234.56".into()));
        // Group separators are optional in lax mode.
        assert_eq!(clean("999,999.99", "1234.56"), Some("1234.56".into()));
        assert_eq!(clean("$999.99", "$1234.56"), Some("1234.56".into()));
        // Space padding and spaces after the sign.
        assert_eq!(clean("FM999.9", "  12.5"), Some("12.5".into()));
        assert_eq!(clean("999.9", "- 12.5"), Some("-12.5".into()));
        // Trailing sign elements.
        assert_eq!(clean("999.9MI", "12.5-"), Some("-12.5".into()));
        assert_eq!(clean("999.9S", "12.5+"), Some("12.5".into()));
        // TM9 is a plain number.
        assert_eq!(clean("TM9", "1.5"), Some("1.5".into()));
        assert_eq!(mask("TM9").encode(), "m|0|0|");
    }

    #[test]
    fn no_allocation_for_a_plain_input() {
        let parsed = mask("TM9");
        assert!(matches!(
            clean_input(&parsed, "12.5"),
            Some(Cow::Borrowed("12.5"))
        ));
        // A leading minus is already part of the literal.
        assert!(matches!(
            clean_input(&parsed, "-12.5"),
            Some(Cow::Borrowed("-12.5"))
        ));
        // Trimming a borrowed slice needs no allocation.
        assert!(matches!(
            clean_input(&parsed, " 12.5"),
            Some(Cow::Borrowed("12.5"))
        ));
        // An interior space has to be filtered out, so this one is owned.
        assert!(matches!(clean_input(&parsed, "1 2.5"), Some(Cow::Owned(_))));
    }

    #[test]
    fn group_separator_positions_must_match() {
        // Right-aligned comparison against `[3, 3]`.
        assert_eq!(clean("9,999.99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("99,999.99", "12,345.67"), Some("12345.67".into()));
        // More integer digits than the mask has positions does not match.
        assert_eq!(clean("9,999.99", "12,345.67"), None);
        // The leading group may be shorter, the others must match.
        assert_eq!(clean("999,999.99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("999,999.99", "123.45"), Some("123.45".into()));
        // Mismatched groups are rejected instead of concatenated.
        assert_eq!(clean("9,999.99", "12,34.56"), None);
        assert_eq!(clean("9,999.99", "1234,56"), None);
        assert_eq!(clean("999,999.99", "1,2345.56"), None);
        // More separators than the mask allows.
        assert_eq!(clean("9,999", "1,234,567"), None);
        // A separator in the fraction is never valid.
        assert_eq!(clean("999,999.99", "1234.5,6"), None);
    }

    #[test]
    fn currency_must_sit_before_the_digits() {
        assert_eq!(clean("$99", "$12"), Some("12".into()));
        assert_eq!(clean("$99", "-$12"), Some("-12".into()));
        assert_eq!(clean("$99", "1$2"), None);
        assert_eq!(clean("$99", "$1$2"), None);
    }

    #[test]
    fn locale_separators_d_and_g_match_the_default_locale() {
        // `D`/`G` are `.`/`,` in Snowflake's default locale.
        assert_eq!(clean("999G999D99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("9G999D99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("999D99", "1234.56"), Some("1234.56".into()));
        // Mixed with the literal forms.
        assert_eq!(clean("999,999D99", "1,234.56"), Some("1234.56".into()));
        // A separator must follow a digit element.
        assert!(parse_mask("G999").is_err());
        assert!(parse_mask("D99").is_ok());
        assert!(parse_mask("99DD").is_err());
        assert!(parse_mask("DG").is_err());
        // Two decimal separators are invalid.
        assert!(parse_mask("999D99D99").is_err());
    }

    #[test]
    fn zero_elements_require_digits() {
        assert_eq!(clean("0000", " 12"), None);
        assert_eq!(clean("0000", "0012"), Some("0012".into()));
        assert_eq!(clean("9.00", "1.5"), None);
        assert_eq!(clean("9.00", "1.50"), Some("1.50".into()));
    }

    #[test]
    fn inputs_that_do_not_match_the_mask_are_rejected() {
        // Currency only when the mask allows it.
        assert_eq!(clean("999.99", "$1.50"), None);
        // Group separators only when the mask allows them.
        assert_eq!(clean("999.99", "1,234.56"), None);
        // Exponent notation never matches a mask.
        assert_eq!(clean("999.99", "1e3"), None);
        assert_eq!(clean("TM9", "1.5e3"), None);
        // Nothing numeric at all.
        assert_eq!(clean("999.99", "abc"), None);
        assert_eq!(clean("999.99", ""), None);
    }

    #[test]
    fn unsupported_elements_are_rejected_at_parse_time() {
        // `D`/`G` are supported (default-locale separators); these are not.
        for mask in ["0X", "EEEE", "RN", "%", "B", "999FX", "\"x\"999"] {
            let error = parse_mask(mask).expect_err(mask);
            assert!(
                error.to_string().contains("not supported"),
                "{mask} -> {error}"
            );
        }
        // A mask with no digit element is invalid.
        assert!(parse_mask("$").is_err());
        assert!(parse_mask(".").is_err());
    }

    #[test]
    fn malformed_masks_are_rejected() {
        // A sign element belongs at the start or the end.
        assert!(parse_mask("99S99").is_err());
        assert!(parse_mask("9S9").is_err());
        // A separator needs digits on both sides.
        assert!(parse_mask("9,").is_err());
        assert!(parse_mask(",9").is_err());
        assert!(parse_mask("9,,9").is_err());
        // TM9 is text-minimal, not a fixed-position model.
        assert!(parse_mask("TM999.99").is_err());
        // The currency symbol belongs before the digits.
        assert!(parse_mask("99$").is_err());
        assert!(parse_mask("$9$").is_err());
    }

    #[test]
    fn mask_encoding_round_trips() {
        for text in [
            "999",
            "0000",
            "999.99",
            "999,999.99",
            "$9.9MI",
            "FM999",
            "TM9",
            "9,999,999",
        ] {
            let parsed = mask(text);
            assert_eq!(NumberMask::decode(&parsed.encode()), Some(parsed), "{text}");
        }
        assert_eq!(NumberMask::decode("garbage"), None);
        assert_eq!(NumberMask::decode("g|0|0"), None);
    }
}

/// The text-minimal numeric formats `TM9`, `TME` and `TM`, which `TO_CHAR` and
/// `TO_VARCHAR` print with.
///
/// `TM9` prints positionally, `TME` in scientific notation with one integer
/// digit, and `TM` picks between them by magnitude. The rules below were
/// measured against a live account, because `sql-reference/sql-format-models`
/// states only the outline:
///
/// | value | format | live output |
/// |---|---|---|
/// | `1.50::NUMBER(10,2)` | `TM9` | `1.50` (the declared scale is kept) |
/// | `0.0000000001::NUMBER(20,10)` | `TME` | `1E-10` |
/// | `123456789012345678::NUMBER` | `TME` | `1.23456789012345678E17` |
/// | `1e16::FLOAT` | `TM9` | `10000000000000000` |
/// | `1e39::FLOAT` | `TM9` | `1E39` (positional is too long) |
/// | `1e-39::FLOAT` | `TM9` | `0` (too small to print a digit) |
/// | `0.1234567890123456::FLOAT` | `TM9` | `0.1234567890123456` |
/// | `1e17::FLOAT` | `TM` | `100000000000000000` |
/// | `1e18::FLOAT` | `TM` | `1E18` |
/// | `0::NUMBER(10,2)` | `TME` | `0E0` |
///
/// The exponent carries no `+` and is not zero-padded (`1E10`, `1E-10`, `1E0`),
/// and its case follows the format element's first letter (`tme` → `e`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TextMinimal {
    kind: TextMinimalKind,
    upper_exponent: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextMinimalKind {
    /// Positional.
    Number,
    /// Scientific with one integer digit.
    Exponent,
    /// Whichever of the two is more compact for the magnitude.
    Either,
}

impl TextMinimal {
    /// Parse `TM`, `TM9` or `TME` (any case), or `None` for another model.
    pub(crate) fn parse(format: &str) -> Option<Self> {
        let trimmed = format.trim();
        let upper_exponent = !trimmed.starts_with('t');
        let kind = match trimmed.to_ascii_uppercase().as_str() {
            "TM9" => TextMinimalKind::Number,
            "TME" => TextMinimalKind::Exponent,
            "TM" => TextMinimalKind::Either,
            _ => return None,
        };
        Some(Self {
            kind,
            upper_exponent,
        })
    }

    /// A fixed-point value at its declared scale.
    pub(crate) fn decimal(self, value: i128, scale: u32) -> String {
        let negative = value < 0;
        let magnitude = value.unsigned_abs();
        let digits = magnitude.to_string();
        // Zero has no magnitude to place, so its exponent is 0 whatever the
        // scale is (live: `TME` of `0::NUMBER(10,2)` is `0E0`).
        let exponent = if magnitude == 0 {
            0
        } else {
            digits.len() as i32 - 1 - i32::try_from(scale).unwrap_or(0)
        };
        let text = match self.kind(exponent) {
            TextMinimalKind::Number => decimal_text(magnitude, scale),
            TextMinimalKind::Exponent | TextMinimalKind::Either => {
                scientific_from_digits(&digits, exponent, self.upper_exponent)
            }
        };
        if negative { format!("-{text}") } else { text }
    }

    /// A binary float, printed from its shortest round-trip digits.
    pub(crate) fn double(self, value: f64) -> String {
        if value.is_nan() {
            return "NaN".to_string();
        }
        if value.is_infinite() {
            return if value > 0.0 { "inf" } else { "-inf" }.to_string();
        }
        let negative = value.is_sign_negative();
        let magnitude = value.abs();
        let text = if magnitude == 0.0 {
            match self.kind(0) {
                TextMinimalKind::Number => "0".to_string(),
                TextMinimalKind::Exponent | TextMinimalKind::Either => {
                    scientific_from_digits("0", 0, self.upper_exponent)
                }
            }
        } else {
            // `{:e}` is the shortest round-trip digits, already normalised to one
            // integer digit, which is what both spellings start from.
            let formatted = format!("{magnitude:e}");
            let (mantissa, exponent) = formatted.split_once('e').unwrap_or((&formatted, "0"));
            let exponent: i32 = exponent.parse().unwrap_or(0);
            let digits: String = mantissa.chars().filter(|c| c.is_ascii_digit()).collect();
            match self.kind(exponent) {
                // A binary double cannot carry a digit past 38 fractional places,
                // so a smaller value prints as zero rather than rounding to one;
                // past 39 integer digits the positional form is too long and the
                // exponent form is used instead (live: `1e38` positional,
                // `1e39` → `1E39`).
                TextMinimalKind::Number if exponent < -38 => "0".to_string(),
                TextMinimalKind::Number if exponent >= 39 => {
                    scientific_from_digits(&digits, exponent, self.upper_exponent)
                }
                TextMinimalKind::Number => positional_from_digits(&digits, exponent),
                TextMinimalKind::Exponent | TextMinimalKind::Either => {
                    scientific_from_digits(&digits, exponent, self.upper_exponent)
                }
            }
        };
        if negative { format!("-{text}") } else { text }
    }

    /// `Either` narrows to one spelling by magnitude: `18` decimal digits (or
    /// places) is where the scientific form wins, which is what a live account
    /// switches at for both `NUMBER` and `FLOAT`.
    fn kind(self, exponent: i32) -> TextMinimalKind {
        match self.kind {
            TextMinimalKind::Either if exponent >= 18 || exponent <= -18 => {
                TextMinimalKind::Exponent
            }
            TextMinimalKind::Either => TextMinimalKind::Number,
            kind => kind,
        }
    }
}

/// A scaled integer written positionally, keeping exactly `scale` decimals.
fn decimal_text(magnitude: u128, scale: u32) -> String {
    if scale == 0 {
        return magnitude.to_string();
    }
    let divisor = 10u128.pow(scale);
    format!(
        "{}.{:0width$}",
        magnitude / divisor,
        magnitude % divisor,
        width = scale as usize
    )
}

/// `digits` × 10^(exponent + 1 - digits.len()) written positionally.
fn positional_from_digits(digits: &str, exponent: i32) -> String {
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return "0".to_string();
    }
    let point = exponent + 1;
    let length = i32::try_from(digits.len()).unwrap_or(0);
    if point <= 0 {
        format!(
            "0.{}{}",
            "0".repeat(usize::try_from(-point).unwrap_or(0)),
            digits
        )
    } else if point >= length {
        format!(
            "{}{}",
            digits,
            "0".repeat(usize::try_from(point - length).unwrap_or(0))
        )
    } else {
        let split = usize::try_from(point).unwrap_or(0);
        format!("{}.{}", &digits[..split], &digits[split..])
    }
}

/// `digits` × 10^(exponent + 1 - digits.len()) written as `d.ddE±dd`, with the
/// mantissa's trailing zeros dropped.
fn scientific_from_digits(digits: &str, exponent: i32, upper: bool) -> String {
    let digits = digits.trim_start_matches('0');
    let (first, rest) = match digits.char_indices().nth(1) {
        Some((index, _)) => (&digits[..index], &digits[index..]),
        None if digits.is_empty() => ("0", ""),
        None => (digits, ""),
    };
    let rest = rest.trim_end_matches('0');
    let marker = if upper { 'E' } else { 'e' };
    if rest.is_empty() {
        format!("{first}{marker}{exponent}")
    } else {
        format!("{first}.{rest}{marker}{exponent}")
    }
}

/// The text-minimal formats, measured on a live account.
#[cfg(test)]
mod text_minimal_tests {
    use super::TextMinimal;

    fn render(format: &str, value: i128, scale: u32) -> String {
        TextMinimal::parse(format)
            .expect("format")
            .decimal(value, scale)
    }

    fn double(format: &str, value: f64) -> String {
        TextMinimal::parse(format).expect("format").double(value)
    }

    #[test]
    fn fixed_point_keeps_its_scale_in_tm9() {
        assert_eq!(render("TM9", 150, 2), "1.50");
        assert_eq!(render("TM9", 0, 2), "0.00");
        assert_eq!(render("TM9", -12345, 1), "-1234.5");
    }

    #[test]
    fn tme_uses_one_integer_digit_and_no_padded_exponent() {
        assert_eq!(render("TME", 150, 2), "1.5E0");
        assert_eq!(render("TME", 1230, 0), "1.23E3");
        assert_eq!(render("TME", 0, 2), "0E0");
        assert_eq!(render("TME", 1, 10), "1E-10");
        assert_eq!(
            render("TME", 123456789012345678, 0),
            "1.23456789012345678E17"
        );
        // The exponent indicator follows the format element's case.
        assert_eq!(render("tme", 1230, 0), "1.23e3");
    }

    #[test]
    fn tm_switches_at_eighteen_digits() {
        assert_eq!(render("TM", 123456789012345678, 0), "123456789012345678");
        assert_eq!(render("TM", 1, 10), "0.0000000001");
        assert_eq!(double("TM", 1e17), "100000000000000000");
        assert_eq!(double("TM", 1e18), "1E18");
        assert_eq!(double("TM", 1e-17), "0.00000000000000001");
        assert_eq!(double("TM", 1e-18), "1E-18");
    }

    #[test]
    fn a_double_prints_from_its_shortest_digits() {
        assert_eq!(double("TM9", 1e16), "10000000000000000");
        assert_eq!(
            double("TM9", 1e38),
            "100000000000000000000000000000000000000"
        );
        assert_eq!(double("TM9", 1e39), "1E39");
        assert_eq!(
            double("TM9", 1e-38),
            "0.00000000000000000000000000000000000001"
        );
        assert_eq!(double("TM9", 1e-39), "0");
        assert_eq!(double("TM9", 0.1234567890123456), "0.1234567890123456");
        assert_eq!(double("TME", 0.1), "1E-1");
        assert_eq!(double("TME", 0.1234567890123456), "1.234567890123456E-1");
        assert_eq!(double("TME", 123456789.123), "1.23456789123E8");
        assert_eq!(double("TM9", -0.0), "-0");
        assert_eq!(double("TME", -0.0), "-0E0");
    }
}

/// Fixed-position output models, measured on a live account.
#[cfg(test)]
mod output_mask_tests {
    use super::parse_output_mask;

    fn render(format: &str, value: &str) -> String {
        parse_output_mask(format)
            .unwrap_or_else(|error| panic!("{format}: {error}"))
            .render_text(value)
    }

    #[test]
    fn digit_positions_and_fill_mode_match_live() {
        for (format, value, expected) in [
            ("999.99", "1234.5", " ###.##"),
            ("9999.99", "1234.5", " 1234.5 "),
            ("999,999.999", "1.2", "       1.2  "),
            ("999.99", "0", "   0.  "),
            ("FM999.99", "0", "0."),
            ("0000", "12", " 0012"),
            ("9,000", "1", "   001"),
            ("99,000", "1", "    001"),
            ("90,000", "1", "  0,001"),
            ("00,000", "1234", " 01,234"),
            ("0,000", "12", " 0,012"),
            ("999.99", "999.9", " 999.9 "),
            ("999.99", "999.996", " ###.##"),
            ("9.99", "1.005", " 1.01"),
            ("9", "-2.5", "-3"),
            ("990.99", "0", "   0.  "),
        ] {
            assert_eq!(render(format, value), expected, "{format} / {value}");
        }
    }

    #[test]
    fn group_and_decimal_elements_render_their_default_locale() {
        for (format, value, expected) in [
            ("9G999D99", "1234.5", " 1,234.5 "),
            ("FM9,999.99", "1234.5", "1,234.5"),
            ("9,000.00", "1.2", "   001.20"),
        ] {
            assert_eq!(render(format, value), expected, "{format} / {value}");
        }
    }

    #[test]
    fn zero_elements_pad_integer_and_preserve_fraction_zeros() {
        for (format, value, expected) in [
            ("S000,000.000", "1234.56", "+001,234.560"),
            ("9.090", "1.2", " 1.200"),
            ("FM9.090", "1.2", "1.200"),
            ("9.009", "1.2", " 1.20 "),
            ("9.090", "0.3", " 0.300"),
        ] {
            assert_eq!(render(format, value), expected, "{format} / {value}");
        }
    }

    #[test]
    fn sign_and_currency_elements_render_where_the_model_places_them() {
        for (format, value, expected) in [
            ("99", "-7", " -7"),
            ("$99", "12", " $12"),
            ("$99", "-7", " -$7"),
            ("99$", "12", " 12$"),
            ("99$", "-7", " -7$"),
            ("99S", "12", "12+"),
            ("99S", "-7", " 7-"),
            ("MI99", "12", " 12"),
            ("MI99", "-7", "- 7"),
            ("99MI", "12", "12 "),
            ("99MI", "-7", " 7-"),
            ("S$99", "-7", " -$7"),
            ("$S99", "-7", " -$7"),
            ("99$S", "-7", " 7$-"),
            ("MI$99", "-7", "- $7"),
            ("$MI99", "-7", "- $7"),
            ("$9,999.99", "-1234.5", "-$1,234.5 "),
            ("$9,999", "-12345", "-$#,###"),
            ("$9,999.99", "1234.5", " $1,234.5 "),
            ("FM$99", "0", "$0"),
            ("FMS999", "0", "+0"),
            ("FMS999", "1234", "+###"),
            ("FMFM999", "0", "   0"),
            ("FMFM999", "-7", "  -7"),
        ] {
            assert_eq!(render(format, value), expected, "{format} / {value}");
        }
    }

    #[test]
    fn trailing_sign_sits_after_fractional_fill_positions() {
        for (format, value, expected) in [
            ("9,999.99MI", "-1234.5", "1,234.5 -"),
            ("9,999.99MI", "1234.5", "1,234.5  "),
            ("999,999.99MI", "-1.2", "      1.2 -"),
            ("999,999.99MI", "1.2", "      1.2  "),
            ("FM999,999.99MI", "-1.2", "1.2-"),
            ("FM$9,999.99MI", "-1234", "$1,234.-"),
        ] {
            assert_eq!(render(format, value), expected, "{format} / {value}");
        }
    }

    #[test]
    fn fm_toggles_fill_mode_for_following_elements() {
        for (format, value, expected) in [
            ("99FM99", "12", "  12"),
            ("99FM99", "123", "  123"),
            ("99FM99", "1234", " 1234"),
            ("9FM99", "12", " 12"),
            ("99FM00", "12", "  12"),
            ("99FM99", "0", "  0"),
            ("S99FM99", "12", "  +12"),
            ("S9FM999", "12", " +12"),
            ("FM9.9FM99", "1.2", "1.2  "),
        ] {
            assert_eq!(render(format, value), expected, "{format} / {value}");
        }
    }

    #[test]
    fn special_float_spellings_overflow_to_hashes() {
        for (format, value, expected) in [
            ("9.99", "inf", " #.##"),
            ("9.99", "-inf", "-#.##"),
            ("$99.99MI", "NaN", "$##.## "),
        ] {
            assert_eq!(render(format, value), expected, "{format} / {value}");
        }
    }

    #[test]
    fn models_are_capped_at_thirty_eight_digit_positions() {
        assert!(parse_output_mask(&"9".repeat(38)).is_ok());
        let error = parse_output_mask(&"9".repeat(39)).expect_err("39 digits");
        assert!(
            error
                .to_string()
                .contains("too many digits in numeric format"),
            "{error}"
        );
        let mixed = format!("{}.{}", "9".repeat(20), "9".repeat(19));
        let error = parse_output_mask(&mixed).expect_err("39 mixed digits");
        assert!(
            error
                .to_string()
                .contains("too many digits in numeric format"),
            "{error}"
        );
    }

    #[test]
    fn unsupported_or_malformed_models_are_rejected_by_element() {
        for (format, fragment) in [
            ("0X", "element 'X'"),
            ("EEEE", "element 'EEEE'"),
            ("RN", "element 'RN'"),
            ("%", "element '%'"),
            ("B", "element 'B'"),
            ("FX999", "element 'FX'"),
            ("\"x\"999", "element '\"'"),
            ("S999MI", "occurs more than once"),
            ("99DD", "element 'D'"),
            ("9,", "element ','"),
            (".99", "no integer digit position"),
            ("S9S", "occurs more than once"),
        ] {
            let error = parse_output_mask(format).expect_err(format);
            assert!(error.to_string().contains(fragment), "{format} -> {error}");
        }
    }
}
