//! Keys as UUID strings.

use std::fmt;
use std::str::FromStr;

use hashtally::Key;
use serde::{Serialize, Serializer};

/// Characters of the text form: `8-4-4-4-12` hex digits.
const LEN: usize = 36;

/// Where the hyphens are in the text form.
const HYPHENS: [usize; 4] = [8, 13, 18, 23];

/// A key as callers write it: its 16 bytes as a UUID, in lowercase hex.
///
/// Which version or variant of UUID it is does not matter: a key is 16
/// opaque bytes, and every 16 bytes have a string. Writing one takes a
/// stack buffer and no allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Uuid(pub(crate) Key);

impl Uuid {
    /// The text form, written into `buf`.
    fn encode(self, buf: &mut [u8; LEN]) -> &str {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut at = 0;
        for (i, byte) in self.0.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                buf[at] = b'-';
                at += 1;
            }
            buf[at] = HEX[usize::from(byte >> 4)];
            buf[at + 1] = HEX[usize::from(byte & 15)];
            at += 2;
        }
        str::from_utf8(buf).expect("hex digits and hyphens are ASCII")
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.encode(&mut [0; LEN]))
    }
}

impl Serialize for Uuid {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.encode(&mut [0; LEN]))
    }
}

/// What a key that is not a UUID string says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ParseUuidError;

impl fmt::Display for ParseUuidError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a key is a UUID: 32 hex digits in groups of 8-4-4-4-12 with hyphens")
    }
}

impl std::error::Error for ParseUuidError {}

impl FromStr for Uuid {
    type Err = ParseUuidError;

    /// The hyphenated form, in either case of hex digit.
    fn from_str(text: &str) -> Result<Self, ParseUuidError> {
        let text = text.as_bytes();
        if text.len() != LEN || HYPHENS.iter().any(|&at| text[at] != b'-') {
            return Err(ParseUuidError);
        }
        let mut digits = text
            .iter()
            .enumerate()
            .filter(|(at, _)| !HYPHENS.contains(at))
            .map(|(_, &c)| char::from(c).to_digit(16));
        let mut key = [0; 16];
        for byte in &mut key {
            // Two hex digits a byte; the length was checked.
            let (Some(Some(high)), Some(Some(low))) = (digits.next(), digits.next()) else {
                return Err(ParseUuidError);
            };
            *byte = (high << 4 | low) as u8;
        }
        Ok(Self(key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "0f8fad5b-d9cb-469f-a165-70867728950e";
    const KEY: Key = [
        0x0f, 0x8f, 0xad, 0x5b, 0xd9, 0xcb, 0x46, 0x9f, 0xa1, 0x65, 0x70, 0x86, 0x77, 0x28, 0x95,
        0x0e,
    ];

    #[test]
    fn a_key_writes_and_reads_as_a_uuid() {
        assert_eq!(Uuid(KEY).to_string(), TEXT);
        assert_eq!(TEXT.parse(), Ok(Uuid(KEY)));
        assert_eq!(TEXT.to_uppercase().parse(), Ok(Uuid(KEY)));
        assert_eq!(
            serde_json::to_string(&Uuid(KEY)).unwrap(),
            format!("\"{TEXT}\"")
        );
        let nil = Uuid([0; 16]);
        assert_eq!(nil.to_string(), "00000000-0000-0000-0000-000000000000");
        let max = Uuid([255; 16]);
        assert_eq!(max.to_string().parse(), Ok(max));
    }

    #[test]
    fn anything_but_the_hyphenated_form_is_refused() {
        for text in [
            "",
            "0f8fad5b",
            "0f8fad5bd9cb469fa16570867728950e",
            "0f8fad5b-d9cb-469f-a165-70867728950",
            "0f8fad5b-d9cb-469f-a165-70867728950ee",
            "0f8fad5b_d9cb-469f-a165-70867728950e",
            "0f8fad5b-d9cb-469f-a165-7086772895-e",
            "0f8fad5b-d9cb-469f-a165-70867728950g",
            "{0f8fad5b-d9cb-469f-a165-70867728950e}",
            "0f8fad5b-d9cb-469f-a165-70867728950\u{e9}",
        ] {
            assert_eq!(text.parse::<Uuid>(), Err(ParseUuidError), "{text:?}");
        }
    }
}
