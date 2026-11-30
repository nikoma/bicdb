//! PostgreSQL 18.4 EUC_JP conversion. The two conversion maps are
//! intentionally independent. See `copy_euc_jp/LICENSE` and
//! `scripts/extract-pg-copy-euc-jp.py`.

use crate::{PgWireError, Result};

const TO_UTF8: &[u8] = include_bytes!("copy_euc_jp/euc_jp_to_utf8.bin");
const FROM_UTF8: &[u8] = include_bytes!("copy_euc_jp/utf8_to_euc_jp.bin");
const ROOT_SIZE: usize = 10;

fn map_character(radix: &[u8], character: &[u8]) -> Option<[u8; 4]> {
    let (roots, table) = radix.split_at(ROOT_SIZE * 4);
    let start = (character.len() - 1) * ROOT_SIZE;
    let root = &roots[start..start + ROOT_SIZE];
    let mut index = u32::from(u16::from_le_bytes([root[0], root[1]]));
    for (byte, bounds) in character.iter().zip(root[2..].chunks_exact(2)) {
        if index == 0 || !(bounds[0]..=bounds[1]).contains(byte) {
            return None;
        }
        let at = (index as usize + usize::from(*byte - bounds[0])) * 4;
        index = u32::from_le_bytes(table[at..at + 4].try_into().expect("pinned radix table"));
    }
    (index != 0).then(|| index.to_be_bytes())
}

fn character_bytes(mapped: &[u8; 4]) -> &[u8] {
    let start = mapped
        .iter()
        .position(|&byte| byte != 0)
        .expect("nonzero mapped character");
    &mapped[start..]
}

fn byte_sequence(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|byte| format!("0x{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn invalid_encoding(encoding: &str, bytes: &[u8]) -> PgWireError {
    PgWireError::Sql(bicdb_sql::SqlError::coded_public(
        "22021",
        format!(
            "invalid byte sequence for encoding \"{encoding}\": {}",
            byte_sequence(bytes)
        ),
        None,
        None,
    ))
}

fn untranslatable(source: &str, target: &str, bytes: &[u8]) -> PgWireError {
    PgWireError::Sql(bicdb_sql::SqlError::coded_public(
        "22P05",
        format!(
            "character with byte sequence {} in encoding \"{source}\" has no equivalent in encoding \"{target}\"",
            byte_sequence(bytes)
        ),
        None,
        None,
    ))
}

/// Decode the valid prefix before an invalid, unmappable, or incomplete
/// character. A split multibyte character remains pending until CopyDone.
pub(crate) fn decode_prefix(
    bytes: &[u8],
    out: &mut String,
    eof: bool,
) -> (usize, Option<PgWireError>) {
    let mut rest = bytes;
    let euc_byte = |byte: &u8| (0xa1..=0xfe).contains(byte);
    let error = loop {
        let Some(&first) = rest.first() else {
            break None;
        };
        if first == 0 {
            break Some(invalid_encoding("EUC_JP", &rest[..1]));
        }
        if first.is_ascii() {
            out.push(char::from(first));
            rest = &rest[1..];
            continue;
        }
        let width = if first == 0x8f { 3 } else { 2 };
        let Some(character) = rest.get(..width) else {
            break eof.then(|| invalid_encoding("EUC_JP", rest));
        };
        let valid = match character {
            [0x8e, 0xa1..=0xdf] => true,
            [0x8f, second, third] => euc_byte(second) && euc_byte(third),
            [first, second] => euc_byte(first) && euc_byte(second),
            _ => false,
        };
        if !valid {
            break Some(invalid_encoding("EUC_JP", character));
        }
        let Some(mapped) = map_character(TO_UTF8, character) else {
            break Some(untranslatable("EUC_JP", "UTF8", character));
        };
        let utf8 = character_bytes(&mapped);
        out.push_str(std::str::from_utf8(utf8).expect("pinned UTF-8 character"));
        rest = &rest[width..];
    };
    (bytes.len() - rest.len(), error)
}

pub(crate) fn encode(text: &str) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut utf8 = [0_u8; 4];
    for character in text.chars() {
        if character == '\0' {
            return Err(invalid_encoding("UTF8", &[0]));
        }
        if character.is_ascii() {
            bytes.push(character as u8);
            continue;
        }
        let input = character.encode_utf8(&mut utf8).as_bytes();
        let mapped = map_character(FROM_UTF8, input)
            .ok_or_else(|| untranslatable("UTF8", "EUC_JP", input))?;
        bytes.extend_from_slice(character_bytes(&mapped));
    }
    Ok(bytes)
}
