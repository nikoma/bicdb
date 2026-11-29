//! PostgreSQL catalog encoding names and IDs. These describe the PostgreSQL
//! encoding registry independently of the encodings the server can store.

// Indexed by the PostgreSQL 18 encoding ID.
const ENCODING_NAMES: &[&str] = &[
    "SQL_ASCII",
    "EUC_JP",
    "EUC_CN",
    "EUC_KR",
    "EUC_TW",
    "EUC_JIS_2004",
    "UTF8",
    "MULE_INTERNAL",
    "LATIN1",
    "LATIN2",
    "LATIN3",
    "LATIN4",
    "LATIN5",
    "LATIN6",
    "LATIN7",
    "LATIN8",
    "LATIN9",
    "LATIN10",
    "WIN1256",
    "WIN1258",
    "WIN866",
    "WIN874",
    "KOI8R",
    "WIN1251",
    "WIN1252",
    "ISO_8859_5",
    "ISO_8859_6",
    "ISO_8859_7",
    "ISO_8859_8",
    "WIN1250",
    "WIN1253",
    "WIN1254",
    "WIN1255",
    "WIN1257",
    "KOI8U",
    "SJIS",
    "BIG5",
    "GBK",
    "UHC",
    "GB18030",
    "JOHAB",
    "SHIFT_JIS_2004",
];

pub(crate) fn postgres_encoding_name(id: i64) -> &'static str {
    usize::try_from(id)
        .ok()
        .and_then(|id| ENCODING_NAMES.get(id).copied())
        .unwrap_or("")
}

fn encoding_name_bytes(name: &str) -> impl Iterator<Item = u8> + '_ {
    name.bytes()
        .filter(u8::is_ascii_alphanumeric)
        .map(|byte| byte.to_ascii_lowercase())
}

pub(crate) fn postgres_encoding_id(name: &str) -> i64 {
    let normalized = encoding_name_bytes(name)
        .map(char::from)
        .collect::<String>();
    // Lookup ignores punctuation and ASCII case. Alias spellings follow the
    // PostgreSQL 18 encnames registry.
    let canonical = match normalized.as_str() {
        "unicode" => "utf8",
        "iso88591" => "latin1",
        "iso88592" => "latin2",
        "iso88593" => "latin3",
        "iso88594" => "latin4",
        "iso88599" => "latin5",
        "iso885910" => "latin6",
        "iso885913" => "latin7",
        "iso885914" => "latin8",
        "iso885915" => "latin9",
        "iso885916" => "latin10",
        "windows1250" => "win1250",
        "win" | "windows1251" => "win1251",
        "windows1252" => "win1252",
        "windows1253" => "win1253",
        "windows1254" => "win1254",
        "windows1255" => "win1255",
        "windows1256" => "win1256",
        "windows1257" => "win1257",
        "abc" | "tcvn" | "tcvn5712" | "vscii" | "windows1258" => "win1258",
        "alt" | "windows866" => "win866",
        "windows874" => "win874",
        "koi8" => "koi8r",
        "shiftjis" | "mskanji" | "win932" | "windows932" => "sjis",
        "win936" | "windows936" => "gbk",
        "win949" | "windows949" => "uhc",
        "win950" | "windows950" => "big5",
        _ => normalized.as_str(),
    };
    ENCODING_NAMES
        .iter()
        .position(|name| encoding_name_bytes(name).eq(canonical.bytes()))
        .map_or(-1, |id| id as i64)
}

/// Count characters using the PostgreSQL 18 encoding verifiers. Some client
/// encodings validate framing without checking that a character has a
/// Unicode mapping, so conversion would reject data PostgreSQL counts.
pub(crate) fn postgres_encoded_length(bytes: &[u8], source: &str) -> crate::Result<usize> {
    let id = postgres_encoding_id(source);
    let encoding = postgres_encoding_name(id);
    let framing = match encoding {
        "" => {
            return Err(crate::SqlError::invalid_parameter_value(format!(
                "invalid encoding name \"{source}\""
            )));
        }
        "UTF8" => Framing::Utf8,
        "EUC_JP" | "EUC_JIS_2004" => Framing::EucJp,
        "EUC_CN" => Framing::EucCn,
        "EUC_KR" => Framing::EucKr,
        "EUC_TW" => Framing::EucTw,
        "JOHAB" => Framing::Johab,
        "MULE_INTERNAL" => Framing::Mule,
        "SJIS" | "SHIFT_JIS_2004" => Framing::ShiftJis,
        "BIG5" | "GBK" | "UHC" => Framing::DoubleByte,
        "GB18030" => Framing::Gb18030,
        _ if matches!(id, 0 | 8..=34) => Framing::SingleByte,
        _ => {
            return Err(crate::SqlError::Unsupported(format!(
                "character framing for encoding \"{encoding}\" is not supported"
            )));
        }
    };
    if framing == Framing::SingleByte {
        return if bytes.contains(&0) {
            Err(invalid_encoded_character(encoding, &[0]))
        } else {
            Ok(bytes.len())
        };
    }

    let mut remaining = bytes;
    let mut length = 0;
    while let Some(&lead) = remaining.first() {
        let width = framing.width(lead, remaining.get(1).copied());
        let Some(character) = remaining
            .get(..width)
            .filter(|character| framing.valid_character(character))
        else {
            return Err(invalid_encoded_character(
                encoding,
                &remaining[..width.min(remaining.len())],
            ));
        };
        remaining = &remaining[character.len()..];
        length += 1;
    }
    Ok(length)
}

fn invalid_encoded_character(encoding: &str, bytes: &[u8]) -> crate::SqlError {
    let bytes = bytes
        .iter()
        .map(|byte| format!("0x{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ");
    crate::SqlError::data_exception(
        "22021",
        format!("invalid byte sequence for encoding \"{encoding}\": {bytes}"),
        None,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Framing {
    SingleByte,
    Utf8,
    EucJp,
    EucCn,
    EucKr,
    EucTw,
    Johab,
    Mule,
    ShiftJis,
    DoubleByte,
    Gb18030,
}

impl Framing {
    // PostgreSQL uses the expected width even for invalid lead bytes when
    // reporting the offending sequence, capped at the remaining input.
    fn width(self, lead: u8, next: Option<u8>) -> usize {
        if lead.is_ascii() {
            return 1;
        }
        match self {
            Self::SingleByte => 1,
            Self::Utf8 => match lead {
                0xc0..=0xdf => 2,
                0xe0..=0xef => 3,
                0xf0..=0xf7 => 4,
                _ => 1,
            },
            Self::EucTw if lead == 0x8e => 4,
            Self::EucCn if lead == 0x8e => 3,
            Self::EucJp | Self::EucCn | Self::EucKr | Self::EucTw | Self::Johab if lead == 0x8f => {
                3
            }
            Self::Mule => match lead {
                0x81..=0x8d => 2,
                0x90..=0x9b => 3,
                0x9c..=0x9d => 4,
                _ => 1,
            },
            Self::ShiftJis if (0xa1..=0xdf).contains(&lead) => 1,
            Self::Gb18030 if next.is_some_and(|byte| byte.is_ascii_digit()) => 4,
            _ => 2,
        }
    }

    fn valid_character(self, bytes: &[u8]) -> bool {
        let lead = bytes[0];
        if lead.is_ascii() {
            return lead != 0;
        }
        let euc_byte = |byte: &u8| (0xa1..=0xfe).contains(byte);
        match self {
            Self::SingleByte => true,
            Self::Utf8 => std::str::from_utf8(bytes).is_ok(),
            Self::EucJp => match bytes {
                [0x8e, 0xa1..=0xdf] => true,
                [0x8f, rest @ ..] => rest.iter().all(euc_byte),
                _ => bytes.iter().all(euc_byte),
            },
            Self::EucCn | Self::EucKr => bytes.iter().all(euc_byte),
            Self::EucTw => match bytes {
                [0x8e, 0xa1..=0xa7, rest @ ..] => rest.iter().all(euc_byte),
                [0x8e | 0x8f, ..] => false,
                [_, trail] => euc_byte(trail),
                _ => false,
            },
            Self::Johab => bytes[1..].iter().all(euc_byte),
            Self::Mule => bytes[1..].iter().all(|byte| !byte.is_ascii()),
            Self::ShiftJis => matches!(
                bytes,
                [0xa1..=0xdf] | [0x81..=0x9f | 0xe0..=0xfc, 0x40..=0x7e | 0x80..=0xfc]
            ),
            Self::DoubleByte => bytes != [0x8d, b' '] && !bytes.contains(&0),
            Self::Gb18030 => matches!(
                bytes,
                [0x81..=0xfe, 0x40..=0x7e | 0x80..=0xfe]
                    | [0x81..=0xfe, b'0'..=b'9', 0x81..=0xfe, b'0'..=b'9']
            ),
        }
    }
}
