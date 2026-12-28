//! RESP2, the Redis wire protocol: reads client commands and writes replies.

pub const MAX_ARGS: usize = 1024;
pub const MAX_BULK: usize = 1024 * 1024;
/// Bounds how much unread input one connection can make the server hold.
pub const MAX_COMMAND: usize = 2 * MAX_BULK;

/// After one of these the stream position is unknown, so the connection must close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolError {
    ExpectedArray,
    ExpectedBulk,
    BadLength,
    TooLarge,
    MissingNewline,
}

impl ProtocolError {
    pub fn message(self) -> &'static str {
        match self {
            Self::ExpectedArray => "ERR Protocol error: expected '*'",
            Self::ExpectedBulk => "ERR Protocol error: expected '$'",
            Self::BadLength => "ERR Protocol error: invalid length",
            Self::TooLarge => "ERR Protocol error: command too large",
            Self::MissingNewline => "ERR Protocol error: missing line ending",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Parsed<'a> {
    pub args: Vec<&'a [u8]>,
    /// Bytes of input this command took.
    pub used: usize,
}

/// Reads one command from the front of `buf`. `Ok(None)` means more input is needed.
pub fn parse(buf: &[u8]) -> Result<Option<Parsed<'_>>, ProtocolError> {
    let Some((count, mut at)) = length(buf, 0, b'*', ProtocolError::ExpectedArray)? else {
        return Ok(None);
    };
    if count > MAX_ARGS {
        return Err(ProtocolError::TooLarge);
    }
    let mut args = Vec::with_capacity(count);
    let mut total = 0;
    for _ in 0..count {
        let Some((len, start)) = length(buf, at, b'$', ProtocolError::ExpectedBulk)? else {
            return Ok(None);
        };
        total += len;
        if len > MAX_BULK || total > MAX_COMMAND {
            return Err(ProtocolError::TooLarge);
        }
        let end = start + len;
        let Some(newline) = buf.get(end..end + 2) else {
            return Ok(None);
        };
        if newline != b"\r\n" {
            return Err(ProtocolError::MissingNewline);
        }
        args.push(&buf[start..end]);
        at = end + 2;
    }
    Ok(Some(Parsed { args, used: at }))
}

/// Reads `<marker><digits>\r\n` at `at`. Returns the number and the position after it.
fn length(
    buf: &[u8],
    at: usize,
    marker: u8,
    wrong_marker: ProtocolError,
) -> Result<Option<(usize, usize)>, ProtocolError> {
    const MAX_DIGITS: usize = 8;
    match buf.get(at) {
        None => return Ok(None),
        Some(&first) if first != marker => return Err(wrong_marker),
        Some(_) => {}
    }
    let digits = at + 1;
    let mut value = 0;
    for i in digits..=digits + MAX_DIGITS {
        match buf.get(i) {
            None => return Ok(None),
            Some(&d @ b'0'..=b'9') => value = value * 10 + usize::from(d - b'0'),
            Some(b'\r') if i > digits => {
                return match buf.get(i + 1) {
                    None => Ok(None),
                    Some(b'\n') => Ok(Some((value, i + 2))),
                    Some(_) => Err(ProtocolError::BadLength),
                };
            }
            Some(_) => return Err(ProtocolError::BadLength),
        }
    }
    Err(ProtocolError::BadLength)
}

/// `text` must not contain a line break, which is why it cannot be built from client input.
pub fn simple(out: &mut Vec<u8>, text: &'static str) {
    line(out, b'+', text.as_bytes());
}

pub fn error(out: &mut Vec<u8>, text: &'static str) {
    line(out, b'-', text.as_bytes());
}

pub fn integer(out: &mut Vec<u8>, value: i64) {
    line(out, b':', value.to_string().as_bytes());
}

pub fn array(out: &mut Vec<u8>, len: usize) {
    line(out, b'*', len.to_string().as_bytes());
}

pub fn nil(out: &mut Vec<u8>) {
    out.extend_from_slice(b"$-1\r\n");
}

pub fn bulk(out: &mut Vec<u8>, value: &[u8]) {
    bulk_pieces(out, value.len(), [value]);
}

/// Writes one value that is stored in several pieces, `len` bytes in total.
pub fn bulk_pieces<'a>(out: &mut Vec<u8>, len: usize, pieces: impl IntoIterator<Item = &'a [u8]>) {
    line(out, b'$', len.to_string().as_bytes());
    out.reserve(len + 2);
    pieces
        .into_iter()
        .for_each(|piece| out.extend_from_slice(piece));
    out.extend_from_slice(b"\r\n");
}

fn line(out: &mut Vec<u8>, marker: u8, body: &[u8]) {
    out.push(marker);
    out.extend_from_slice(body);
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn rejects_bad_input() {
        for (input, expected) in [
            (&b"PING\r\n"[..], ProtocolError::ExpectedArray),
            (b"*1\r\n+PING\r\n", ProtocolError::ExpectedBulk),
            (b"*\r\n", ProtocolError::BadLength),
            (b"*-1\r\n", ProtocolError::BadLength),
            (b"*1\rX", ProtocolError::BadLength),
            (b"*123456789", ProtocolError::BadLength),
            (b"*1025\r\n", ProtocolError::TooLarge),
            (b"*1\r\n$1048577\r\n", ProtocolError::TooLarge),
            (b"*1\r\n$4\r\nPINGxx", ProtocolError::MissingNewline),
        ] {
            assert_eq!(parse(input), Err(expected), "{}", input.escape_ascii());
        }
    }

    #[test]
    fn total_command_size_is_limited() {
        let big = vec![b'x'; MAX_BULK];
        let mut input = Vec::new();
        array(&mut input, 3);
        bulk(&mut input, &big);
        bulk(&mut input, &big);
        input.extend_from_slice(b"$1\r\n");
        assert_eq!(parse(&input), Err(ProtocolError::TooLarge));
    }

    proptest! {
        #[test]
        fn any_command_round_trips_and_every_prefix_asks_for_more(
            args in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 0..6),
            next in prop::collection::vec(any::<u8>(), 0..20),
        ) {
            let mut input = Vec::new();
            array(&mut input, args.len());
            args.iter().for_each(|arg| bulk(&mut input, arg));
            for cut in 0..input.len() {
                prop_assert_eq!(parse(&input[..cut]), Ok(None));
            }
            let used = input.len();
            input.extend_from_slice(&next);
            let parsed = parse(&input).unwrap().unwrap();
            prop_assert_eq!(parsed.used, used);
            prop_assert_eq!(parsed.args, args);
        }
    }
}
