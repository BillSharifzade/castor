//! RESP2: an incremental request parser and reply encoders.
//!
//! Requests are arrays of bulk strings or inline commands. Everything is bounded:
//! element count, bulk length, total command size and inline line length. A request
//! that exceeds a bound, or is malformed, is a [`ProtocolError`]; the connection should
//! be closed after sending the error.

use bytes::{Bytes, BytesMut};

/// Bounds applied to every request.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Most elements in one command.
    pub max_args: usize,
    /// Longest single bulk string.
    pub max_bulk: usize,
    /// Most payload bytes in one command.
    pub max_command: usize,
    /// Longest inline command line.
    pub max_inline: usize,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            max_args: 4096,
            max_bulk: 4 * 1024 * 1024,
            max_command: 8 * 1024 * 1024,
            max_inline: 64 * 1024,
        }
    }
}

/// The request violates RESP or a limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtocolError(pub &'static str);

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Protocol error: {}", self.0)
    }
}

impl std::error::Error for ProtocolError {}

/// Longest header line (`*123\r\n`, `$123\r\n`) accepted.
const MAX_HEADER: usize = 24;

fn find_crlf(buf: &[u8], from: usize, limit: usize) -> Result<Option<usize>, ProtocolError> {
    let end = buf.len().min(from.saturating_add(limit));
    let window = buf.get(from..end).unwrap_or_default();
    match window.windows(2).position(|w| w == b"\r\n") {
        Some(p) => Ok(Some(from + p)),
        None if window.len() >= limit => Err(ProtocolError("header line too long")),
        None => Ok(None),
    }
}

fn parse_number(digits: &[u8]) -> Result<i64, ProtocolError> {
    let (neg, rest) = match digits.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, digits),
    };
    if rest.is_empty() || rest.len() > 12 || !rest.iter().all(u8::is_ascii_digit) {
        return Err(ProtocolError("invalid number"));
    }
    let n: i64 = rest.iter().fold(0, |a, &d| a * 10 + i64::from(d - b'0'));
    Ok(if neg { -n } else { n })
}

/// Take one complete command from the front of `buf`, if there is one.
///
/// Returns `Ok(None)` when more bytes are needed (nothing is consumed). An empty vector
/// means an empty line or `*0`, which clients should ignore.
pub fn parse_command(
    buf: &mut BytesMut,
    limits: &Limits,
) -> Result<Option<Vec<Bytes>>, ProtocolError> {
    let Some(&first) = buf.first() else {
        return Ok(None);
    };
    if first != b'*' {
        return parse_inline(buf, limits);
    }
    let Some(eol) = find_crlf(buf, 1, MAX_HEADER)? else {
        return Ok(None);
    };
    let count = parse_number(buf.get(1..eol).unwrap_or_default())?;
    if count <= 0 {
        let _ = buf.split_to(eol + 2);
        return Ok(Some(Vec::new()));
    }
    let count = usize::try_from(count).map_err(|_| ProtocolError("invalid multibulk length"))?;
    if count > limits.max_args {
        return Err(ProtocolError("invalid multibulk length"));
    }
    let mut pos = eol + 2;
    let mut spans: Vec<(usize, usize)> = Vec::with_capacity(count.min(64));
    let mut total = 0usize;
    for _ in 0..count {
        match buf.get(pos) {
            None => return Ok(None),
            Some(b'$') => {}
            Some(_) => return Err(ProtocolError("expected '$'")),
        }
        let Some(eol) = find_crlf(buf, pos + 1, MAX_HEADER)? else {
            return Ok(None);
        };
        let len = parse_number(buf.get(pos + 1..eol).unwrap_or_default())?;
        let len = usize::try_from(len).map_err(|_| ProtocolError("invalid bulk length"))?;
        if len > limits.max_bulk {
            return Err(ProtocolError("invalid bulk length"));
        }
        total += len;
        if total > limits.max_command {
            return Err(ProtocolError("command too large"));
        }
        let start = eol + 2;
        let end = start + len;
        if buf.len() < end + 2 {
            return Ok(None);
        }
        if buf.get(end..end + 2) != Some(b"\r\n") {
            return Err(ProtocolError("bulk string not terminated"));
        }
        spans.push((start, end));
        pos = end + 2;
    }
    let frame = buf.split_to(pos).freeze();
    Ok(Some(
        spans.into_iter().map(|(s, e)| frame.slice(s..e)).collect(),
    ))
}

fn parse_inline(buf: &mut BytesMut, limits: &Limits) -> Result<Option<Vec<Bytes>>, ProtocolError> {
    let Some(nl) = buf
        .iter()
        .take(limits.max_inline + 1)
        .position(|&b| b == b'\n')
    else {
        if buf.len() > limits.max_inline {
            return Err(ProtocolError("too big inline request"));
        }
        return Ok(None);
    };
    let line = buf.split_to(nl + 1).freeze();
    let line = line.strip_suffix(b"\n").unwrap_or(&line);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let args: Vec<Bytes> = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|w| !w.is_empty())
        .map(Bytes::copy_from_slice)
        .collect();
    if args.len() > limits.max_args {
        return Err(ProtocolError("too many arguments"));
    }
    Ok(Some(args))
}

/// `+text\r\n`
pub fn simple(out: &mut Vec<u8>, s: &str) {
    out.push(b'+');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

/// `-text\r\n`. Newlines in `s` are replaced so the reply stays one line.
pub fn error(out: &mut Vec<u8>, s: &str) {
    out.push(b'-');
    out.extend(
        s.bytes()
            .map(|b| if b == b'\r' || b == b'\n' { b' ' } else { b }),
    );
    out.extend_from_slice(b"\r\n");
}

/// `:n\r\n`
pub fn int(out: &mut Vec<u8>, n: i64) {
    out.push(b':');
    out.extend_from_slice(n.to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
}

/// `$len\r\ndata\r\n`
pub fn bulk(out: &mut Vec<u8>, data: &[u8]) {
    out.push(b'$');
    out.extend_from_slice(data.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

/// `$-1\r\n`
pub fn nil(out: &mut Vec<u8>) {
    out.extend_from_slice(b"$-1\r\n");
}

/// `*n\r\n`
pub fn array_header(out: &mut Vec<u8>, n: usize) {
    out.push(b'*');
    out.extend_from_slice(n.to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn parse_all(input: &[u8]) -> Result<Vec<Vec<Bytes>>, ProtocolError> {
        let mut buf = BytesMut::from(input);
        let mut out = Vec::new();
        while let Some(cmd) = parse_command(&mut buf, &Limits::default())? {
            out.push(cmd);
        }
        Ok(out)
    }

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn array_and_inline() {
        let got = parse_all(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\nPING\r\nset  a   b \r\n").unwrap();
        assert_eq!(
            got,
            vec![
                vec![b("GET"), b("k")],
                vec![b("PING")],
                vec![b("set"), b("a"), b("b")]
            ]
        );
    }

    #[test]
    fn binary_safe_bulk() {
        let got = parse_all(b"*1\r\n$4\r\na\r\nb\r\n").unwrap();
        assert_eq!(got, vec![vec![b("a\r\nb")]]);
    }

    #[test]
    fn incomplete_input_consumes_nothing() {
        let full = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
        for cut in 0..full.len() {
            let mut buf = BytesMut::from(&full[..cut]);
            assert_eq!(
                parse_command(&mut buf, &Limits::default()),
                Ok(None),
                "cut at {cut}"
            );
            assert_eq!(buf.len(), cut);
        }
    }

    #[test]
    fn rejects_bad_structure() {
        for bad in [
            &b"*1\r\n+OK\r\n"[..],
            b"*1\r\n$-1\r\n",
            b"*1\r\n$3\r\nabcde\r\n",
            b"*x\r\n",
            b"*99999999999999999999\r\n",
            b"*1\r\n$99999999999\r\n",
            b"*5000\r\n",
            b"*1\r\n$5242881\r\n",
        ] {
            assert!(
                parse_all(bad).is_err(),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn header_without_newline_is_cut_off() {
        let mut buf = BytesMut::from(&b"*1\r\n$"[..]);
        buf.extend_from_slice(&[b'1'; 100]);
        assert!(parse_command(&mut buf, &Limits::default()).is_err());
    }

    #[test]
    fn endless_inline_line_is_cut_off() {
        let mut buf = BytesMut::from(&vec![b'a'; 70_000][..]);
        assert!(parse_command(&mut buf, &Limits::default()).is_err());
    }

    #[test]
    fn total_command_size_is_bounded() {
        let l = Limits {
            max_command: 10,
            ..Limits::default()
        };
        let mut buf = BytesMut::from(&b"*2\r\n$6\r\naaaaaa\r\n$6\r\nbbbbbb\r\n"[..]);
        assert_eq!(
            parse_command(&mut buf, &l),
            Err(ProtocolError("command too large"))
        );
    }

    #[test]
    fn empty_array_is_skipped_not_an_error() {
        assert_eq!(
            parse_all(b"*0\r\n*-1\r\n\r\n").unwrap(),
            vec![Vec::<Bytes>::new(); 3]
        );
    }

    proptest! {
        #[test]
        fn arbitrary_bytes_never_panic_and_always_terminate(data in proptest::collection::vec(any::<u8>(), 0..2048)) {
            let mut buf = BytesMut::from(&data[..]);
            let mut rounds = 0;
            while let Ok(Some(_)) = parse_command(&mut buf, &Limits::default()) {
                rounds += 1;
                prop_assert!(rounds <= data.len() + 1);
            }
        }

        #[test]
        fn encoded_commands_parse_back(args in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..40), 1..8)) {
            let mut wire = Vec::new();
            array_header(&mut wire, args.len());
            for a in &args { bulk(&mut wire, a); }
            let got = parse_all(&wire).unwrap();
            let want: Vec<Bytes> = args.iter().map(|a| Bytes::copy_from_slice(a)).collect();
            prop_assert_eq!(got, vec![want]);
        }

        #[test]
        fn split_at_any_point_gives_the_same_commands(args in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..20), 1..5), cut in any::<usize>()) {
            let mut wire = Vec::new();
            array_header(&mut wire, args.len());
            for a in &args { bulk(&mut wire, a); }
            let cut = cut % (wire.len() + 1);
            let mut buf = BytesMut::from(&wire[..cut]);
            let first = parse_command(&mut buf, &Limits::default()).unwrap();
            buf.extend_from_slice(&wire[cut..]);
            let got = match first { Some(c) => c, None => parse_command(&mut buf, &Limits::default()).unwrap().unwrap() };
            let want: Vec<Bytes> = args.iter().map(|a| Bytes::copy_from_slice(a)).collect();
            prop_assert_eq!(got, want);
        }
    }
}
