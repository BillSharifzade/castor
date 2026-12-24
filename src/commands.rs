//! Mapping from Redis commands to replicated commands, queries and local replies.

use bytes::Bytes;

use crate::kv::{KvCommand, KvQuery, KvReply, SetCond};
use crate::resp;

/// What to do with a parsed command.
#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    /// Answered locally; the bytes are a complete RESP reply.
    Local(Vec<u8>),
    /// Replicate through the log.
    Write(KvCommand),
    /// Read at a linearizable point.
    Read(KvQuery),
    /// Report node status.
    Info,
    /// Reply `+OK` and close.
    Quit,
}

fn err(msg: &str) -> Action {
    let mut out = Vec::new();
    resp::error(&mut out, msg);
    Action::Local(out)
}

fn arity(name: &str) -> Action {
    err(&format!(
        "ERR wrong number of arguments for '{name}' command"
    ))
}

fn not_int() -> Action {
    err("ERR value is not an integer or out of range")
}

fn parse_i64(b: &[u8]) -> Option<i64> {
    let digits = b.strip_prefix(b"-").unwrap_or(b);
    if digits.is_empty()
        || (digits.len() > 1 && digits.first() == Some(&b'0'))
        || !digits.iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// Interpret one request. `args[0]` is the command name.
pub fn interpret(args: &[Bytes]) -> Action {
    let Some((name, rest)) = args.split_first() else {
        return Action::Local(Vec::new());
    };
    let upper = name.to_ascii_uppercase();
    let lower = String::from_utf8_lossy(&name.to_ascii_lowercase()).into_owned();
    match (upper.as_slice(), rest) {
        (b"PING", []) => {
            let mut o = Vec::new();
            resp::simple(&mut o, "PONG");
            Action::Local(o)
        }
        (b"PING", [msg]) => {
            let mut o = Vec::new();
            resp::bulk(&mut o, msg);
            Action::Local(o)
        }
        (b"ECHO", [msg]) => {
            let mut o = Vec::new();
            resp::bulk(&mut o, msg);
            Action::Local(o)
        }
        (b"QUIT", _) => Action::Quit,
        (b"INFO", _) => Action::Info,
        (b"GET", [k]) => Action::Read(KvQuery::Get(k.clone())),
        (b"MGET", keys) if !keys.is_empty() => Action::Read(KvQuery::MGet(keys.to_vec())),
        (b"EXISTS", keys) if !keys.is_empty() => Action::Read(KvQuery::Exists(keys.to_vec())),
        (b"DBSIZE", []) => Action::Read(KvQuery::DbSize),
        (b"SET", [k, v, opts @ ..]) => parse_set(k, v, opts),
        (b"DEL", keys) if !keys.is_empty() => Action::Write(KvCommand::Del(keys.to_vec())),
        (b"INCR", [k]) => Action::Write(KvCommand::Incr {
            key: k.clone(),
            by: 1,
        }),
        (b"DECR", [k]) => Action::Write(KvCommand::Incr {
            key: k.clone(),
            by: -1,
        }),
        (b"INCRBY", [k, n]) => match parse_i64(n) {
            Some(by) => Action::Write(KvCommand::Incr { key: k.clone(), by }),
            None => not_int(),
        },
        (b"DECRBY", [k, n]) => match parse_i64(n).and_then(i64::checked_neg) {
            Some(by) => Action::Write(KvCommand::Incr { key: k.clone(), by }),
            None => not_int(),
        },
        (b"MSET", kv) if !kv.is_empty() && kv.len() % 2 == 0 => Action::Write(KvCommand::MSet(
            kv.as_chunks::<2>()
                .0
                .iter()
                .map(|[k, v]| (k.clone(), v.clone()))
                .collect(),
        )),
        (b"SELECT", [db]) if db.as_ref() == b"0" => ok(),
        (b"SELECT", [_]) => err("ERR DB index is out of range"),
        (b"CLIENT", _) => ok(),
        (b"COMMAND", _) => {
            let mut o = Vec::new();
            resp::array_header(&mut o, 0);
            Action::Local(o)
        }
        (b"CONFIG", [sub, ..]) if sub.eq_ignore_ascii_case(b"GET") => {
            let mut o = Vec::new();
            resp::array_header(&mut o, 0);
            Action::Local(o)
        }
        (b"CONFIG", _) => err("ERR CONFIG is not supported"),
        (b"HELLO", []) => hello(),
        (b"HELLO", [v, ..]) if v.as_ref() == b"2" => hello(),
        (b"HELLO", _) => err("NOPROTO this server speaks RESP2 only"),
        (
            b"SET" | b"GET" | b"MGET" | b"EXISTS" | b"DEL" | b"INCR" | b"DECR" | b"INCRBY"
            | b"DECRBY" | b"MSET" | b"ECHO" | b"PING" | b"DBSIZE",
            _,
        ) => arity(&lower),
        (
            b"EXPIRE" | b"PEXPIRE" | b"TTL" | b"PTTL" | b"SETEX" | b"PSETEX" | b"GETEX"
            | b"EXPIREAT",
            _,
        ) => err("ERR key expiry is not supported"),
        _ => {
            let shown: Vec<String> = rest
                .iter()
                .take(3)
                .map(|a| {
                    format!(
                        "'{}'",
                        String::from_utf8_lossy(a)
                            .chars()
                            .take(32)
                            .collect::<String>()
                    )
                })
                .collect();
            err(&format!(
                "ERR unknown command '{}', with args beginning with: {}",
                lower.chars().take(64).collect::<String>(),
                shown.join(" ")
            ))
        }
    }
}

fn ok() -> Action {
    let mut o = Vec::new();
    resp::simple(&mut o, "OK");
    Action::Local(o)
}

fn hello() -> Action {
    let mut o = Vec::new();
    resp::array_header(&mut o, 8);
    resp::bulk(&mut o, b"server");
    resp::bulk(&mut o, b"castor");
    resp::bulk(&mut o, b"version");
    resp::bulk(&mut o, env!("CARGO_PKG_VERSION").as_bytes());
    resp::bulk(&mut o, b"proto");
    resp::int(&mut o, 2);
    resp::bulk(&mut o, b"mode");
    resp::bulk(&mut o, b"standalone");
    Action::Local(o)
}

fn parse_set(key: &Bytes, value: &Bytes, opts: &[Bytes]) -> Action {
    let mut cond = SetCond::Always;
    for o in opts {
        let o = o.to_ascii_uppercase();
        match o.as_slice() {
            b"NX" if cond == SetCond::Always => cond = SetCond::IfAbsent,
            b"XX" if cond == SetCond::Always => cond = SetCond::IfPresent,
            b"NX" | b"XX" => return err("ERR syntax error"),
            b"EX" | b"PX" | b"EXAT" | b"PXAT" | b"KEEPTTL" => {
                return err("ERR key expiry is not supported");
            }
            b"GET" => return err("ERR the GET option of SET is not supported"),
            _ => return err("ERR syntax error"),
        }
    }
    Action::Write(KvCommand::Set {
        key: key.clone(),
        value: value.clone(),
        cond,
    })
}

/// Encode a state machine reply as RESP.
pub fn write_reply(out: &mut Vec<u8>, reply: &KvReply) {
    match reply {
        KvReply::Ok => resp::simple(out, "OK"),
        KvReply::Nil => resp::nil(out),
        KvReply::Int(i) => resp::int(out, *i),
        KvReply::Bulk(b) => resp::bulk(out, b),
        KvReply::Array(items) => {
            resp::array_header(out, items.len());
            for it in items {
                match it {
                    Some(b) => resp::bulk(out, b),
                    None => resp::nil(out),
                }
            }
        }
        KvReply::Error(e) => resp::error(out, e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(line: &str) -> Action {
        let args: Vec<Bytes> = line
            .split(' ')
            .map(|s| Bytes::copy_from_slice(s.as_bytes()))
            .collect();
        interpret(&args)
    }

    fn local(a: Action) -> String {
        match a {
            Action::Local(b) => String::from_utf8_lossy(&b).into_owned(),
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn basics() {
        assert_eq!(local(run("ping")), "+PONG\r\n");
        assert_eq!(local(run("PING hi")), "$2\r\nhi\r\n");
        assert!(matches!(run("get k"), Action::Read(KvQuery::Get(_))));
        assert!(matches!(
            run("SeT k v nx"),
            Action::Write(KvCommand::Set {
                cond: SetCond::IfAbsent,
                ..
            })
        ));
        assert!(matches!(
            run("decrby k 5"),
            Action::Write(KvCommand::Incr { by: -5, .. })
        ));
    }

    #[test]
    fn errors_are_redis_shaped() {
        assert_eq!(
            local(run("get")),
            "-ERR wrong number of arguments for 'get' command\r\n"
        );
        assert_eq!(local(run("set k v nx xx")), "-ERR syntax error\r\n");
        assert_eq!(
            local(run("incrby k abc")),
            "-ERR value is not an integer or out of range\r\n"
        );
        assert_eq!(
            local(run("decrby k -9223372036854775808")),
            "-ERR value is not an integer or out of range\r\n"
        );
        assert!(local(run("set k v ex 10")).starts_with("-ERR key expiry"));
        assert!(local(run("frobnicate a b")).starts_with("-ERR unknown command 'frobnicate'"));
        assert_eq!(
            local(run("mset a")),
            "-ERR wrong number of arguments for 'mset' command\r\n"
        );
    }

    #[test]
    fn long_garbage_command_names_are_truncated_in_the_error() {
        let name = "x".repeat(10_000);
        assert!(local(run(&name)).len() < 300);
    }
}
