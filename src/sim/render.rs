//! Draws a recorded run as a timeline, in the terminal and as an SVG.

use std::fmt::Write as _;

use super::net::Partition;
use super::trace::{OpKind, Trace, TraceKind};
use super::world::Outcome;
use crate::raft::{Role, Term};

const ACCENT_RGB: (u8, u8, u8) = (0xf2, 0xcc, 0x4d);
const ACCENT: &str = "#f2cc4d";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Down,
    Role(Role),
}

#[derive(Clone, Copy, Debug)]
struct Span {
    from: u64,
    to: u64,
    state: State,
    term: Term,
}

struct Model {
    end: u64,
    spans: Vec<Vec<Span>>,
    partitions: Vec<(u64, u64, Partition)>,
    commits: Vec<(u64, u64)>,
    ops: Vec<(u64, OpKind)>,
    crashes: Vec<(usize, u64, bool)>,
    violation: Option<(u64, String)>,
}

fn build(trace: &Trace) -> Model {
    let n = trace.nodes;
    let end = trace.end_us.max(1);
    let mut cur: Vec<(u64, State, Term)> = vec![(0, State::Role(Role::Follower), 0); n];
    let mut spans: Vec<Vec<Span>> = vec![Vec::new(); n];
    let mut m = Model {
        end,
        spans: Vec::new(),
        partitions: Vec::new(),
        commits: Vec::new(),
        ops: Vec::new(),
        crashes: Vec::new(),
        violation: None,
    };
    let mut open_partition: Option<(u64, Partition)> = None;
    let switch = |spans: &mut Vec<Vec<Span>>,
                  cur: &mut Vec<(u64, State, Term)>,
                  node: usize,
                  at: u64,
                  state: State,
                  term: Term| {
        if let (Some(c), Some(s)) = (cur.get_mut(node), spans.get_mut(node)) {
            if at > c.0 {
                s.push(Span {
                    from: c.0,
                    to: at,
                    state: c.1,
                    term: c.2,
                });
            }
            *c = (at, state, term);
        }
    };
    for (at, kind) in &trace.events {
        match kind {
            TraceKind::Role { node, role, term } => {
                switch(&mut spans, &mut cur, *node, *at, State::Role(*role), *term)
            }
            TraceKind::Crash { node, torn } => {
                let term = cur.get(*node).map_or(0, |c| c.2);
                switch(&mut spans, &mut cur, *node, *at, State::Down, term);
                m.crashes.push((*node, *at, *torn));
            }
            TraceKind::Restart { node } => {
                let term = cur.get(*node).map_or(0, |c| c.2);
                switch(
                    &mut spans,
                    &mut cur,
                    *node,
                    *at,
                    State::Role(Role::Follower),
                    term,
                );
            }
            TraceKind::Partition(p) => {
                if let Some((from, old)) = open_partition.take() {
                    m.partitions.push((from, *at, old));
                }
                open_partition = Some((*at, p.clone()));
            }
            TraceKind::Heal => {
                if let Some((from, old)) = open_partition.take() {
                    m.partitions.push((from, *at, old));
                }
            }
            TraceKind::Commit { index } => m.commits.push((*at, *index)),
            TraceKind::Op(k) => m.ops.push((*at, *k)),
            TraceKind::Violation(text) => m.violation = Some((*at, text.clone())),
        }
    }
    if let Some((from, p)) = open_partition {
        m.partitions.push((from, end, p));
    }
    for node in 0..n {
        let (from, state, term) = cur.get(node).copied().unwrap_or((0, State::Down, 0));
        if let Some(s) = spans.get_mut(node)
            && end > from
        {
            s.push(Span {
                from,
                to: end,
                state,
                term,
            });
        }
    }
    m.spans = spans;
    m
}

fn describe_partition(p: &Partition, nodes: usize) -> String {
    if !p.groups.is_empty() {
        let mut ids: Vec<u8> = p.groups.clone();
        ids.sort_unstable();
        ids.dedup();
        let parts: Vec<String> = ids
            .iter()
            .map(|g| {
                let members: Vec<String> = (0..nodes)
                    .filter(|&i| p.groups.get(i) == Some(g))
                    .map(|i| (i + 1).to_string())
                    .collect();
                format!("{{{}}}", members.join(" "))
            })
            .collect();
        return parts.join("|");
    }
    let cuts: Vec<String> = p
        .cut
        .iter()
        .map(|&(a, b)| format!("{}>{}", a + 1, b + 1))
        .collect();
    format!("cut {}", cuts.join(" "))
}

fn rank(s: State) -> u8 {
    match s {
        State::Role(Role::Leader) => 5,
        State::Down => 4,
        State::Role(Role::Candidate) => 3,
        State::Role(Role::PreCandidate) => 2,
        State::Role(Role::Follower) => 1,
    }
}

fn fmt_secs(us: u64) -> String {
    format!("{:.1} s", us as f64 / 1e6)
}

struct Paint {
    color: bool,
}

impl Paint {
    fn accent(&self, s: &str) -> String {
        if self.color {
            format!(
                "\x1b[38;2;{};{};{}m{s}\x1b[0m",
                ACCENT_RGB.0, ACCENT_RGB.1, ACCENT_RGB.2
            )
        } else {
            s.to_owned()
        }
    }
    fn dim(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[38;5;243m{s}\x1b[0m")
        } else {
            s.to_owned()
        }
    }
    fn bold(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[1m{s}\x1b[0m")
        } else {
            s.to_owned()
        }
    }
}

/// Draw the run for a terminal. `width` is the number of time columns.
pub fn terminal(outcome: &Outcome, width: usize, color: bool) -> String {
    let p = Paint { color };
    let t = &outcome.trace;
    let m = build(t);
    let cols = width.clamp(40, 400);
    let col_us = m.end.div_ceil(cols as u64).max(1);
    let col_of = |at: u64| ((at / col_us) as usize).min(cols - 1);
    let mut out = String::new();

    let st = &outcome.stats;
    let _ = writeln!(
        out,
        "{}  seed {}   {} nodes   {} virtual   {} events",
        p.bold("castor sim"),
        t.seed,
        t.nodes,
        fmt_secs(m.end),
        st.events
    );
    out.push('\n');

    let gutter = "  ";
    let label = |s: &str| format!("{gutter}{s:<7}");

    // Axis.
    let mut axis = vec![' '; cols];
    let step_s = if m.end > 40_000_000 {
        10
    } else if m.end > 15_000_000 {
        5
    } else {
        2
    };
    let mut sec = 0u64;
    while sec * 1_000_000 < m.end {
        let c = col_of(sec * 1_000_000);
        for (k, ch) in format!("{sec}s").chars().enumerate() {
            if let Some(x) = axis.get_mut(c + k) {
                *x = ch;
            }
        }
        sec += step_s;
    }
    let _ = writeln!(
        out,
        "{}{}",
        label(""),
        p.dim(&axis.iter().collect::<String>())
    );
    let rule: String = (0..cols)
        .map(|c| {
            if col_of(c as u64 * col_us) % 10 == 0 {
                '┬'
            } else {
                '─'
            }
        })
        .collect();
    let _ = writeln!(out, "{}{}", label(""), p.dim(&rule));

    // Node rows.
    for (node, spans) in m.spans.iter().enumerate() {
        let mut cells = vec![(0u8, State::Role(Role::Follower)); cols];
        for s in spans {
            let (a, b) = (col_of(s.from), col_of(s.to.saturating_sub(1)));
            for c in a..=b {
                if let Some(cell) = cells.get_mut(c)
                    && rank(s.state) >= cell.0
                {
                    *cell = (rank(s.state), s.state);
                }
            }
        }
        let mut line = String::new();
        for (c, &(_, state)) in cells.iter().enumerate() {
            let crashed_here = m
                .crashes
                .iter()
                .any(|&(n, at, _)| n == node && col_of(at) == c);
            let glyph = match state {
                State::Role(Role::Leader) => p.accent("█"),
                State::Role(Role::Candidate) => "▅".to_owned(),
                State::Role(Role::PreCandidate) => p.dim("▃"),
                State::Role(Role::Follower) => p.dim("▁"),
                State::Down => p.dim(if crashed_here { "×" } else { " " }),
            };
            if crashed_here && state != State::Down {
                line.push_str(&p.bold("×"));
            } else {
                line.push_str(&glyph);
            }
        }
        let _ = writeln!(out, "{}{}", label(&format!("n{}", node + 1)), line);
    }
    out.push('\n');

    // Who led, and the term numbers.
    let mut leader_row = vec![None::<char>; cols];
    let mut term_row = vec![' '; cols];
    let mut max_term_seen = 0;
    for (node, spans) in m.spans.iter().enumerate() {
        for s in spans {
            if s.state == State::Role(Role::Leader) {
                let (a, b) = (col_of(s.from), col_of(s.to.saturating_sub(1)));
                for c in a..=b {
                    if let Some(x) = leader_row.get_mut(c) {
                        *x = char::from_digit(node as u32 + 1, 10).or(Some('*'));
                    }
                }
            }
        }
    }
    let mut elections: Vec<(u64, Term)> = Vec::new();
    for spans in &m.spans {
        for s in spans {
            if s.state == State::Role(Role::Leader) {
                elections.push((s.from, s.term));
            }
        }
    }
    elections.sort_unstable();
    for (at, term) in elections {
        if term <= max_term_seen {
            continue;
        }
        max_term_seen = term;
        let c = col_of(at);
        let text = format!("t{term}");
        if term_row
            .get(c..c + text.len())
            .is_some_and(|w| w.iter().all(|&ch| ch == ' '))
        {
            for (k, ch) in text.chars().enumerate() {
                if let Some(x) = term_row.get_mut(c + k) {
                    *x = ch;
                }
            }
        }
    }
    let leader_line: String = leader_row
        .iter()
        .map(|c| c.map_or(p.dim("·"), |d| p.accent(&d.to_string())))
        .collect();
    let _ = writeln!(out, "{}{}", label("leader"), leader_line);
    let _ = writeln!(
        out,
        "{}{}",
        label("term"),
        p.dim(&term_row.iter().collect::<String>())
    );

    // Network.
    let mut net_row = vec![' '; cols];
    for (from, to, part) in &m.partitions {
        let (a, b) = (col_of(*from), col_of(to.saturating_sub(1)));
        for x in net_row.iter_mut().take(b + 1).skip(a) {
            *x = '░';
        }
        let text = describe_partition(part, t.nodes);
        if b + 1 - a > text.chars().count() + 1 {
            for (k, ch) in text.chars().enumerate() {
                if let Some(x) = net_row.get_mut(a + 1 + k) {
                    *x = ch;
                }
            }
        }
    }
    let _ = writeln!(
        out,
        "{}{}",
        label("net"),
        p.dim(&net_row.iter().collect::<String>())
    );

    // Commit progress and client operations as sparklines.
    let spark = |counts: &[u64]| -> String {
        let max = counts.iter().copied().max().unwrap_or(0).max(1);
        counts
            .iter()
            .map(|&c| {
                if c == 0 {
                    ' '
                } else {
                    let level = (c * 7).div_ceil(max).clamp(1, 8) as usize;
                    ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█']
                        .get(level - 1)
                        .copied()
                        .unwrap_or('█')
                }
            })
            .collect()
    };
    let mut commit_rate = vec![0u64; cols];
    let mut last = 0;
    for &(at, idx) in &m.commits {
        if let Some(x) = commit_rate.get_mut(col_of(at)) {
            *x += idx.saturating_sub(last);
        }
        last = idx;
    }
    let mut ok = vec![0u64; cols];
    let mut lost = vec![' '; cols];
    for &(at, k) in &m.ops {
        match k {
            OpKind::Ok => {
                if let Some(x) = ok.get_mut(col_of(at)) {
                    *x += 1;
                }
            }
            OpKind::Unknown => {
                if let Some(x) = lost.get_mut(col_of(at)) {
                    *x = '!';
                }
            }
            OpKind::Redirected => {}
        }
    }
    let _ = writeln!(out, "{}{}", label("commit"), p.dim(&spark(&commit_rate)));
    let _ = writeln!(out, "{}{}", label("acked"), p.dim(&spark(&ok)));
    let _ = writeln!(
        out,
        "{}{}",
        label("timeout"),
        p.dim(&lost.iter().collect::<String>())
    );
    out.push('\n');

    // Legend and verdict.
    let _ = writeln!(
        out,
        "{}{}",
        label(""),
        p.dim(&format!(
            "{} leader  ▅ candidate  ▃ pre-candidate  ▁ follower  × crash  ░ partition  ! timed-out request",
            "█"
        ))
    );
    let _ = writeln!(
        out,
        "{}{}",
        label(""),
        p.dim(&format!(
            "{} crashes ({} process kills, {} with a torn or lost tail)   {} partitions   {} elections   {} commits   {} snapshots",
            st.crashes, st.kills, st.torn_writes, st.partitions, st.elections, st.max_commit, st.snapshots
        ))
    );
    let _ = writeln!(
        out,
        "{}{}",
        label(""),
        p.dim(&format!(
            "{} requests acked, {} redirected, {} unknown   {} messages ({} lost)",
            st.ops_ok, st.ops_redirected, st.ops_unknown, st.messages, st.messages_lost
        ))
    );
    out.push('\n');
    match &outcome.violation {
        None => {
            let check = if st.check_unknown {
                "checker ran out of budget".to_owned()
            } else {
                format!(
                    "linearizable ({} operations, {} search steps)",
                    st.history_ops, st.check_steps
                )
            };
            let _ = writeln!(
                out,
                "{}{} {}",
                label(""),
                p.accent("no violation"),
                p.dim(&check)
            );
        }
        Some(v) => {
            let _ = writeln!(
                out,
                "{}{} at {}",
                label(""),
                p.accent(&p.bold(&format!("VIOLATION: {}", v.kind.name()))),
                fmt_secs(v.at_us)
            );
            for line in v.detail.lines() {
                let _ = writeln!(out, "{}{}", label(""), line);
            }
        }
    }
    out
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Draw the run as a standalone SVG.
pub fn svg(outcome: &Outcome) -> String {
    let t = &outcome.trace;
    let m = build(t);
    let st = &outcome.stats;
    let (w, left, right) = (1200.0_f64, 92.0_f64, 28.0_f64);
    let plot = w - left - right;
    let x = |at: u64| left + plot * at as f64 / m.end as f64;
    let row_h = 30.0;
    let top = 92.0;
    let n = t.nodes;
    let nodes_bottom = top + row_h * n as f64;
    let net_y = nodes_bottom + 28.0;
    let commit_y = net_y + 40.0;
    let commit_h = 46.0;
    let ops_y = commit_y + commit_h + 26.0;
    let ops_h = 28.0;
    let verdict_y = ops_y + ops_h + 40.0;
    let extra = outcome
        .violation
        .as_ref()
        .map_or(0, |v| v.detail.lines().count().min(6)) as f64
        * 16.0;
    let h = verdict_y + 34.0 + extra;

    let mut s = String::new();
    let _ = write!(
        s,
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" font-family="'JetBrains Mono','SFMono-Regular',Menlo,Consolas,'DejaVu Sans Mono',monospace" font-size="11">
<title>castor sim seed {seed}</title>
<rect width="{w}" height="{h}" fill="#0c0c0c"/>
<text x="{left}" y="34" fill="#ececec" font-size="15" font-weight="700">castor sim</text>
<text x="{tx}" y="34" fill="#8c8c8c" font-size="12">seed {seed} · {nodes} nodes · {secs} virtual · {events} events</text>
"##,
        w = w,
        h = h,
        left = left,
        tx = left + 100.0,
        seed = t.seed,
        nodes = n,
        secs = fmt_secs(m.end),
        events = st.events
    );

    // Time axis.
    let step = if m.end > 40_000_000 {
        10
    } else if m.end > 15_000_000 {
        4
    } else {
        2
    };
    let mut sec = 0u64;
    while sec * 1_000_000 <= m.end {
        let px = x(sec * 1_000_000);
        let _ = writeln!(
            s,
            r##"<line x1="{px:.1}" y1="{a}" x2="{px:.1}" y2="{b}" stroke="#262626"/><text x="{px:.1}" y="{ty}" fill="#6e6e6e" text-anchor="middle">{sec}s</text>"##,
            a = top - 12.0,
            b = ops_y + ops_h,
            ty = top - 20.0
        );
        sec += step;
    }

    // Partitions as shaded bands behind the node rows.
    for (from, to, p) in &m.partitions {
        let (a, b) = (x(*from), x(*to));
        let _ = writeln!(
            s,
            r##"<rect x="{a:.1}" y="{y}" width="{wd:.1}" height="{hh}" fill="#ffffff" fill-opacity="0.045"/>"##,
            y = top - 12.0,
            wd = (b - a).max(1.0),
            hh = nodes_bottom - top + 12.0
        );
        let _ = writeln!(
            s,
            r##"<rect x="{a:.1}" y="{y}" width="{wd:.1}" height="14" fill="#262626"/>"##,
            y = net_y - 11.0,
            wd = (b - a).max(1.0)
        );
        if b - a > 70.0 {
            let _ = writeln!(
                s,
                r##"<text x="{tx:.1}" y="{ty}" fill="#cfcfcf" font-size="10">{label}</text>"##,
                tx = a + 4.0,
                ty = net_y,
                label = esc(&describe_partition(p, n))
            );
        }
    }
    let _ = writeln!(
        s,
        r##"<text x="{x0}" y="{y}" fill="#8c8c8c" text-anchor="end">network</text>"##,
        x0 = left - 12.0,
        y = net_y
    );

    // Node rows.
    for (node, spans) in m.spans.iter().enumerate() {
        let cy = top + row_h * node as f64 + row_h / 2.0 - 4.0;
        let _ = writeln!(
            s,
            r##"<text x="{x0}" y="{y:.1}" fill="#cfcfcf" text-anchor="end">n{id}</text>"##,
            x0 = left - 12.0,
            y = cy + 4.0,
            id = node + 1
        );
        let _ = writeln!(
            s,
            r##"<rect x="{left}" y="{y:.1}" width="{plot}" height="1.5" fill="#5a5a5a"/>"##,
            y = cy - 0.75
        );
        for sp in spans {
            let (a, b) = (x(sp.from), x(sp.to));
            let wd = (b - a).max(0.8);
            match sp.state {
                State::Role(Role::Leader) => {
                    let _ = writeln!(
                        s,
                        r##"<rect x="{a:.1}" y="{y:.1}" width="{wd:.1}" height="14" fill="{ACCENT}"/>"##,
                        y = cy - 7.0
                    );
                    if wd > 24.0 {
                        let _ = writeln!(
                            s,
                            r##"<text x="{tx:.1}" y="{ty:.1}" fill="#0c0c0c" font-size="10" font-weight="700">t{term}</text>"##,
                            tx = a + 4.0,
                            ty = cy + 3.5,
                            term = sp.term
                        );
                    }
                }
                State::Role(Role::Candidate) if b - a >= 0.4 => {
                    let _ = writeln!(
                        s,
                        r##"<rect x="{a:.1}" y="{y:.1}" width="{wd:.1}" height="6" fill="#d8d8d8"/>"##,
                        y = cy - 3.0
                    );
                }
                State::Role(Role::PreCandidate) if b - a >= 0.4 => {
                    let _ = writeln!(
                        s,
                        r##"<rect x="{a:.1}" y="{y:.1}" width="{wd:.1}" height="4" fill="#7a7a7a"/>"##,
                        y = cy - 2.0
                    );
                }
                State::Down if b - a >= 0.4 => {
                    let _ = writeln!(
                        s,
                        r##"<rect x="{a:.1}" y="{y:.1}" width="{wd:.1}" height="12" fill="#0c0c0c" stroke="#4a4a4a" stroke-dasharray="2 3"/>"##,
                        y = cy - 6.0
                    );
                }
                _ => {}
            }
        }
    }
    for &(node, at, torn) in &m.crashes {
        let cy = top + row_h * node as f64 + row_h / 2.0;
        let _ = writeln!(
            s,
            r##"<text x="{px:.1}" y="{cy:.1}" fill="#ffffff" font-size="14" font-weight="700" text-anchor="middle">×</text>"##,
            px = x(at)
        );
        if torn {
            let _ = writeln!(
                s,
                r##"<circle cx="{px:.1}" cy="{y:.1}" r="1.8" fill="#ffffff"/>"##,
                px = x(at),
                y = cy + 9.0
            );
        }
    }

    // Commit index.
    let max_commit = m.commits.last().map_or(1, |c| c.1).max(1);
    let _ = writeln!(
        s,
        r##"<text x="{x0}" y="{y}" fill="#8c8c8c" text-anchor="end">commit</text>"##,
        x0 = left - 12.0,
        y = commit_y + commit_h / 2.0
    );
    let ybase = commit_y + commit_h;
    let mut line = format!("M{:.1},{ybase:.1}", x(0));
    let mut prev = 0u64;
    for &(at, idx) in &m.commits {
        let px = x(at);
        let _ = write!(
            line,
            " L{px:.1},{:.1} L{px:.1},{:.1}",
            ybase - commit_h * prev as f64 / max_commit as f64,
            ybase - commit_h * idx as f64 / max_commit as f64
        );
        prev = idx;
    }
    let _ = write!(
        line,
        " L{:.1},{:.1}",
        x(m.end),
        ybase - commit_h * prev as f64 / max_commit as f64
    );
    let _ = writeln!(
        s,
        r##"<path d="{line} L{:.1},{ybase:.1} Z" fill="#ffffff" fill-opacity="0.07" stroke="none"/>"##,
        x(m.end)
    );
    let _ = writeln!(
        s,
        r##"<path d="{line}" fill="none" stroke="#bdbdbd" stroke-width="1"/>"##
    );
    let _ = writeln!(
        s,
        r##"<text x="{x0:.1}" y="{y}" fill="#6e6e6e" font-size="10" text-anchor="end">{max_commit}</text>"##,
        x0 = left + plot,
        y = commit_y - 3.0
    );

    // Client operations per bucket.
    let buckets = 120usize;
    let b_us = m.end.div_ceil(buckets as u64).max(1);
    let mut ok = vec![0u64; buckets];
    let mut lost = vec![0u64; buckets];
    for &(at, k) in &m.ops {
        let b = ((at / b_us) as usize).min(buckets - 1);
        match k {
            OpKind::Ok => {
                if let Some(v) = ok.get_mut(b) {
                    *v += 1;
                }
            }
            OpKind::Unknown => {
                if let Some(v) = lost.get_mut(b) {
                    *v += 1;
                }
            }
            OpKind::Redirected => {}
        }
    }
    let max_ok = ok.iter().copied().max().unwrap_or(1).max(1);
    let _ = writeln!(
        s,
        r##"<text x="{x0}" y="{y}" fill="#8c8c8c" text-anchor="end">acked</text>"##,
        x0 = left - 12.0,
        y = ops_y + ops_h / 2.0 + 4.0
    );
    for (b, &c) in ok.iter().enumerate() {
        let bh = ops_h * c as f64 / max_ok as f64;
        let _ = writeln!(
            s,
            r##"<rect x="{px:.1}" y="{y:.1}" width="{bw:.1}" height="{bh:.1}" fill="#8a8a8a"/>"##,
            px = x(b as u64 * b_us),
            y = ops_y + ops_h - bh,
            bw = (plot / buckets as f64 - 0.8).max(0.5)
        );
        if lost.get(b).copied().unwrap_or(0) > 0 {
            let _ = writeln!(
                s,
                r##"<rect x="{px:.1}" y="{y:.1}" width="{bw:.1}" height="2" fill="#ffffff"/>"##,
                px = x(b as u64 * b_us),
                y = ops_y + ops_h + 4.0,
                bw = (plot / buckets as f64 - 0.8).max(0.5)
            );
        }
    }

    // Violation marker and verdict.
    if let Some(v) = &outcome.violation {
        let px = x(v.at_us.min(m.end));
        let _ = writeln!(
            s,
            r##"<line x1="{px:.1}" y1="{a}" x2="{px:.1}" y2="{b}" stroke="{ACCENT}" stroke-width="1.5"/>"##,
            a = top - 14.0,
            b = ops_y + ops_h + 8.0
        );
        let _ = writeln!(
            s,
            r##"<text x="{left}" y="{verdict_y}" fill="{ACCENT}" font-size="13" font-weight="700">VIOLATION: {kind} at {at}</text>"##,
            kind = esc(v.kind.name()),
            at = fmt_secs(v.at_us)
        );
        for (k, line) in v.detail.lines().take(6).enumerate() {
            let _ = writeln!(
                s,
                r##"<text x="{left}" y="{y}" fill="#bdbdbd">{line}</text>"##,
                y = verdict_y + 20.0 + 16.0 * k as f64,
                line = esc(line)
            );
        }
    } else {
        let check = if st.check_unknown {
            "checker ran out of budget".to_owned()
        } else {
            format!(
                "linearizable · {} operations · {} search steps",
                st.history_ops, st.check_steps
            )
        };
        let _ = writeln!(
            s,
            r##"<text x="{left}" y="{verdict_y}" fill="{ACCENT}" font-size="13" font-weight="700">no violation</text><text x="{tx}" y="{verdict_y}" fill="#8c8c8c" font-size="12">{check}</text>"##,
            tx = left + 110.0
        );
        let _ = writeln!(
            s,
            r##"<text x="{left}" y="{y}" fill="#6e6e6e" font-size="11">{c} crashes ({kills} kills, {torn} torn) · {p} partitions · {e} elections · {cm} commits · {ok} acked · {unk} timed out · {msg} messages, {lost} lost</text>"##,
            y = verdict_y + 20.0,
            c = st.crashes,
            kills = st.kills,
            torn = st.torn_writes,
            p = st.partitions,
            e = st.elections,
            cm = st.max_commit,
            ok = st.ops_ok,
            unk = st.ops_unknown,
            msg = st.messages,
            lost = st.messages_lost
        );
    }
    s.push_str("</svg>\n");
    s
}
