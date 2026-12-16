//! Single-line JSON logs.
//!
//! One line per event on the sink (the process's standard output, which the
//! container's log driver ships): `ts` (UTC, milliseconds), `level` (`info`,
//! `warn` or `error`), `event` (a fixed name), then the fields of the
//! event. Lines are written whole under one lock, so they never mix.
//!
//! A line holds only what the server itself knows: numbers, fixed words,
//! names from its own configuration, and the errors of its own operations
//! on its own files. Nothing a request carries goes in: not a header, a
//! parameter, a path or a body, so a token a caller sends cannot reach a log
//! line. Keep it so: a field's value is never taken from a request.

use std::fmt::Write as _;
use std::io::{self, Write};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

/// How serious an event is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Level {
    /// A state change, as it should be.
    Info,
    /// Something slow, or odd, that needs no action.
    Warn,
    /// A fault.
    Error,
}

impl Level {
    fn name(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

/// The value of one field of an event.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Value<'a> {
    Str(&'a str),
    Uint(u64),
    Float(f64),
    Bool(bool),
    Null,
}

impl<'a> From<&'a str> for Value<'a> {
    fn from(s: &'a str) -> Self {
        Self::Str(s)
    }
}

impl From<u64> for Value<'_> {
    fn from(n: u64) -> Self {
        Self::Uint(n)
    }
}

impl From<usize> for Value<'_> {
    fn from(n: usize) -> Self {
        Self::Uint(n as u64)
    }
}

impl From<u16> for Value<'_> {
    fn from(n: u16) -> Self {
        Self::Uint(u64::from(n))
    }
}

impl From<bool> for Value<'_> {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

impl From<f64> for Value<'_> {
    fn from(x: f64) -> Self {
        Self::Float(x)
    }
}

impl From<Option<u64>> for Value<'_> {
    fn from(n: Option<u64>) -> Self {
        n.map_or(Self::Null, Self::Uint)
    }
}

/// A field: its name, a fixed word of the code, and its value.
pub(crate) type Field<'a> = (&'static str, Value<'a>);

/// Where lines go, and the buffer one is built in, kept between lines so
/// that logging allocates nothing once it has grown to the longest line.
struct Sink {
    out: Box<dyn Write + Send>,
    line: Vec<u8>,
}

/// A handle to the log, cheap to clone and share.
#[derive(Clone, Default)]
pub struct Log {
    sink: Option<Arc<Mutex<Sink>>>,
}

impl std::fmt::Debug for Log {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Log")
            .field("on", &self.sink.is_some())
            .finish()
    }
}

impl Log {
    /// A log that writes to the process's standard output.
    #[must_use]
    pub fn stdout() -> Self {
        Self::to(io::stdout())
    }

    /// A log that writes to `out`, each line in one `write_all`, with its
    /// newline. A write that fails is dropped: logging never stops a search.
    #[must_use]
    pub fn to(out: impl Write + Send + 'static) -> Self {
        Self {
            sink: Some(Arc::new(Mutex::new(Sink {
                out: Box::new(out),
                line: Vec::with_capacity(512),
            }))),
        }
    }

    /// A log that writes nothing.
    #[must_use]
    pub fn off() -> Self {
        Self { sink: None }
    }

    pub(crate) fn info(&self, event: &'static str, fields: &[Field<'_>]) {
        self.emit(Level::Info, event, fields);
    }

    pub(crate) fn warn(&self, event: &'static str, fields: &[Field<'_>]) {
        self.emit(Level::Warn, event, fields);
    }

    pub(crate) fn error(&self, event: &'static str, fields: &[Field<'_>]) {
        self.emit(Level::Error, event, fields);
    }

    /// Write one line.
    pub(crate) fn emit(&self, level: Level, event: &'static str, fields: &[Field<'_>]) {
        let Some(sink) = &self.sink else {
            return;
        };
        let mut sink = sink.lock().unwrap_or_else(PoisonError::into_inner);
        let Sink { out, line } = &mut *sink;
        line.clear();
        write_line(line, SystemTime::now(), level, event, fields);
        // A closed pipe is nothing a search should wait for or fail on.
        let _ = out.write_all(line);
    }
}

/// The line of an event, with its newline, appended to `line`.
fn write_line(line: &mut Vec<u8>, at: SystemTime, level: Level, event: &str, fields: &[Field<'_>]) {
    line.extend_from_slice(b"{\"ts\":\"");
    write_timestamp(line, at);
    line.extend_from_slice(b"\",\"level\":\"");
    line.extend_from_slice(level.name().as_bytes());
    line.extend_from_slice(b"\",\"event\":");
    write_str(line, event);
    for (name, value) in fields {
        line.push(b',');
        write_str(line, name);
        line.push(b':');
        match *value {
            Value::Str(s) => write_str(line, s),
            Value::Uint(n) => {
                let _ = write!(Text(line), "{n}");
            }
            // JSON has no NaN or infinity.
            Value::Float(x) if x.is_finite() => {
                let _ = write!(Text(line), "{x}");
            }
            Value::Float(_) | Value::Null => line.extend_from_slice(b"null"),
            Value::Bool(b) => line.extend_from_slice(if b { b"true" } else { b"false" }),
        }
    }
    line.extend_from_slice(b"}\n");
}

/// A `Vec<u8>` that `write!` can format into.
struct Text<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for Text<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

/// `s` as a JSON string: quotes, backslashes and control characters
/// escaped, anything else as it is.
fn write_str(line: &mut Vec<u8>, s: &str) {
    line.push(b'"');
    let mut plain = 0;
    for (at, c) in s.char_indices() {
        let escape: &[u8] = match c {
            '"' => b"\\\"",
            '\\' => b"\\\\",
            '\n' => b"\\n",
            '\r' => b"\\r",
            '\t' => b"\\t",
            c if c < ' ' || c == '\u{7f}' => {
                line.extend_from_slice(&s.as_bytes()[plain..at]);
                plain = at + 1;
                let _ = write!(Text(line), "\\u{:04x}", u32::from(c));
                continue;
            }
            _ => continue,
        };
        line.extend_from_slice(&s.as_bytes()[plain..at]);
        plain = at + c.len_utf8();
        line.extend_from_slice(escape);
    }
    line.extend_from_slice(&s.as_bytes()[plain..]);
    line.push(b'"');
}

/// `at` as `2026-12-10T12:15:00.123Z`.
fn write_timestamp(line: &mut Vec<u8>, at: SystemTime) {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let (secs, millis) = (since.as_secs(), since.subsec_millis());
    let (year, month, day) = civil_from_days(secs / 86_400);
    let of_day = secs % 86_400;
    let _ = write!(
        Text(line),
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{millis:03}Z",
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60,
    );
}

/// The year, month and day of the day `days` after 1970-01-01, in the
/// proleptic Gregorian calendar (Howard Hinnant's `civil_from_days`).
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

/// An error and the errors under it, on one line: `I/O error: Too many open
/// files (os error 24)`, where the error alone says only `I/O error`.
pub(crate) fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let _ = write!(text, ": {cause}");
        source = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::{Value as Json, json};

    use super::*;

    fn line(level: Level, event: &str, fields: &[Field<'_>]) -> String {
        let mut line = Vec::new();
        write_line(
            &mut line,
            UNIX_EPOCH + Duration::from_millis(1_700_000_000_123),
            level,
            event,
            fields,
        );
        String::from_utf8(line).expect("UTF-8")
    }

    #[test]
    fn a_line_is_one_json_object_with_the_time_level_and_event_first() {
        let text = line(
            Level::Warn,
            "slow_search",
            &[
                ("preset", "strict".into()),
                ("rows", 750usize.into()),
                ("took", 12.5.into()),
                ("ok", true.into()),
                ("generation", None::<u64>.into()),
                ("nan", f64::NAN.into()),
                ("status", 200u16.into()),
            ],
        );
        assert!(
            text.ends_with("}\n") && text.matches('\n').count() == 1,
            "{text:?}"
        );
        assert!(
            text.starts_with(
                r#"{"ts":"2023-11-14T22:13:20.123Z","level":"warn","event":"slow_search","#
            ),
            "{text}"
        );
        let parsed: Json = serde_json::from_str(&text).expect("JSON");
        assert_eq!(
            parsed,
            json!({"ts": "2023-11-14T22:13:20.123Z", "level": "warn", "event": "slow_search",
                   "preset": "strict", "rows": 750, "took": 12.5, "ok": true,
                   "generation": null, "nan": null, "status": 200})
        );
    }

    #[test]
    fn strings_are_escaped_so_a_line_stays_one_line() {
        for s in [
            "plain",
            "",
            "a \"quote\" and a \\ backslash",
            "line\nbreak\r\tand\u{1}control\u{1f}and\u{7f}delete",
            "caf\u{e9} \u{1f980} \u{2028}",
            "{\"event\":\"forged\"}\n{\"event\":\"forged\"}",
        ] {
            let text = line(Level::Error, "failed", &[("error", s.into())]);
            assert_eq!(text.matches('\n').count(), 1, "{text:?}");
            let parsed: Json = serde_json::from_str(&text).expect("JSON");
            assert_eq!(parsed["error"], s, "{text:?}");
            assert_eq!(parsed["event"], "failed");
        }
    }

    #[test]
    fn times_are_utc_with_milliseconds() {
        let at = |secs: u64, millis: u64| {
            let mut out = Vec::new();
            write_timestamp(
                &mut out,
                UNIX_EPOCH + Duration::new(secs, 0) + Duration::from_millis(millis),
            );
            String::from_utf8(out).unwrap()
        };
        assert_eq!(at(0, 0), "1970-01-01T00:00:00.000Z");
        assert_eq!(at(951_782_400, 7), "2000-02-29T00:00:00.007Z");
        assert_eq!(at(1_709_209_199, 999), "2024-02-29T12:19:59.999Z");
        assert_eq!(at(1_709_251_200, 0), "2024-03-01T00:00:00.000Z");
        assert_eq!(at(4_102_444_799, 0), "2099-12-31T23:59:59.000Z");
        assert_eq!(at(4_102_444_800, 0), "2100-01-01T00:00:00.000Z");
        assert_eq!(at(1_700_000_000, 123), "2023-11-14T22:13:20.123Z");
    }

    /// A buffer a test can read what the log wrote from.
    #[derive(Clone, Default)]
    struct Shared(Arc<Mutex<Vec<u8>>>);

    impl Write for Shared {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_log_writes_whole_lines_from_many_threads_and_an_off_log_nothing() {
        let shared = Shared::default();
        let log = Log::to(shared.clone());
        std::thread::scope(|scope| {
            for t in 0..4u64 {
                let log = log.clone();
                scope.spawn(move || {
                    for i in 0..200u64 {
                        log.info("tick", &[("thread", t.into()), ("i", i.into())]);
                    }
                });
            }
        });
        let text = String::from_utf8(shared.0.lock().unwrap().clone()).unwrap();
        assert_eq!(text.lines().count(), 800);
        for line in text.lines() {
            let parsed: Json = serde_json::from_str(line).expect("JSON");
            assert_eq!(parsed["event"], "tick");
        }
        Log::off().error("nothing", &[]);
        assert!(format!("{:?}", Log::off()).contains("false"));
    }

    /// A sink that always fails.
    struct Broken;

    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::BrokenPipe.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_sink_that_fails_does_not_fail_the_caller() {
        Log::to(Broken).error("lost", &[("error", "closed".into())]);
    }
}
