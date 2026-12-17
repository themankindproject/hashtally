//! A small HTTP/1.1 client over one keep-alive connection: enough to send the
//! write routes and read what a node answers, with nothing the test crate
//! would have to add (a request is a few lines of text, an answer has a
//! length or is chunked).

use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// What a node answered.
#[derive(Debug)]
pub struct Response {
    /// The status code.
    pub status: u16,
    /// The body, whole: a chunked answer is joined.
    pub body: Vec<u8>,
    /// The headers, names in lower case, in the order sent.
    pub headers: Vec<(String, String)>,
}

impl Response {
    /// The value of the header `name` (in lower case), if the answer has it.
    #[allow(dead_code, reason = "the tests that use this client use it or do not")]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

/// One connection to a node. A request that fails leaves it unusable.
#[derive(Debug)]
pub struct Client {
    stream: TcpStream,
    /// Bytes read from the stream and not yet used: what follows the head
    /// of an answer, or the start of the next.
    buffered: Vec<u8>,
}

impl Client {
    /// Connect to `addr`; every read and write gives up after `timeout`, so
    /// that a node that stops answering fails the test instead of hanging it.
    pub fn connect(addr: SocketAddr, timeout: Duration) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, timeout)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        Ok(Self {
            stream,
            buffered: Vec::new(),
        })
    }

    /// Connect to `addr`, giving up on the connection after `connect` and on
    /// any later read or write after `timeout`: a node that does not answer at
    /// all is found quickly, one that is slow is given its time.
    #[allow(dead_code, reason = "the tests that use this client use it or do not")]
    pub fn connect_within(
        addr: SocketAddr,
        connect: Duration,
        timeout: Duration,
    ) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, connect)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        Ok(Self {
            stream,
            buffered: Vec::new(),
        })
    }

    /// Send a request and read its answer.
    pub fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> io::Result<Response> {
        let mut head = format!("{method} {path} HTTP/1.1\r\nhost: node\r\n");
        for (name, value) in headers {
            let _ = write!(head, "{name}: {value}\r\n");
        }
        if !body.is_empty() || method != "GET" {
            let _ = write!(head, "content-length: {}\r\n", body.len());
        }
        head.push_str("\r\n");
        // One write for the head and the body: the node reads them as one.
        let mut request = head.into_bytes();
        request.extend_from_slice(body);
        self.stream.write_all(&request)?;
        self.read_response()
    }

    /// `GET path`.
    pub fn get(&mut self, path: &str) -> io::Result<Response> {
        self.send("GET", path, &[], &[])
    }

    fn read_response(&mut self) -> io::Result<Response> {
        let end = loop {
            if let Some(at) = find(&self.buffered, b"\r\n\r\n") {
                break at;
            }
            self.fill()?;
        };
        let head = String::from_utf8_lossy(&self.buffered[..end]).into_owned();
        self.buffered.drain(..end + 4);
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.split(' ').nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .ok_or_else(|| invalid(format!("no status in {head:?}")))?;
        let (mut length, mut chunked) = (None, false);
        let mut headers = Vec::new();
        for line in lines {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            let value = value.trim();
            let name = name.to_ascii_lowercase();
            match name.as_str() {
                "content-length" => length = value.parse::<usize>().ok(),
                "transfer-encoding" => chunked = value.eq_ignore_ascii_case("chunked"),
                _ => {}
            }
            headers.push((name, value.to_owned()));
        }
        let body = if chunked {
            self.read_chunks()?
        } else {
            self.take(length.unwrap_or(0))?
        };
        Ok(Response {
            status,
            body,
            headers,
        })
    }

    /// The body of a chunked answer: sizes in hex, each chunk and the end
    /// followed by a line break.
    fn read_chunks(&mut self) -> io::Result<Vec<u8>> {
        let mut body = Vec::new();
        loop {
            let line = self.line()?;
            let size = line.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(size, 16)
                .map_err(|_| invalid(format!("a chunk size of {line:?}")))?;
            if size == 0 {
                // Trailers, if any, end at an empty line.
                while !self.line()?.is_empty() {}
                return Ok(body);
            }
            body.extend_from_slice(&self.take(size)?);
            if !self.line()?.is_empty() {
                return Err(invalid("a chunk without its line break".into()));
            }
        }
    }

    /// The next line, without its line break.
    fn line(&mut self) -> io::Result<String> {
        loop {
            if let Some(at) = find(&self.buffered, b"\r\n") {
                let line = String::from_utf8_lossy(&self.buffered[..at]).into_owned();
                self.buffered.drain(..at + 2);
                return Ok(line);
            }
            self.fill()?;
        }
    }

    /// The next `n` bytes.
    fn take(&mut self, n: usize) -> io::Result<Vec<u8>> {
        while self.buffered.len() < n {
            self.fill()?;
        }
        Ok(self.buffered.drain(..n).collect())
    }

    /// Read what the stream has into the buffer; an end of stream is an
    /// error, since an answer that stops short is one the node never finished.
    fn fill(&mut self) -> io::Result<()> {
        let mut chunk = [0u8; 16 << 10];
        let n = self.stream.read(&mut chunk)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.buffered.extend_from_slice(&chunk[..n]);
        Ok(())
    }
}

/// Where `needle` first occurs in `haystack`.
fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// An error for an answer that is not HTTP.
fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
