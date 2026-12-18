//! The copy of a checkpoint: the files of a pinned directory sent one by one,
//! checked on the other side, and resumed after a cut.
//!
//! openraft's snapshot here is a directory, not bytes (see
//! [`StateMachine`](crate::raft::StateMachine)); its leader hands the network
//! the pin and asks it to get the snapshot installed. On a **snapshot
//! connection**, the sender
//!
//! 1. **offers** the checkpoint: what it is as of (openraft's metadata), its
//!    manifest, and for each file the name, the length and the last bytes,
//!    which hold the checksums of everything before them;
//! 2. reads the **plan** the receiver answers with: which files it holds whole
//!    already;
//! 3. sends the other files, in pieces of a megabyte, one after the other
//!    (read ahead of the wire by a blocking thread, paced if a rate is set);
//! 4. **commits**, with the leader's vote, and waits while the receiver checks
//!    and installs it.
//!
//! The receiver writes into a directory in the pins' directory (on the
//! store's file system, for the hard links an install makes) named for the
//! checkpoint it is as of, so that a second attempt finds the first's work:
//! a file is written under a temporary name, synced, and renamed into place
//! when all its bytes are there, so a file under its own name is a file that
//! arrived whole. A plan keeps such a file when its length and last bytes are
//! the sender's, and removes whatever else the directory holds. A file cut
//! short is sent again from its start; the ones before it are not.
//!
//! When the last file is in, the receiver writes the manifest, last and
//! through a rename as everywhere, and runs the library's directory verifier
//! ([`verify::dir`](hashtally::verify::dir): every checksum of every file, and
//! that the files agree with the manifest and with each other). A file that
//! fails is removed, the receiver answers the commit with the reason, and the
//! next attempt sends it again and nothing else. Only a directory that
//! verified is handed to openraft, whose install then links it into a new
//! store ([`install_snapshot`](crate::raft::StateMachine)).
//!
//! What the sender holds in memory is two pieces of a megabyte and the
//! manifest, the receiver's the same; neither reads or writes a whole file.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use bytes::Bytes;
use hashtally::{Manifest, verify};
use openraft::raft::SnapshotResponse;
use tokio::io::AsyncRead;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::{Instant, sleep_until, timeout};

use super::Net;
use super::client::Conn;
use super::server::Shared;
use super::wire::{Frame, Out, Reader, invalid, kind, read_frame};
use crate::raft::pins::RECEIVING;
use crate::raft::{Pinned, Snapshot, SnapshotMeta, TypeConfig, Vote};

/// The size of the pieces files are sent in.
const CHUNK: usize = 1 << 20;

/// How many of a file's last bytes are sent in the offer: more than its
/// footer, which holds the checksums.
const TAIL: usize = 64;

/// How long the receiver waits for the next piece, and the sender for the
/// plan: a slow rate makes a piece take long.
const FRAME_WAIT: Duration = Duration::from_secs(60);

/// How long the sender waits for the receiver to verify and install: a
/// checkpoint of the design size reads for seconds.
const INSTALL_WAIT: Duration = Duration::from_secs(600);

/// Whether `name` is the name of a segment (`seg-<8 hex>.afs`) or key file
/// (`keys-<8 hex>.afk`) of a catalog directory: the only names the copy
/// writes, so that a peer cannot name a path.
pub(crate) fn is_catalog_file(name: &str) -> bool {
    let hex8 = |s: &str| {
        s.len() == 8
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    let inner = |prefix: &str, suffix: &str| {
        name.strip_prefix(prefix)
            .and_then(|rest| rest.strip_suffix(suffix))
            .is_some_and(hex8)
    };
    inner("seg-", ".afs") || inner("keys-", ".afk")
}

/// A file of the checkpoint as the offer describes it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    name: String,
    len: u64,
    /// The last bytes: at most [`TAIL`].
    tail: Vec<u8>,
}

fn read_tail(path: &Path, len: u64) -> io::Result<Vec<u8>> {
    let n = len.min(TAIL as u64) as usize;
    let mut tail = vec![0u8; n];
    File::open(path)?.read_exact_at(&mut tail, len - n as u64)?;
    Ok(tail)
}

/// The manifest and the files of the pinned directory `dir`.
fn list(dir: &Path) -> io::Result<(Vec<u8>, Vec<Entry>)> {
    let manifest = fs::read(dir.join(Manifest::FILE_NAME))?;
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !is_catalog_file(&name) {
            continue;
        }
        let meta = entry.metadata()?;
        if !meta.is_file() {
            continue;
        }
        let tail = read_tail(&entry.path(), meta.len())?;
        files.push(Entry {
            name,
            len: meta.len(),
            tail,
        });
    }
    files.sort_by(|a, b| a.name.cmp(&b.name));
    Ok((manifest, files))
}

pub(crate) struct Offer {
    meta: SnapshotMeta,
    manifest: Bytes,
    files: Vec<Entry>,
}

fn encode_offer(meta: &SnapshotMeta, manifest: &[u8], files: &[Entry]) -> io::Result<Out> {
    let meta = serde_json::to_vec(meta).map_err(invalid)?;
    let mut out = Out::new(
        kind::SNAPSHOT_OFFER,
        12 + meta.len() + manifest.len() + files.len() * 120,
    );
    out.put_u32(u32::try_from(meta.len()).map_err(invalid)?);
    out.put_slice(&meta);
    out.put_u32(u32::try_from(manifest.len()).map_err(invalid)?);
    out.put_slice(manifest);
    out.put_u32(u32::try_from(files.len()).map_err(invalid)?);
    for file in files {
        out.put_u8(u8::try_from(file.name.len()).map_err(invalid)?);
        out.put_slice(file.name.as_bytes());
        out.put_u64(file.len);
        out.put_u8(u8::try_from(file.tail.len()).map_err(invalid)?);
        out.put_slice(&file.tail);
    }
    Ok(out)
}

pub(crate) fn decode_offer(body: Bytes) -> io::Result<Offer> {
    let mut reader = Reader::new(body);
    let n = reader.u32()? as usize;
    let meta = serde_json::from_slice(reader.slice(n)?).map_err(invalid)?;
    let n = reader.u32()? as usize;
    let manifest = reader.bytes(n)?;
    let count = reader.u32()? as usize;
    // A file takes more than 12 bytes: a count past that is a lie.
    if count > reader.rest().len() / 12 {
        return Err(invalid("an offer of more files than it holds"));
    }
    let mut files = Vec::with_capacity(count);
    for _ in 0..count {
        let n = reader.u8()? as usize;
        let name = std::str::from_utf8(reader.slice(n)?)
            .map_err(invalid)?
            .to_owned();
        if !is_catalog_file(&name) {
            return Err(invalid(format!("an offer of a file named {name:?}")));
        }
        let len = reader.u64()?;
        let n = reader.u8()? as usize;
        if n > TAIL || (n as u64) > len {
            return Err(invalid("an offer of a file with a tail longer than itself"));
        }
        let tail = reader.slice(n)?.to_vec();
        files.push(Entry { name, len, tail });
    }
    reader.finish()?;
    Ok(Offer {
        meta,
        manifest,
        files,
    })
}

/// Paces the sender: at most `rate` bytes a second over the copy.
struct Pacer {
    rate: u64,
    started: Instant,
    sent: u64,
}

impl Pacer {
    fn new(rate: u64) -> Self {
        Self {
            rate,
            started: Instant::now(),
            sent: 0,
        }
    }

    async fn pace(&mut self, bytes: usize) {
        if self.rate == 0 {
            return;
        }
        self.sent += bytes as u64;
        let due = self.started + Duration::from_secs_f64(self.sent as f64 / self.rate as f64);
        sleep_until(due).await;
    }
}

/// Read the piece of `file` at `offset` as a frame, on the blocking pool.
fn read_piece(
    file: Arc<File>,
    index: u32,
    offset: u64,
    len: u64,
) -> JoinHandle<io::Result<(Out, usize)>> {
    spawn_blocking(move || {
        let n = (len - offset).min(CHUNK as u64) as usize;
        let mut piece = vec![0u8; n];
        file.read_exact_at(&mut piece, offset)?;
        let mut out = Out::new(kind::SNAPSHOT_DATA, 12);
        out.put_u32(index);
        out.put_u64(offset);
        out.put_shared(&Bytes::from(piece));
        Ok((out, n))
    })
}

/// What the receiver said, when writing to it failed: the error frame it
/// sent before it closed the connection, if it did.
async fn explain(conn: &mut Conn, failure: io::Error) -> io::Error {
    match conn.recv(Duration::from_millis(200)).await {
        Err(reason) if reason.kind() == io::ErrorKind::Other => reason,
        _ => failure,
    }
}

/// Send `snapshot` over `conn` and have the other end install it: see the
/// [module](self). Consumes the connection: a checkpoint's is not reused.
pub(crate) async fn send(
    net: &Net,
    mut conn: Conn,
    vote: Vote,
    snapshot: Snapshot,
) -> io::Result<SnapshotResponse<TypeConfig>> {
    let started = std::time::Instant::now();
    let Snapshot {
        meta,
        snapshot: pinned,
    } = snapshot;
    let dir = pinned.path().to_path_buf();
    let (manifest, files) = {
        let dir = dir.clone();
        spawn_blocking(move || list(&dir))
            .await
            .map_err(io::Error::other)??
    };
    let offer = encode_offer(&meta, &manifest, &files)?;
    let plan = conn
        .call(offer, kind::SNAPSHOT_OFFER | kind::REPLY, FRAME_WAIT)
        .await?;
    let mut reader = Reader::new(plan.body);
    if reader.u32()? as usize != files.len() {
        return Err(invalid(
            "a plan for another number of files than were offered",
        ));
    }
    let mut have = Vec::with_capacity(files.len());
    for _ in &files {
        have.push(reader.u8()? == 1);
    }
    reader.finish()?;

    let mut pacer = Pacer::new(net.options.copy_rate);
    let (mut sent_files, mut skipped, mut sent_bytes) = (0u64, 0u64, 0u64);
    for (index, file) in files.iter().enumerate() {
        if have[index] {
            skipped += 1;
            net.stats.snapshot_files_skipped.fetch_add(1, Relaxed);
            continue;
        }
        let handle = Arc::new(File::open(dir.join(&file.name))?);
        let index = u32::try_from(index).map_err(invalid)?;
        let mut offset = 0u64;
        let mut ahead = Some(read_piece(handle.clone(), index, 0, file.len));
        while let Some(read) = ahead.take() {
            let (piece, n) = read.await.map_err(io::Error::other)??;
            offset += n as u64;
            if offset < file.len {
                ahead = Some(read_piece(handle.clone(), index, offset, file.len));
            }
            if let Err(e) = conn.send(piece).await {
                return Err(explain(&mut conn, e).await);
            }
            sent_bytes += n as u64;
            net.stats.snapshot_bytes_sent.fetch_add(n as u64, Relaxed);
            pacer.pace(n).await;
        }
        sent_files += 1;
        net.stats.snapshot_files_sent.fetch_add(1, Relaxed);
    }
    let transferred = started.elapsed();
    let commit = Out::json(kind::SNAPSHOT_COMMIT, &vote)?;
    let reply = conn
        .call(commit, kind::SNAPSHOT_COMMIT | kind::REPLY, INSTALL_WAIT)
        .await?;
    let response: SnapshotResponse<TypeConfig> =
        serde_json::from_slice(&reply.body).map_err(invalid)?;
    net.stats.snapshots_sent.fetch_add(1, Relaxed);
    net.log.info(
        "snapshot_sent",
        &[
            ("lsn", meta.last_log_id.map_or(0, |id| id.index).into()),
            ("files", sent_files.into()),
            ("skipped", skipped.into()),
            ("bytes", sent_bytes.into()),
            (
                "transfer_ms",
                u64::try_from(transferred.as_millis())
                    .unwrap_or(u64::MAX)
                    .into(),
            ),
            (
                "ms",
                u64::try_from(started.elapsed().as_millis())
                    .unwrap_or(u64::MAX)
                    .into(),
            ),
        ],
    );
    // The pin is held until the receiver has the whole of it.
    drop(pinned);
    Ok(response)
}

/// The directory to receive a checkpoint into: the one named for it, unless
/// that is a whole checkpoint already (a pin, maybe the node's own, which is
/// not to be written into or removed). Partial copies of other checkpoints
/// are removed.
fn pick_dir(pins: &Path, base: &Path, key: &str) -> io::Result<PathBuf> {
    let mine = format!("{RECEIVING}{key}");
    for entry in fs::read_dir(pins)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(RECEIVING)
            && !name.starts_with(&mine)
            && !entry.path().join(Manifest::FILE_NAME).try_exists()?
        {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
    let mut dir = base.to_path_buf();
    let mut n = 0;
    while dir.join(Manifest::FILE_NAME).try_exists()? {
        n += 1;
        dir = pins.join(format!("{mine}-{n}"));
    }
    Ok(dir)
}

/// Make `dir` ready to receive `files`: remove what it holds that is not
/// among them, and say which it holds whole.
fn plan(dir: &Path, files: &[Entry]) -> io::Result<Vec<bool>> {
    fs::create_dir_all(dir)?;
    let offered: HashSet<&str> = files.iter().map(|f| f.name.as_str()).collect();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry
            .file_name()
            .to_str()
            .is_some_and(|name| offered.contains(name))
        {
            let path = entry.path();
            if path.is_dir() {
                fs::remove_dir_all(path)?;
            } else {
                fs::remove_file(path)?;
            }
        }
    }
    let mut have = Vec::with_capacity(files.len());
    for file in files {
        let path = dir.join(&file.name);
        have.push(match fs::metadata(&path) {
            Ok(meta) if meta.len() == file.len && read_tail(&path, file.len)? == file.tail => true,
            Ok(_) => {
                fs::remove_file(&path)?;
                false
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => return Err(e),
        });
    }
    Ok(have)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// What the receiving of the files has done so far.
struct Receiving {
    net: Arc<Net>,
    dir: PathBuf,
    files: Vec<Entry>,
    /// The files not yet whole.
    missing: Vec<bool>,
    /// The file being written, and how much of it.
    current: Option<(usize, Arc<File>, u64)>,
    /// The write of the last piece, which runs while the next is read.
    writing: Option<JoinHandle<io::Result<()>>>,
}

impl Receiving {
    /// Wait for the write of the last piece.
    async fn settle(&mut self) -> io::Result<()> {
        if let Some(write) = self.writing.take() {
            write.await.map_err(io::Error::other)??;
        }
        Ok(())
    }

    fn part(&self, index: usize) -> PathBuf {
        self.dir.join(format!("{}.part", self.files[index].name))
    }

    /// A piece of a file: write it, and when it is the file's last, make the
    /// file whole.
    async fn piece(&mut self, body: Bytes) -> io::Result<()> {
        let mut reader = Reader::new(body);
        let index = reader.u32()? as usize;
        let offset = reader.u64()?;
        let rest = reader.rest().len();
        let data = reader.bytes(rest)?;
        let Some(file) = self.files.get(index) else {
            return Err(invalid("a piece of a file that was not offered"));
        };
        if !self.missing[index] {
            return Err(invalid("a piece of a file the plan did not ask for"));
        }
        let len = file.len;
        if let Some((current, _, written)) = &self.current {
            if *current != index || *written != offset {
                return Err(invalid("a piece out of order"));
            }
        } else {
            if offset != 0 {
                return Err(invalid("a file that does not begin at its start"));
            }
            self.settle().await?;
            let path = self.part(index);
            let handle = spawn_blocking(move || File::create(path))
                .await
                .map_err(io::Error::other)??;
            self.current = Some((index, Arc::new(handle), 0));
        }
        if offset + data.len() as u64 > len {
            return Err(invalid("a piece past the end of its file"));
        }
        // The last piece's write is done before this one's is begun, and runs
        // while the next piece is read from the wire.
        self.settle().await?;
        let (_, handle, written) = self.current.as_mut().expect("a file being written");
        let handle = handle.clone();
        let n = data.len() as u64;
        self.writing = Some(spawn_blocking(move || handle.write_all_at(&data, offset)));
        *written += n;
        let whole = *written == len;
        self.net.stats.snapshot_bytes_received.fetch_add(n, Relaxed);
        if whole {
            self.settle().await?;
            let (_, handle, _) = self.current.take().expect("a file being written");
            let (from, to) = (self.part(index), self.dir.join(&self.files[index].name));
            spawn_blocking(move || {
                handle.sync_all()?;
                fs::rename(from, to)
            })
            .await
            .map_err(io::Error::other)??;
            self.missing[index] = false;
            self.net.stats.snapshot_files_received.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    /// Every file is in: write the manifest, check the directory, and give
    /// the faults that were found, after removing the files they are in.
    async fn finish(&mut self, manifest: Bytes) -> io::Result<Vec<String>> {
        self.settle().await?;
        if self.current.is_some() || self.missing.iter().any(|&m| m) {
            return Err(invalid("a commit before every file is whole"));
        }
        let dir = self.dir.clone();
        spawn_blocking(move || {
            // The renames of the files are durable before a manifest names
            // them, and the manifest is written last, through a rename.
            sync_dir(&dir)?;
            let temp = dir.join("MANIFEST.tmp");
            let mut file = File::create(&temp)?;
            io::Write::write_all(&mut file, &manifest)?;
            file.sync_all()?;
            fs::rename(&temp, dir.join(Manifest::FILE_NAME))?;
            sync_dir(&dir)?;
            let report = verify::dir(&dir);
            let mut faults = Vec::new();
            for fault in &report.faults {
                faults.push(fault.to_string());
                if is_catalog_file(&fault.file) {
                    let _ = fs::remove_file(dir.join(&fault.file));
                }
            }
            if !faults.is_empty() {
                // No manifest, so that the directory is no checkpoint.
                let _ = fs::remove_file(dir.join(Manifest::FILE_NAME));
            }
            Ok(faults)
        })
        .await
        .map_err(io::Error::other)?
    }
}

/// Receive the checkpoint `offer` opens, from `reader`, and answer on `out`:
/// the plan, then, after the commit, the response of openraft's install or
/// the reason it failed. See the [module](self).
pub(crate) async fn receive<R: AsyncRead + Unpin>(
    shared: &Arc<Shared>,
    reader: &mut R,
    out: &mpsc::Sender<Out>,
    offer: Frame,
) -> io::Result<()> {
    let Ok(_receiving) = shared.receiving.try_acquire() else {
        let _ = out
            .send(Out::error("another checkpoint is being received"))
            .await;
        return Ok(());
    };
    match receive_inner(shared, reader, out, offer).await {
        Ok(reply) => out
            .send(reply)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe)),
        Err(e) => {
            let _ = out.send(Out::error(&e.to_string())).await;
            Err(e)
        }
    }
}

async fn receive_inner<R: AsyncRead + Unpin>(
    shared: &Arc<Shared>,
    reader: &mut R,
    out: &mpsc::Sender<Out>,
    offer: Frame,
) -> io::Result<Out> {
    let net = &shared.net;
    let started = std::time::Instant::now();
    let Offer {
        meta,
        manifest,
        files,
    } = decode_offer(offer.body)?;
    Manifest::from_bytes(&manifest)
        .map_err(|e| invalid(format!("the offered manifest does not read: {e}")))?;
    let index = meta.last_log_id.map_or(0, |id| id.index);
    let key = format!("{index:020}-{:08x}", crc32c::crc32c(&manifest));
    let base = shared.machine.resume_dir(&key);
    let pins = shared.machine.pins_dir().to_path_buf();
    let (dir, have) = {
        let files = files.clone();
        spawn_blocking(move || {
            let dir = pick_dir(&pins, &base, &key)?;
            let have = plan(&dir, &files)?;
            Ok::<_, io::Error>((dir, have))
        })
        .await
        .map_err(io::Error::other)??
    };
    let mut reply = Out::new(kind::SNAPSHOT_OFFER | kind::REPLY, 4 + have.len());
    reply.put_u32(have.len() as u32);
    for &whole in &have {
        reply.put_u8(u8::from(whole));
    }
    out.send(reply)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
    let skipped = have.iter().filter(|&&whole| whole).count();
    let mut receiving = Receiving {
        net: net.clone(),
        dir: dir.clone(),
        files,
        missing: have.iter().map(|&whole| !whole).collect(),
        current: None,
        writing: None,
    };
    let vote: Vote = loop {
        let frame = timeout(FRAME_WAIT, read_frame(reader))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "the sender went quiet"))??
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        match frame.kind {
            kind::SNAPSHOT_DATA => receiving.piece(frame.body).await?,
            kind::SNAPSHOT_COMMIT => {
                break serde_json::from_slice(&frame.body).map_err(invalid)?;
            }
            other => return Err(invalid(format!("a frame of kind {other} in a checkpoint"))),
        }
    };
    let faults = receiving.finish(manifest).await?;
    if !faults.is_empty() {
        net.stats.snapshot_faults.fetch_add(1, Relaxed);
        return Err(invalid(format!(
            "the copy failed verification ({} faults, the files removed to be sent again): {}",
            faults.len(),
            faults
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join("; ")
        )));
    }
    let copied = started.elapsed();
    let snapshot = Snapshot {
        meta,
        snapshot: Pinned::received(dir),
    };
    let response = shared
        .raft
        .install_full_snapshot(vote, snapshot)
        .await
        .map_err(|e| io::Error::other(format!("installing the checkpoint: {e}")))?;
    net.stats.snapshots_installed.fetch_add(1, Relaxed);
    net.log.info(
        "snapshot_received",
        &[
            ("lsn", index.into()),
            ("skipped", skipped.into()),
            (
                "copy_ms",
                u64::try_from(copied.as_millis()).unwrap_or(u64::MAX).into(),
            ),
            (
                "ms",
                u64::try_from(started.elapsed().as_millis())
                    .unwrap_or(u64::MAX)
                    .into(),
            ),
        ],
    );
    Out::json(kind::SNAPSHOT_COMMIT | kind::REPLY, &response)
}
