//! An archive in memory, for the tests of what is decided on the archive's
//! clock: with a directory's syncs under them their timings would be the
//! disk's.

#![allow(
    clippy::unused_async_trait_impl,
    reason = "the trait asks for futures; these have nothing to wait for"
)]

use std::collections::BTreeMap;
use std::fs;
use std::ops::Bound;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use super::{Archive, Error, ObjectInfo, Stored};

/// The bytes of each object and the moment it was written.
type Objects = BTreeMap<String, (Vec<u8>, SystemTime)>;

/// A clock that a test moves by hand: the archive's clock, in a simulation of
/// months. Clones share it.
#[derive(Clone, Debug)]
pub(crate) struct SimClock(Arc<Mutex<SystemTime>>);

impl SimClock {
    pub(crate) fn new(at: SystemTime) -> Self {
        Self(Arc::new(Mutex::new(at)))
    }

    pub(crate) fn now(&self) -> SystemTime {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set(&self, at: SystemTime) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = at;
    }

    pub(crate) fn advance(&self, by: Duration) {
        let at = self.now() + by;
        self.set(at);
    }
}

/// Objects by key, with the moment each was written. Clones share them.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemArchive {
    objects: Arc<Mutex<Objects>>,
    /// The clock that stamps the objects; the system's when there is none.
    clock: Option<SimClock>,
}

impl MemArchive {
    /// An archive whose objects are stamped by `clock`, to the second as S3's
    /// are.
    pub(crate) fn with_clock(clock: &SimClock) -> Self {
        Self {
            objects: Arc::default(),
            clock: Some(clock.clone()),
        }
    }

    /// Put an object without a file to read it from, as a test that sets up a
    /// year of them wants.
    pub(crate) fn insert(&self, key: &str, bytes: Vec<u8>) {
        let now = self.now();
        self.objects().insert(key.to_owned(), (bytes, now));
    }

    fn objects(&self) -> MutexGuard<'_, Objects> {
        self.objects.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now(&self) -> SystemTime {
        self.clock
            .as_ref()
            .map_or_else(SystemTime::now, SimClock::now)
    }
}

fn read(path: &Path) -> Result<Vec<u8>, Error> {
    fs::read(path).map_err(|e| Error::io("read", path, e))
}

impl Archive for MemArchive {
    async fn put(&self, key: &str, path: &Path) -> Result<(), Error> {
        let bytes = read(path)?;
        let now = self.now();
        self.objects().insert(key.to_owned(), (bytes, now));
        Ok(())
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, Error> {
        let bytes = read(path)?;
        let now = self.now();
        let mut objects = self.objects();
        if objects.contains_key(key) {
            return Ok(Stored::Existing);
        }
        objects.insert(key.to_owned(), (bytes, now));
        Ok(Stored::New)
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, Error> {
        let bytes = self
            .objects()
            .get(key)
            .map(|(bytes, _)| bytes.clone())
            .ok_or_else(|| Error::NotFound {
                key: key.to_owned(),
            })?;
        fs::write(path, &bytes).map_err(|e| Error::io("write", path, e))?;
        Ok(bytes.len() as u64)
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, Error> {
        Ok(self.objects().get(key).map(|(bytes, modified)| ObjectInfo {
            key: key.to_owned(),
            size: bytes.len() as u64,
            modified: *modified,
        }))
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, Error> {
        // The keys under the prefix are a run in the map: from the prefix, or from
        // what sorts after `start_after` if that is later.
        let from = start_after
            .filter(|after| *after >= prefix)
            .map_or_else(|| Bound::Included(prefix), Bound::Excluded);
        Ok(self
            .objects()
            .range::<str, _>((from, Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, (bytes, modified))| ObjectInfo {
                key: key.clone(),
                size: bytes.len() as u64,
                modified: *modified,
            })
            .collect())
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        self.objects().remove(key);
        Ok(())
    }
}
