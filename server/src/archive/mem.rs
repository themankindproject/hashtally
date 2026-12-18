//! An archive in memory, for the tests of what is decided on the archive's
//! clock: with a directory's syncs under them their timings would be the
//! disk's.

#![allow(
    clippy::unused_async_trait_impl,
    reason = "the trait asks for futures; these have nothing to wait for"
)]

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use super::{Archive, Error, ObjectInfo, Stored};

/// The bytes of each object and the moment it was written.
type Objects = BTreeMap<String, (Vec<u8>, SystemTime)>;

/// Objects by key, with the moment each was written. Clones share them.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemArchive {
    objects: Arc<Mutex<Objects>>,
}

impl MemArchive {
    fn objects(&self) -> MutexGuard<'_, Objects> {
        self.objects.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn read(path: &Path) -> Result<Vec<u8>, Error> {
    fs::read(path).map_err(|e| Error::io("read", path, e))
}

impl Archive for MemArchive {
    async fn put(&self, key: &str, path: &Path) -> Result<(), Error> {
        let bytes = read(path)?;
        self.objects()
            .insert(key.to_owned(), (bytes, SystemTime::now()));
        Ok(())
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, Error> {
        let bytes = read(path)?;
        let mut objects = self.objects();
        if objects.contains_key(key) {
            return Ok(Stored::Existing);
        }
        objects.insert(key.to_owned(), (bytes, SystemTime::now()));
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
        Ok(self
            .objects()
            .iter()
            .filter(|(key, _)| {
                key.starts_with(prefix) && start_after.is_none_or(|after| key.as_str() > after)
            })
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
