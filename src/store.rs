//! The contract between the cache coordinator and the disk engine. Rule IDs
//! are in `docs/HYBRID-CACHE.md`. All calls run on the one disk thread (T2).

use sha2::{Digest, Sha256};

/// What a file holds. An image is shared only within one tenant (S2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    Session,
    Image,
}

/// SHA-256 of the tenant, and SHA-256 of the session id or the image bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub tenant: [u8; 32],
    pub kind: Kind,
    pub id: [u8; 32],
}

/// Unix seconds. `last_use` is the file mtime. Expiry is `last_use + ttl`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Times {
    pub created: u64,
    pub last_use: u64,
    pub ttl: u64,
}

/// One file, from the header and the file metadata only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: Key,
    pub times: Times,
    pub payload_len: u64,
    /// Allocated bytes on the volume, for the C1 accounting.
    pub allocated: u64,
}

/// Store-level faults. A bad file is not a fault: it is a clean miss (S4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// No space for this write. Deletes still work.
    Full,
    Io,
    /// The path or its volume is absent.
    Missing,
    /// Another process holds the store.
    Locked,
    /// The directory is not ours. Delete nothing.
    Foreign,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written {
    /// The file survives a proxy crash or restart (S3).
    Saved { allocated: u64 },
    /// `wanted` was false before the rename. Nothing changed on disk.
    Dropped,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Space {
    /// Allocated bytes of all our files, also temporary ones.
    pub used: u64,
    /// Bytes that the volume can still give to this user.
    pub free: u64,
}

/// The disk engine. A test can use a fake that hangs or fails.
pub trait Store: Send {
    /// The next batch of at most 256 files, and true when the scan is complete.
    /// Deletes temporary files, bad headers and files from the future (S4, C2).
    fn scan(&mut self, now: u64, max_ttl: u64) -> Result<(Vec<Entry>, bool), Fault>;
    /// `None` is a clean miss. A bad file is deleted first.
    fn read(&mut self, key: &Key) -> Result<Option<(Entry, Vec<u8>)>, Fault>;
    /// Replace the file. `wanted` is checked just before the rename (T2).
    fn write(
        &mut self,
        key: &Key,
        times: Times,
        payload: &[u8],
        wanted: &dyn Fn() -> bool,
    ) -> Result<Written, Fault> {
        self.write_sum(key, times, payload, &Sha256::digest(payload).into(), wanted)
    }
    /// `write` for a caller that already has the SHA-256 of the payload.
    fn write_sum(
        &mut self,
        key: &Key,
        times: Times,
        payload: &[u8],
        sum: &[u8; 32],
        wanted: &dyn Fn() -> bool,
    ) -> Result<Written, Fault>;
    /// Set `last_use`. False: the file is absent, so write it again (S2).
    fn touch(&mut self, key: &Key, last_use: u64) -> Result<bool, Fault>;
    /// Ok also when the file is already absent and the store is reachable.
    fn delete(&mut self, key: &Key) -> Result<(), Fault>;
    fn space(&mut self) -> Result<Space, Fault>;
    /// The complete open procedure and one small synced test write (T5).
    fn probe(&mut self) -> Result<(), Fault>;
}
