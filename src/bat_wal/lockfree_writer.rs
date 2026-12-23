use crate::bat_crud_model::crud_operation::CRUDOperation;
use crate::bat_record_model::tx_stamp::{TxStamp, WorkerId};
use crate::bat_record_model::version_info::{AtomicVersion, Version};
use crate::bat_sync::clock::GlobalClock;
use crate::bat_wal::commit_marks::CommitMarks;
use crate::bat_wal::record::{self, WalEntry, WalRecord};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use crossbeam_utils::CachePadded;
use std::cmp::Ord;
use std::fmt::Display;
use std::fs::{File, OpenOptions};
use std::hash::Hash;
use std::io;
use std::marker::PhantomData;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use triomphe::Arc;

/// How often `wait_flushed` looks for the next fsync.
const FLUSH_POLL: Duration = Duration::from_micros(20);

/// Alternative to [`WalWriter`](crate::bat_wal::writer::WalWriter) that
/// replaces its channel + single background-thread append path with the
/// pattern its own doc comment used to describe only in the small ("minting
/// a version is a plain atomic fetch_add") sense: appending a record is now
/// *also* just an atomic `fetch_add` (reserving a byte range in `tail`) plus
/// a positioned `pwrite` (`FileExt::write_at`) — every calling thread writes
/// its own bytes straight into the file, with no channel hand-off to a
/// dedicated writer thread and no lock ever taken on the file itself.
///
/// # Why this is safe without a lock
/// POSIX `pwrite` is *positioned* I/O: it never consults or mutates the
/// file's shared byte-offset cursor (unlike plain `write`/an `O_APPEND` fd),
/// so two threads calling it concurrently with disjoint `(offset, len)`
/// ranges — guaranteed here because `tail.fetch_add` hands out disjoint
/// ranges — never race on the same bytes, the same way two threads writing
/// to disjoint slices of an in-memory buffer wouldn't.
///
/// # What this trades away: interior holes on crash
/// The existing `WalWriter` appends strictly in the order its one
/// background thread drains its channel, so *any* incomplete data can only
/// ever be a torn *suffix*. Here, thread A can reserve a low offset and
/// then stall or the whole process can die before its `pwrite` lands,
/// while thread B's later-offset `pwrite` has already completed and even
/// reached disk (the kernel flushes dirty pages in the background on its
/// own schedule, independent of this writer's own fsync loop) — leaving an
/// *interior* hole of unwritten (zero) bytes with valid, durable records
/// both before *and* after it.
///
/// `bat_wal::recovery::replay`/`replay_database`/`replay_two_tables` handle
/// this: they scan via `record::resync_next` rather than a plain
/// `read_frame` loop, which skips forward past a hole (or any other
/// unparseable run of bytes) instead of stopping at the first one — see
/// that function's doc for why that's safe and `tests/wal_integration_tests.rs`'s
/// `replay_recovers_records_after_an_interior_hole` for a file built with a
/// hand-placed hole recovering records on both sides of it. This closes the
/// correctness gap that used to keep this type out of the production
/// WAL-attach path entirely; it still isn't wired into
/// `MVBTSt`/`Database`'s `attach_wal` (that's a separate integration task —
/// swapping a concrete `WalWriter` for a writer that can be either kind
/// throughout `version_handle.rs`/`mvbt.rs`/`database.rs`), and `LocalBatch`
/// still has no timeout-based flush for bursty/sporadic call patterns (see
/// that type's doc) — but the writer's own on-disk format is no longer the
/// blocker.
///
/// # Durability watermark under concurrent completion
/// Writers can *complete* out of order (thread B's `pwrite` can finish
/// before thread A's, even though A reserved the earlier offset), so
/// neither an offset nor a timestamp shared by all writers tells what is
/// durable. `marks` therefore follows the commit markers of each worker:
/// - `submitted` is set before the marker is written, or before it enters a
///   `LocalBatch` of `LockFreeWalBackend`.
/// - `written` is set *after* the `pwrite` with the marker has returned. A
///   worker's earlier records are then in the file as well.
/// - The background fsync thread notes `written` for all workers, calls
///   `sync_data`, and confirms exactly what it had noted.
///
/// A worker that stalls between its reservation and its `pwrite` thus holds
/// back the watermark for its own marker, and `hardened_version()` never
/// claims a hole. The other workers need not wait for it, because recovery
/// skips the hole.
pub struct LockFreeWalWriter<Key, Payload> {
    file: Arc<File>,
    /// Next byte offset to hand out. Every `enqueue` claims `[old, old+len)`
    /// via `fetch_add` and writes exactly there — disjoint by construction,
    /// so no two calls ever contend for the same bytes.
    /// Padded: every flush changes it, and every commit reads `marks`.
    tail: CachePadded<AtomicU64>,
    /// `tail` right after `open`: as long as both are equal, nothing was
    /// written.
    start_tail: u64,
    /// Which commit markers are durable — see the struct doc's "Durability
    /// watermark" section.
    marks: Arc<CommitMarks>,
    /// Largest `ts_start` of *any* record (`Write` or `Commit`), written and
    /// synced — `wait_flushed` needs this, not `marks`: `WalWriter::wait_flushed`
    /// unblocks once its record's containing batch is fsynced, full stop,
    /// regardless of whether that record was a bare `Write` (most callers —
    /// see this module's own tests, which never log a `Commit` at all).
    /// Gating `wait_flushed` on `marks` instead would hang forever
    /// waiting for a `Commit` that may never come. A maximum over all
    /// threads, so it is reliable only while a single thread writes.
    applied_any_max: Arc<AtomicVersion>,
    flushed_any: Arc<AtomicVersion>,
    /// Closing this (via `Drop`) is what wakes the fsync thread out of its
    /// `recv_timeout` immediately (as `Disconnected`) instead of it having
    /// to wait out a full `flush_interval` on shutdown — the same idiom
    /// `WalWriter` uses for its data channel, just carrying no payload here
    /// since actual records never travel through a channel in this writer.
    _stop: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
    _marker: PhantomData<fn(Key, Payload)>,
}

impl<Key: Ord + Copy + Hash + Display, Payload: Clone> LockFreeWalWriter<Key, Payload> {
    pub fn open(path: &Path, flush_interval: Duration) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).write(true).open(path)?;
        let start_tail = file.metadata()?.len();

        let file = Arc::new(file);
        let marks = Arc::new(CommitMarks::new());
        let applied_any_max = Arc::new(AtomicVersion::new(0));
        let flushed_any = Arc::new(AtomicVersion::new(0));

        let (stop_tx, stop_rx) = bounded::<()>(0);

        let thread = {
            let file = file.clone();
            let marks = marks.clone();
            let applied_any_max = applied_any_max.clone();
            let flushed_any = flushed_any.clone();
            thread::spawn(move || {
                Self::fsync_loop(
                    file,
                    stop_rx,
                    flush_interval,
                    marks,
                    applied_any_max,
                    flushed_any,
                )
            })
        };

        Ok(Self {
            file,
            tail: CachePadded::new(AtomicU64::new(start_tail)),
            start_tail,
            marks,
            applied_any_max,
            flushed_any,
            _stop: Some(stop_tx),
            thread: Some(thread),
            _marker: PhantomData,
        })
    }

    fn fsync_loop(
        file: Arc<File>,
        stop: Receiver<()>,
        flush_interval: Duration,
        marks: Arc<CommitMarks>,
        applied_any_max: Arc<AtomicVersion>,
        flushed_any: Arc<AtomicVersion>,
    ) {
        loop {
            match stop.recv_timeout(flush_interval) {
                Ok(()) => unreachable!("stop channel only ever closes, never sends"),
                Err(RecvTimeoutError::Timeout) => {}
                // Owning writer dropped: one last sync-and-publish so
                // nothing enqueued just before shutdown is left unflushed,
                // then exit.
                Err(RecvTimeoutError::Disconnected) => {
                    Self::sync_and_publish(&file, &marks, &applied_any_max, &flushed_any);
                    return;
                }
            }

            Self::sync_and_publish(&file, &marks, &applied_any_max, &flushed_any);
        }
    }

    fn sync_and_publish(
        file: &File,
        marks: &CommitMarks,
        applied_any_max: &AtomicVersion,
        flushed_any: &AtomicVersion,
    ) {
        // Read before the sync: it covers only what was written before it.
        let written = marks.written_unconfirmed();
        let any_max = applied_any_max.load(Acquire);

        // Same "retry indefinitely" policy as `WalWriter::flush_loop` — a
        // transient I/O error gets a chance to clear rather than either
        // silently dropping durability or panicking the process.
        while file.sync_data().is_err() {
            thread::sleep(Duration::from_millis(50));
        }

        for marker in written {
            marks.confirm(marker);
        }
        if any_max != 0 {
            flushed_any.store(any_max, Relaxed);
        }
    }

    pub fn wait_flushed(&self, ts: Version) {
        while self.flushed_any.load(Relaxed) < ts {
            thread::sleep(FLUSH_POLL);
        }
    }

    /// Every commit marker handed to this writer so far whose transaction
    /// started at or before this version is durable. `Version::MAX` before
    /// the first record, `0` while no marker is durable.
    pub fn hardened_version(&self) -> Version {
        match self.marks.durable() {
            (Some(bound), _) => bound,
            (None, 0) if self.tail.load(Relaxed) == self.start_tail => Version::MAX,
            (None, newest) => newest,
        }
    }

    /// Announces a commit marker that is still in a `LocalBatch`, so that
    /// `hardened_version` waits for it.
    pub(crate) fn submit_commit(&self, stamp: TxStamp) {
        self.marks.submit(stamp);
    }
}

impl<Key: Ord + Copy + Hash + Display, Payload: Clone + record::WalPayload>
    LockFreeWalWriter<Key, Payload>
{
    /// Lock-free counterpart to `WalWriter::start_commit_logged`.
    pub fn start_commit_logged(
        &self,
        clock: &GlobalClock,
        worker_id: WorkerId,
        build: impl FnOnce(Version) -> CRUDOperation<Key, Payload>,
    ) -> TxStamp {
        let stamp = TxStamp::new(worker_id, clock.next_timestamp());
        self.log_with_stamp(stamp, build);
        stamp
    }

    /// Lock-free counterpart to `WalWriter::log_with_stamp`.
    pub fn log_with_stamp(
        &self,
        stamp: TxStamp,
        build: impl FnOnce(Version) -> CRUDOperation<Key, Payload>,
    ) {
        let entry = WalEntry::Write(WalRecord {
            stamp,
            op: build(stamp.ts_start()),
        });

        let mut framed = Vec::with_capacity(record::entry_size_hint(&entry));
        record::encode_entry_framed(&entry, &mut framed);

        self.enqueue_bytes(stamp.ts_start(), None, &framed);
    }

    /// Lock-free counterpart to `WalWriter::log_commit`.
    pub fn log_commit(&self, stamp: TxStamp, ts_commit: Version) {
        let entry = WalEntry::Commit { stamp, ts_commit };
        let mut framed = Vec::with_capacity(record::entry_size_hint::<Key, Payload>(&entry));
        record::encode_entry_framed::<Key, Payload>(&entry, &mut framed);

        self.enqueue_bytes(stamp.ts_start(), Some(stamp), &framed);
    }

    /// Lock-free counterpart to `WalWriter::start_commit_logged_for_table`.
    pub fn start_commit_logged_for_table(
        &self,
        table_id: record::TableId,
        clock: &GlobalClock,
        worker_id: WorkerId,
        build: impl FnOnce(Version) -> CRUDOperation<Key, Payload>,
    ) -> TxStamp {
        let stamp = TxStamp::new(worker_id, clock.next_timestamp());
        self.log_with_stamp_for_table(table_id, stamp, build);
        stamp
    }

    /// Lock-free counterpart to `WalWriter::log_with_stamp_for_table`.
    pub fn log_with_stamp_for_table(
        &self,
        table_id: record::TableId,
        stamp: TxStamp,
        build: impl FnOnce(Version) -> CRUDOperation<Key, Payload>,
    ) {
        let entry = WalEntry::Write(WalRecord {
            stamp,
            op: build(stamp.ts_start()),
        });
        // +4: the table id this framing adds on top of `encode_entry_framed`'s
        // plain shape — see `record::encode_entry_for_table_framed`'s doc.
        let mut framed = Vec::with_capacity(record::entry_size_hint(&entry) + 4);
        record::encode_entry_for_table_framed(table_id, &entry, &mut framed);

        self.enqueue_bytes(stamp.ts_start(), None, &framed);
    }

    /// Lock-free counterpart to `WalWriter::log_commit_for_table`.
    pub fn log_commit_for_table(&self, stamp: TxStamp, ts_commit: Version) {
        let entry = WalEntry::Commit { stamp, ts_commit };
        let mut framed = Vec::with_capacity(record::entry_size_hint::<Key, Payload>(&entry) + 4);
        record::encode_entry_for_table_framed::<Key, Payload>(
            record::TABLE_ID_COMMIT_SENTINEL,
            &entry,
            &mut framed,
        );

        self.enqueue_bytes(stamp.ts_start(), Some(stamp), &framed);
    }

    /// `newest_commit` is the newest commit marker in `bytes`.
    fn enqueue_bytes(&self, max_ts_start: Version, newest_commit: Option<TxStamp>, bytes: &[u8]) {
        if let Some(marker) = newest_commit {
            self.marks.submit(marker);
        }

        let len = bytes.len() as u64;
        let offset = self.tail.fetch_add(len, Relaxed);

        let mut written = 0usize;
        while written < bytes.len() {
            match self
                .file
                .write_at(&bytes[written..], offset + written as u64)
            {
                Ok(0) => thread::sleep(Duration::from_millis(50)), // no progress - treat like an error, see below
                Ok(n) => written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                // Same "retry indefinitely" policy as `WalWriter::flush_loop`
                // — see that method's doc for why neither dropping nor
                // panicking is acceptable here.
                Err(_) => thread::sleep(Duration::from_millis(50)),
            }
        }

        // Only now, after the last `pwrite` has returned.
        if let Some(marker) = newest_commit {
            self.marks.note_written(marker);
        }
        self.applied_any_max.fetch_max(max_ts_start, Release);
    }

    pub fn flush_batch(&self, batch: &mut LocalBatch<Key, Payload>) {
        if batch.bytes.is_empty() {
            return;
        }
        self.enqueue_bytes(batch.max_ts_start, batch.newest_commit, &batch.bytes);
        batch.bytes.clear();
        batch.records = 0;
        batch.max_ts_start = 0;
        batch.newest_commit = None;
    }
}

/// A single thread's own uncommitted-to-disk records, accumulated locally
/// before being handed to the writer as one group. This is "group commit"
/// applied per writer thread instead of across all of them via a shared
/// channel + dedicated background thread (that's what `WalWriter` already
/// does): the benchmark in `tests/wal_writer_throughput_bench.rs` found
/// `LockFreeWalWriter`'s one-`pwrite`-per-record hot path loses badly to
/// `WalWriter`'s batched `write_all` past a couple of threads, because it
/// pays a full syscall (and, on a shared growing file, likely some
/// filesystem-level inode-extension serialization — see that benchmark
/// file's write-up) for every single record. Batching a handful of one
/// thread's own records into a single `pwrite` closes most of that gap
/// while keeping the property that made this writer worth trying in the
/// first place: no cross-thread coordination beyond the shared atomic
/// `tail` — `LocalBatch` itself touches nothing shared at all, so N threads
/// batching concurrently never contend with each other except at the
/// `fetch_add` (and, briefly, at `pwrite`) each one does when it flushes.
///
/// Purely a client-side accumulator: owned by whichever thread creates it,
/// never shared. Caller decides the flush policy (`flush_batch` whenever
/// `len()` hits some threshold — see the benchmark for exactly that — or on
/// every call, which degenerates to the same one-`pwrite`-per-record
/// behavior `enqueue` already gives you). A caller that wants a latency
/// bound on records sitting unflushed during a lull (this type has none —
/// unlike `WalWriter`'s `GROUP_COMMIT_LINGER`, nothing here ever flushes a
/// partially-filled batch on a timer) must flush explicitly at whatever
/// point in its own logic marks "this thread has nothing else pending".
pub struct LocalBatch<Key, Payload> {
    bytes: Vec<u8>,
    records: usize,
    max_ts_start: Version,
    /// The newest commit marker. All records of a batch are of one worker.
    newest_commit: Option<TxStamp>,
    _marker: PhantomData<fn(Key, Payload)>,
}

impl<Key, Payload> Default for LocalBatch<Key, Payload> {
    fn default() -> Self {
        Self {
            bytes: Vec::new(),
            records: 0,
            max_ts_start: 0,
            newest_commit: None,
            _marker: PhantomData,
        }
    }
}

impl<Key: Ord + Copy + Hash + Display, Payload: Clone + record::WalPayload>
    LocalBatch<Key, Payload>
{
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of records accumulated since the last flush — what a caller
    /// compares against its own batch-size threshold to decide when to call
    /// `LockFreeWalWriter::flush_batch`.
    pub fn len(&self) -> usize {
        self.records
    }

    pub fn is_empty(&self) -> bool {
        self.records == 0
    }

    pub fn push_write(
        &mut self,
        stamp: TxStamp,
        build: impl FnOnce(Version) -> CRUDOperation<Key, Payload>,
    ) {
        let op = build(stamp.ts_start());
        record::encode_entry_framed(&WalEntry::Write(WalRecord { stamp, op }), &mut self.bytes);
        self.max_ts_start = self.max_ts_start.max(stamp.ts_start());
        self.records += 1;
    }

    /// Appends one `Commit` marker to this batch — see `push_write`'s doc.
    pub fn push_commit(&mut self, stamp: TxStamp, ts_commit: Version) {
        record::encode_entry_framed::<Key, Payload>(
            &WalEntry::Commit { stamp, ts_commit },
            &mut self.bytes,
        );
        self.max_ts_start = self.max_ts_start.max(stamp.ts_start());
        self.newest_commit = Some(stamp);
        self.records += 1;
    }

    /// Table-tagged counterpart to `push_write` — see `record::encode_entry_for_table_framed`.
    pub fn push_write_for_table(
        &mut self,
        table_id: record::TableId,
        stamp: TxStamp,
        build: impl FnOnce(Version) -> CRUDOperation<Key, Payload>,
    ) {
        let op = build(stamp.ts_start());
        record::encode_entry_for_table_framed(
            table_id,
            &WalEntry::Write(WalRecord { stamp, op }),
            &mut self.bytes,
        );
        self.max_ts_start = self.max_ts_start.max(stamp.ts_start());
        self.records += 1;
    }

    /// Table-tagged counterpart to `push_commit` — always tagged with
    /// `record::TABLE_ID_COMMIT_SENTINEL`, same as `WalWriter::log_commit_for_table`.
    pub fn push_commit_for_table(&mut self, stamp: TxStamp, ts_commit: Version) {
        record::encode_entry_for_table_framed::<Key, Payload>(
            record::TABLE_ID_COMMIT_SENTINEL,
            &WalEntry::Commit { stamp, ts_commit },
            &mut self.bytes,
        );
        self.max_ts_start = self.max_ts_start.max(stamp.ts_start());
        self.newest_commit = Some(stamp);
        self.records += 1;
    }
}

impl<Key, Payload> Drop for LockFreeWalWriter<Key, Payload> {
    fn drop(&mut self) {
        self._stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
