//! Which commit markers are durable.
//!
//! A transaction is durable once an fsync covers its commit marker, and the
//! log names a marker by the start timestamp of its transaction. Only the
//! markers of one worker reach the log in the order of these timestamps,
//! because a worker runs one transaction at a time. Of two workers, the one
//! that started later may commit, and reach the disk, first. A maximum over
//! several workers would then cover a marker that is still waiting. The marks
//! are therefore kept per worker.

use crate::bat_record_model::tx_stamp::{TxStamp, WorkerId};
use crate::bat_record_model::version_info::{AtomicVersion, Version};
use crossbeam_utils::CachePadded;
use std::sync::OnceLock;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};

/// Workers per chunk. A chunk is allocated when its first worker commits, so
/// the marks need no `max_workers` and stay small for few workers.
const CHUNK: usize = 64;

type Chunk = Box<[CachePadded<WorkerMarks>]>;

/// The start timestamp of one worker's newest marker at each stage, or `0`
/// if there is none (start timestamps are always `>= 1`).
#[derive(Default)]
struct WorkerMarks {
    /// Handed to the log.
    submitted: AtomicVersion,
    /// In the file, together with everything the worker logged before it.
    written: AtomicVersion,
    /// Covered by an fsync.
    confirmed: AtomicVersion,
}

pub(crate) struct CommitMarks {
    chunks: Box<[OnceLock<Chunk>]>,
}

impl CommitMarks {
    pub(crate) fn new() -> Self {
        let workers = TxStamp::MAX_WORKER_ID as usize + 1;
        Self {
            chunks: (0..workers.div_ceil(CHUNK))
                .map(|_| OnceLock::new())
                .collect(),
        }
    }

    #[inline]
    fn of(&self, worker_id: WorkerId) -> &WorkerMarks {
        let worker = worker_id as usize;
        let chunk = self.chunks[worker / CHUNK]
            .get_or_init(|| (0..CHUNK).map(|_| CachePadded::default()).collect());
        &chunk[worker % CHUNK]
    }

    fn all(&self) -> impl Iterator<Item = (WorkerId, &WorkerMarks)> {
        self.chunks
            .iter()
            .enumerate()
            .filter_map(|(c, chunk)| Some((c, chunk.get()?)))
            .flat_map(|(c, chunk)| {
                (c * CHUNK..)
                    .zip(chunk.iter())
                    .map(|(worker, marks)| (worker as WorkerId, &**marks))
            })
    }

    /// Call this before the log gets the marker: a caller that waits for its
    /// own commit must find it here. Only the worker itself raises this mark,
    /// so a load and a store suffice.
    #[inline]
    pub(crate) fn submit(&self, marker: TxStamp) {
        let submitted = &self.of(marker.worker_id()).submitted;
        if submitted.load(Relaxed) < marker.ts_start() {
            submitted.store(marker.ts_start(), Release);
        }
    }

    /// The marker is in the file, but no fsync is known to cover it.
    #[inline]
    pub(crate) fn note_written(&self, marker: TxStamp) {
        self.of(marker.worker_id())
            .written
            .fetch_max(marker.ts_start(), Release);
    }

    /// An fsync that started after the marker was written has returned.
    #[inline]
    pub(crate) fn confirm(&self, marker: TxStamp) {
        let confirmed = &self.of(marker.worker_id()).confirmed;
        if confirmed.load(Relaxed) < marker.ts_start() {
            confirmed.fetch_max(marker.ts_start(), Release);
        }
    }

    /// The newest written marker of every worker that has an unconfirmed one.
    pub(crate) fn written_unconfirmed(&self) -> Vec<TxStamp> {
        self.all()
            .filter_map(|(worker, marks)| {
                let written = marks.written.load(Acquire);
                (written > marks.confirmed.load(Relaxed)).then(|| TxStamp::new(worker, written))
            })
            .collect()
    }

    /// First the version up to which every submitted marker is durable, or
    /// `None` if all of them are; then the newest durable marker, or `0`.
    ///
    /// Only workers that are behind count: one that has nothing pending may
    /// have committed last a long time ago.
    pub(crate) fn durable(&self) -> (Option<Version>, Version) {
        let (mut bound, mut newest) = (None, 0);
        for (_, marks) in self.all() {
            let confirmed = marks.confirmed.load(Acquire);
            if confirmed < marks.submitted.load(Acquire) {
                bound = Some(bound.map_or(confirmed, |b: Version| b.min(confirmed)));
            }
            newest = newest.max(confirmed);
        }
        (bound, newest)
    }
}
