//! Idle/proactive compaction: finds leaves whose dead/live ratio has
//! crossed a threshold and compacts them independent of any write ever
//! physically overflowing them.
//!
//! Why this needs to exist at all: `bat_tree::smo::split`'s `ByVersion`
//! branch already drops every non-surviving record when it runs — that
//! *is* compaction — but it's only ever reached from `on_overflow_node`,
//! itself only reached mid-write-traversal when a leaf's raw physical slot
//! count overflows (`MVBTSt::traversal_write_olc`/`traversal_write_olc_registered`).
//! A read-heavy table with few, infrequent writes to any given leaf (TPC-C's
//! `Warehouse`/`District` are the canonical example) can sit at a heavily
//! garbage-inflated dead/live ratio indefinitely between those rare
//! overflows — every OLAP scan over it pays to visit and discard that
//! garbage on every single pass in the meantime (see `bat_test::SCAN_TRACE`'s
//! per-table visited/matched breakdown).
//!
//! The mechanism below has two independent halves, each doing one job:
//!  - the read-only candidate scan (`RangeQueryIter::for_each_leaf_ratio`,
//!    `bat_query::iter_query`) — cheap, one packed-length read per leaf,
//!    no record-level work and no visibility check at all;
//!  - the forced compaction itself (`MVBTSt::compact_leaf_olc`,
//!    `bat_query::olc_query`) — the exact same latch/split/commit protocol
//!    a real physical overflow already gets, just triggered by dead ratio
//!    instead of raw slot count.

use std::fmt::Display;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread;
use std::time::Duration;

use crate::bat_query::interval::Interval;
use crate::bat_query::iter_query::RangeQueryIter;
use crate::bat_tree::mvbt::MVBTSt;

/// The dead-ratio threshold workloads default to when GC is on and no
/// caller-supplied value overrides it: a leaf qualifies for a forced
/// compaction once at least half its raw slots are dead. Low enough that a
/// realistic write pattern actually crosses it (see this module's own doc
/// on why a read-heavy leaf can otherwise sit at a garbage-inflated ratio
/// indefinitely), high enough that a sparsely-updated leaf isn't churned by
/// every sweep for a handful of dead entries.
pub const DEFAULT_VACUUM_DEAD_RATIO: f64 = 0.5;

/// The sweep interval workloads default to alongside
/// `DEFAULT_VACUUM_DEAD_RATIO`: frequent enough that a leaf crossing the
/// threshold doesn't sit ratio-inflated for long, infrequent enough that
/// the sweep itself (already lowest-OS-priority, see
/// `bat_db::database::lower_current_thread_priority`) stays a small
/// fraction of overall background CPU.
pub const DEFAULT_VACUUM_SWEEP_INTERVAL: Duration = Duration::from_secs(5);

pub fn spawn_vacuum_thread<
    const FAN_OUT: usize,
    const NUM_RECORDS: usize,
    Key: Default + Ord + Copy + Hash + Display + Sync + 'static,
    Payload: Display + Clone + Default + Sync + 'static,
>(
    tree: triomphe::Arc<MVBTSt<FAN_OUT, NUM_RECORDS, Key, Payload>>,
    dead_ratio_threshold: f64,
    sweep_interval: Duration,
    stop: std::sync::Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        crate::bat_db::database::lower_current_thread_priority();
        while !stop.load(Relaxed) {
            tree.compact_idle_pass(dead_ratio_threshold);
            if stop.load(Relaxed) {
                break;
            }
            thread::sleep(sweep_interval);
        }
    })
}

impl<
    const FAN_OUT: usize,
    const NUM_RECORDS: usize,
    Key: Default + Ord + Copy + Hash + Display + Sync + 'static,
    Payload: Display + Clone + Default + Sync + 'static,
> MVBTSt<FAN_OUT, NUM_RECORDS, Key, Payload>
{
    pub fn compact_idle_pass(&self, dead_ratio_threshold: f64) -> usize {
        let full_range = Interval::new(self.cold.min_key, self.cold.max_key);

        let mut candidates: Vec<Key> = Vec::new();
        // `new_snapshot` protects the interval between the clock draw and the
        // registration, in which a page could otherwise be reused.
        RangeQueryIter::new_snapshot(self, full_range).for_each_leaf_ratio(
            |fence, active, dead| {
                let total = active as u64 + dead as u64;
                if total > 0 && dead as f64 / total as f64 >= dead_ratio_threshold {
                    candidates.push(fence.lower);
                }
            },
        );

        candidates
            .into_iter()
            .filter(|&key| self.compact_leaf_olc(key, dead_ratio_threshold))
            .count()
    }
}
