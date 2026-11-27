//! M3 P4: official redb conformance hook reminders, memory-vs-redb
//! differential runs, and 16×1,000 concurrent CAS / next_id scale tests.
//!
//! `conformance::run_all` on redb (including G7/G8) is already part of the
//! default suite as `redb_conformance_run_all` in `tests/kv_engine.rs`. This
//! file does not replace or shrink that suite, and it does not change the
//! smaller in-suite CAS case (8×25) in `ferrolap-catalog::conformance`.

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ferrolap_catalog::MemMetaStore;
use ferrolap_catalog::conformance;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, KeyRange, LeaseId, MetaError, MetaKey, MetaOp, MetaResult, MetaStore,
    ReadOptions, Revision,
};
use ferrolap_meta_local::RedbMetaStore;
use tokio::sync::Barrier;

const READ: ReadOptions = ReadOptions {
    min_revision: None,
    consistency: ferrolap_catalog::ReadConsistency::Linearizable,
};
const LONG_TTL: Duration = Duration::from_secs(3600);
const KEY_COUNT: usize = 32;
const DIFF_STEPS: u32 = 300;
const DIFF_SEEDS: &[u64] = &[1, 7, 42, 99, 20261127];
const CAS_WRITERS: usize = 16;
const CAS_ITERS: u32 = 1_000;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-redb-p4-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn db_path(&self) -> PathBuf {
        self.0.join("ferrolap.redb")
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_redb(dir: &ScratchDir) -> RedbMetaStore {
    RedbMetaStore::open(dir.db_path()).expect("open redb MetaStore")
}

fn key(index: usize) -> MetaKey {
    MetaKey::new(format!("p4/k/{index:02}"))
}

fn value(tag: u32) -> Bytes {
    Bytes::from(format!("v{tag}"))
}

/// Deterministic SplitMix64; no new crate dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn usize(&mut self, n: usize) -> usize {
        assert!(n > 0);
        (self.next() as usize) % n
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.usize(items.len())]
    }
}

#[derive(Default)]
struct Shadow {
    entries: HashMap<MetaKey, Bytes>,
    leases: Vec<LeaseId>,
}

fn sequences() -> [IdSequence; 8] {
    [
        IdSequence::Db,
        IdSequence::Table,
        IdSequence::Partition,
        IdSequence::Txn,
        IdSequence::Stage,
        IdSequence::RlJob,
        IdSequence::Node,
        IdSequence::Pin,
    ]
}

fn build_batch(rng: &mut Rng, shadow: &Shadow, step: u32) -> Vec<MetaOp> {
    let n = rng.usize(4) + 1;
    (0..n)
        .map(|i| {
            let k = key(rng.usize(KEY_COUNT));
            match rng.usize(6) {
                0 => MetaOp::Put {
                    key: k,
                    value: value(step.wrapping_mul(10) + i as u32),
                },
                1 => MetaOp::Delete { key: k },
                2 => MetaOp::Expect {
                    key: k.clone(),
                    expected: shadow.entries.get(&k).cloned(),
                },
                3 => MetaOp::Expect {
                    key: k,
                    expected: Some(value(0xFFFF_FFFF)),
                },
                4 => MetaOp::Expect {
                    key: k,
                    expected: None,
                },
                _ => match shadow.leases.first().copied() {
                    Some(lease) if rng.usize(2) == 0 => MetaOp::PutLeased {
                        key: k,
                        value: value(step.wrapping_mul(10) + i as u32),
                        lease,
                    },
                    _ => MetaOp::Put {
                        key: k,
                        value: value(step.wrapping_mul(3) + 7),
                    },
                },
            }
        })
        .collect()
}

fn apply_shadow(shadow: &mut Shadow, ops: &[MetaOp], outcome: &MetaResult<BatchOutcome>) {
    let Ok(BatchOutcome::Applied { .. }) = outcome else {
        return;
    };
    for op in ops {
        match op {
            MetaOp::Put { key, value } | MetaOp::PutLeased { key, value, .. } => {
                shadow.entries.insert(key.clone(), value.clone());
            }
            MetaOp::Delete { key } => {
                shadow.entries.remove(key);
            }
            MetaOp::Expect { .. } => {}
        }
    }
}

async fn snapshot<S: MetaStore>(store: &S) -> MetaResult<(Revision, Vec<(MetaKey, Bytes)>)> {
    let first = store.list(KeyRange::all(), 64, None, READ).await?;
    let revision = first.revision;
    let mut pairs = first.pairs;
    let mut cursor = first.next;
    while let Some(next) = cursor {
        let page = store.list(KeyRange::all(), 64, Some(next), READ).await?;
        assert_eq!(page.revision, revision, "paginated list revision changed");
        pairs.extend(page.pairs);
        cursor = page.next;
    }
    Ok((revision, pairs))
}

async fn assert_same_on_step<M, R>(
    step: u32,
    seed: u64,
    mem: &M,
    redb: &R,
    rng: &mut Rng,
    shadow: &mut Shadow,
) where
    M: MetaStore,
    R: MetaStore,
{
    match rng.usize(8) {
        0..=2 => {
            let ops = build_batch(rng, shadow, step);
            let left = mem.write_batch(ops.clone()).await;
            let right = redb.write_batch(ops.clone()).await;
            assert_eq!(left, right, "seed {seed} step {step}: write_batch {ops:?}");
            apply_shadow(shadow, &ops, &left);
        }
        3 => {
            let k = key(rng.usize(KEY_COUNT));
            let min = if rng.usize(5) == 0 {
                Some(Revision(u64::from(step).saturating_add(1_000_000)))
            } else {
                None
            };
            let opt = ReadOptions {
                min_revision: min,
                consistency: ferrolap_catalog::ReadConsistency::Linearizable,
            };
            let left = mem.get(k.as_slice(), opt).await;
            let right = redb.get(k.as_slice(), opt).await;
            assert_eq!(left, right, "seed {seed} step {step}: get {k:?}");
        }
        4 => {
            let n = rng.usize(5) + 1;
            let keys: Vec<_> = (0..n).map(|_| key(rng.usize(KEY_COUNT))).collect();
            let left = mem.get_many(&keys, READ).await;
            let right = redb.get_many(&keys, READ).await;
            assert_eq!(left, right, "seed {seed} step {step}: get_many {keys:?}");
        }
        5 => {
            let prefix = if rng.usize(2) == 0 {
                KeyRange::all()
            } else {
                KeyRange::prefix(b"p4/k/0")
            };
            let limit = rng.usize(8) + 1;
            let left = mem.list(prefix.clone(), limit, None, READ).await;
            let right = redb.list(prefix, limit, None, READ).await;
            assert_eq!(left, right, "seed {seed} step {step}: list");
        }
        6 => {
            let seq = *rng.pick(&sequences());
            let n = rng.usize(4) as u64;
            let left = mem.next_id(seq, n).await;
            let right = redb.next_id(seq, n).await;
            assert_eq!(left, right, "seed {seed} step {step}: next_id {seq:?} {n}");
        }
        _ => match rng.usize(4) {
            0 => {
                let left = mem.lease_grant(LONG_TTL).await;
                let right = redb.lease_grant(LONG_TTL).await;
                assert_eq!(left, right, "seed {seed} step {step}: lease_grant");
                if let Ok(info) = left {
                    shadow.leases.push(info.id);
                }
            }
            1 if !shadow.leases.is_empty() => {
                let id = shadow.leases[rng.usize(shadow.leases.len())];
                let left = mem.lease_keep_alive(id).await;
                let right = redb.lease_keep_alive(id).await;
                assert_eq!(left, right, "seed {seed} step {step}: keep_alive {id:?}");
            }
            2 if !shadow.leases.is_empty() => {
                let index = rng.usize(shadow.leases.len());
                let id = shadow.leases[index];
                let left = mem.lease_revoke(id).await;
                let right = redb.lease_revoke(id).await;
                assert_eq!(left, right, "seed {seed} step {step}: revoke {id:?}");
                if left.is_ok() {
                    shadow.leases.remove(index);
                    // Revoke deletes bound keys; take a snapshot later to confirm.
                }
            }
            _ => {
                // Unknown or already-revoked lease must fail the same way.
                let missing = LeaseId(1_000_000 + u64::from(step));
                let ops = vec![MetaOp::PutLeased {
                    key: key(0),
                    value: value(step),
                    lease: missing,
                }];
                let left = mem.write_batch(ops.clone()).await;
                let right = redb.write_batch(ops).await;
                assert_eq!(
                    left, right,
                    "seed {seed} step {step}: PutLeased missing lease"
                );
                assert_eq!(
                    left,
                    Err(MetaError::LeaseNotFound(missing)),
                    "seed {seed} step {step}: missing lease must be LeaseNotFound"
                );
            }
        },
    }
}

async fn run_differential(seed: u64) {
    let dir = ScratchDir::new(&format!("diff-{seed}"));
    let mem = MemMetaStore::new();
    let redb = open_redb(&dir);
    assert_eq!(mem.limits(), redb.limits(), "limits must match");
    let mut rng = Rng(seed);
    let mut shadow = Shadow::default();
    for step in 0..DIFF_STEPS {
        assert_same_on_step(step, seed, &mem, &redb, &mut rng, &mut shadow).await;
    }
    let left = snapshot(&mem).await.expect("memory snapshot");
    let right = snapshot(&redb).await.expect("redb snapshot");
    assert_eq!(
        left, right,
        "seed {seed}: final snapshots diverged after {DIFF_STEPS} steps"
    );
}

#[tokio::test]
async fn redb_conformance_run_all_is_fully_green() {
    // Official hook for this PR: a fresh factory per case, including G7/G8.
    // Scratch dirs must outlive run_all dropping each store.
    let dirs = Mutex::new(Vec::new());
    conformance::run_all(|| {
        let dir = ScratchDir::new("run-all");
        let store = Arc::new(open_redb(&dir));
        dirs.lock().expect("scratch dir list").push(dir);
        store
    })
    .await;
}

#[tokio::test]
async fn memory_and_redb_agree_on_seeded_random_sequences() {
    for &seed in DIFF_SEEDS {
        run_differential(seed).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_cas_16x1000_has_one_winner_per_version() {
    let dir = ScratchDir::new("cas-16x1000");
    let store = Arc::new(open_redb(&dir));
    let key = MetaKey::new("p4/cas/counter");
    let start = store
        .write_batch(vec![MetaOp::Put {
            key: key.clone(),
            value: Bytes::from_static(b"0"),
        }])
        .await
        .expect("seed counter");
    let BatchOutcome::Applied { .. } = start else {
        panic!("seed counter must apply, got {start:?}");
    };

    let barrier = Arc::new(Barrier::new(CAS_WRITERS));
    let wins = Arc::new(Mutex::new(Vec::<(u32, Revision)>::new()));
    let started = Instant::now();
    let tasks: Vec<_> = (0..CAS_WRITERS)
        .map(|_| {
            let store = Arc::clone(&store);
            let key = key.clone();
            let barrier = Arc::clone(&barrier);
            let wins = Arc::clone(&wins);
            tokio::spawn(async move {
                barrier.wait().await;
                for _ in 0..CAS_ITERS {
                    loop {
                        let current = store
                            .get(key.as_slice(), READ)
                            .await
                            .expect("counter exists")
                            .expect("counter exists");
                        let count: u32 = std::str::from_utf8(&current)
                            .expect("UTF-8")
                            .parse()
                            .expect("decimal counter");
                        let outcome = store
                            .write_batch(vec![
                                MetaOp::Expect {
                                    key: key.clone(),
                                    expected: Some(current),
                                },
                                MetaOp::Put {
                                    key: key.clone(),
                                    value: Bytes::from((count + 1).to_string()),
                                },
                            ])
                            .await
                            .expect("counter CAS");
                        if let BatchOutcome::Applied { revision } = outcome {
                            wins.lock().expect("wins").push((count, revision));
                            break;
                        }
                    }
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.expect("worker");
    }
    let elapsed = started.elapsed();
    let applied = CAS_WRITERS * CAS_ITERS as usize;
    // Throughput is recorded only; it is not a pass/fail gate.
    eprintln!(
        "p4 cas {CAS_WRITERS}×{CAS_ITERS}: {applied} applied in {:.3}s ({:.1} applied/s)",
        elapsed.as_secs_f64(),
        applied as f64 / elapsed.as_secs_f64().max(f64::EPSILON)
    );

    let final_value = store
        .get(key.as_slice(), READ)
        .await
        .expect("final get")
        .expect("counter present");
    assert_eq!(
        final_value,
        Bytes::from((applied).to_string()),
        "all increments must be retained"
    );

    let mut wins = wins.lock().expect("wins").clone();
    assert_eq!(wins.len(), applied, "every increment must have one winner");
    wins.sort_by_key(|(from, _)| *from);
    for (index, (from, _)) in wins.iter().enumerate() {
        assert_eq!(
            *from, index as u32,
            "each version must have exactly one winner"
        );
    }
    let mut revisions: Vec<_> = wins.iter().map(|(_, revision)| *revision).collect();
    revisions.sort();
    assert!(
        revisions.windows(2).all(|pair| pair[0] < pair[1]),
        "applied revisions must be unique and increasing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_next_id_16x1000_is_unique_and_monotonic() {
    let dir = ScratchDir::new("id-16x1000");
    let store = Arc::new(open_redb(&dir));
    let barrier = Arc::new(Barrier::new(CAS_WRITERS));
    let started = Instant::now();
    let tasks: Vec<_> = (0..CAS_WRITERS)
        .map(|_| {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                let mut got = Vec::with_capacity(CAS_ITERS as usize);
                for _ in 0..CAS_ITERS {
                    let range = store.next_id(IdSequence::Txn, 1).await.expect("next_id");
                    assert_eq!(range.end, range.start + 1, "n=1 must return one id");
                    got.push(range.start);
                }
                got
            })
        })
        .collect();
    let mut ids = Vec::new();
    for task in tasks {
        let got = task.await.expect("worker");
        assert!(
            got.windows(2).all(|pair| pair[0] < pair[1]),
            "each writer's successive next_id results must be strictly increasing"
        );
        ids.extend(got);
    }
    let elapsed = started.elapsed();
    let allocated = CAS_WRITERS * CAS_ITERS as usize;
    eprintln!(
        "p4 next_id {CAS_WRITERS}×{CAS_ITERS}: {allocated} ids in {:.3}s ({:.1} alloc/s)",
        elapsed.as_secs_f64(),
        allocated as f64 / elapsed.as_secs_f64().max(f64::EPSILON)
    );
    assert_eq!(ids.len(), allocated);
    ids.sort_unstable();
    assert!(
        ids.windows(2).all(|pair| pair[0] < pair[1]),
        "concurrent IDs must be unique and strictly increasing"
    );
    assert_eq!(ids[0], 1, "sequence must start at one");
    assert_eq!(
        ids[allocated - 1],
        allocated as u64,
        "IDs must form a contiguous range"
    );
    let unique: BTreeSet<_> = ids.iter().copied().collect();
    assert_eq!(unique.len(), allocated);
}
