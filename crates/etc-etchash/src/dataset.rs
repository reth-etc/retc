//! The full dataset: parallel generation from the epoch cache, the on-disk file and its mapping.
//! Words are little-endian on every host, the layout other Ethash miners write; `.be` files are
//! never read.

use crate::{
    cache::make_cache,
    epoch::{dataset_size, seed_hash, CacheEpoch},
    hashimoto::{
        dataset_item, fnv, read_u32, DatasetLookup, DATASET_PARENTS, HASH_BYTES, HASH_WORDS,
    },
};
use alloy_primitives::B256;
use memmap2::{Mmap, MmapMut};
use sha3::{Digest, Keccak512};
use std::{
    fmt, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Instant,
};

/// Revision of the file layout, part of the file name.
const ALGORITHM_REVISION: u32 = 23;
/// File header: the words `0xbaddcafe, 0xfee1dead` in little-endian order.
pub const MAGIC: [u8; 8] = [0xfe, 0xca, 0xdd, 0xba, 0xad, 0xde, 0xe1, 0xfe];
/// Items computed in lockstep per thread, so their dependent cache reads overlap.
const LANES: usize = 4;

/// File name of the dataset of `epoch` with seed hash `seed`.
pub fn file_name(epoch: u64, seed: B256) -> String {
    format!("full-R{ALGORITHM_REVISION}-{epoch}-{}", alloy_primitives::hex::encode(&seed[..8]))
}

/// Epoch of any `full-R23-<epoch>-<rest>` name, the retention matcher: `<rest>` may carry a
/// temporary or `.be` suffix, so files left by a crash are deleted with their epoch.
pub fn parse_file_name(name: &str) -> Option<u64> {
    let rest = name.strip_prefix(&format!("full-R{ALGORITHM_REVISION}-"))?;
    let (epoch, rest) = rest.split_once('-')?;
    if rest.is_empty() || epoch.is_empty() || !epoch.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    epoch.parse().ok()
}

/// Whether `name` is a file of the pre-epoch naming, `full-R23-<seed>` with no epoch: the old
/// layout's files, which retention deletes.
pub fn is_legacy_file_name(name: &str) -> bool {
    let legacy = name
        .strip_prefix(&format!("full-R{ALGORITHM_REVISION}-"))
        .is_some_and(|rest| !rest.is_empty());
    legacy && parse_file_name(name).is_none()
}

/// A generated dataset, mapped read-only from its file.
pub struct Dataset {
    epoch: u64,
    path: PathBuf,
    map: Mmap,
}

impl fmt::Debug for Dataset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dataset")
            .field("epoch", &self.epoch)
            .field("path", &self.path)
            .field("full_size", &self.full_size())
            .finish()
    }
}

impl Dataset {
    /// Maps the dataset file of `epoch` in `dir`. `Ok(None)` if it is absent, has the wrong magic
    /// or is not exactly `8 + dataset_size(epoch)` bytes: the caller regenerates. Any other
    /// open, stat or mmap failure is an error, which regeneration would not cure.
    pub fn load(dir: &Path, epoch: u64, seed: B256) -> io::Result<Option<Self>> {
        Self::load_sized(dir, epoch, seed, dataset_size(epoch))
    }

    /// Generates the dataset of `cache_epoch` into `dir` on all cores, writing it under a
    /// temporary name and renaming it when complete, then maps it. The directory and the file's
    /// space come first, so a disk failure costs no cache build. Blocks for minutes on real
    /// epochs; replaces an existing file of the same name.
    pub fn generate(dir: &Path, cache_epoch: CacheEpoch) -> io::Result<Self> {
        let CacheEpoch { epoch, epoch_length } = cache_epoch;
        let started = Instant::now();
        let dataset = Self::generate_sized(
            dir,
            epoch,
            seed_hash(epoch, epoch_length),
            || make_cache(cache_epoch),
            dataset_size(epoch),
        )?;
        tracing::info!(
            target: "etc::etchash",
            epoch,
            path = %dataset.path.display(),
            elapsed = ?started.elapsed(),
            "Generated dataset"
        );
        Ok(dataset)
    }

    /// Epoch of this dataset.
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Path of the mapped file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Dataset size in bytes, the `full_size` of hashimoto.
    pub fn full_size(&self) -> usize {
        self.map.len() - MAGIC.len()
    }

    /// Dataset item `index` as 16 words; panics if `index` is not below `full_size / 64`.
    #[inline]
    pub fn item(&self, index: u32) -> [u32; 16] {
        let offset = MAGIC.len() + index as usize * HASH_BYTES;
        let bytes = &self.map[offset..offset + HASH_BYTES];
        core::array::from_fn(|i| read_u32(bytes, i * 4))
    }

    fn load_sized(dir: &Path, epoch: u64, seed: B256, size: usize) -> io::Result<Option<Self>> {
        let path = dir.join(file_name(epoch, seed));
        let file = match fs::File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        if file.metadata()?.len() != (MAGIC.len() + size) as u64 {
            return Ok(None);
        }
        // SAFETY: the file is only read through this mapping. Another process truncating it
        // would fault the reader, a risk every miner sharing the directory accepts.
        let map = unsafe { Mmap::map(&file) }?;
        if map.len() != MAGIC.len() + size || map[..MAGIC.len()] != MAGIC {
            return Ok(None);
        }
        Ok(Some(Self { epoch, path, map }))
    }

    /// Writes the file of `epoch`; `cache` builds the epoch cache once the file is reserved.
    fn generate_sized(
        dir: &Path,
        epoch: u64,
        seed: B256,
        cache: impl FnOnce() -> Vec<u8>,
        size: usize,
    ) -> io::Result<Self> {
        let name = file_name(epoch, seed);
        write_atomically(dir, &name, MAGIC.len() + size, |buf| {
            let cache = cache();
            buf[..MAGIC.len()].copy_from_slice(&MAGIC);
            fill_items(&cache, &mut buf[MAGIC.len()..]);
            Ok(())
        })?;
        Self::load_sized(dir, epoch, seed, size)?.ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, format!("dataset file {name} unreadable"))
        })
    }
}

impl DatasetLookup for Dataset {
    #[inline]
    fn item(&self, index: u32) -> [u32; 16] {
        Self::item(self, index)
    }
}

/// Creates `dir/name.<random>` of `len` bytes, fills it through a writable mapping and renames
/// it to `dir/name` only if `fill` succeeds, so no partial file ever has the final name. Temporary
/// files of `name` left by an earlier run are removed first: one generation runs per epoch.
fn write_atomically(
    dir: &Path,
    name: &str,
    len: usize,
    fill: impl FnOnce(&mut [u8]) -> io::Result<()>,
) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    remove_stale_temps(dir, name);
    let temp = TempFile(dir.join(format!("{name}.{}", rand::random::<u64>())));
    let mut file = fs::OpenOptions::new().read(true).write(true).create_new(true).open(&temp.0)?;
    reserve(&mut file, len)?;
    // SAFETY: the file was just created under a random name; nothing else maps it.
    let mut map = unsafe { MmapMut::map_mut(&file) }?;
    fill(&mut map)?;
    drop(map);
    // Flushed before the rename, so a crash cannot leave a partial file under the final name.
    file.sync_all()?;
    fs::rename(&temp.0, dir.join(name))?;
    std::mem::forget(temp);
    Ok(())
}

/// Removes `dir/name.<digits>` files: the temporaries of a generation that never finished, as a
/// shutdown mid-generation leaves them behind (the generation thread dies without unwinding).
fn remove_stale_temps(dir: &Path, name: &str) {
    let Ok(entries) = fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let is_temp = file_name
            .to_str()
            .and_then(|n| n.strip_prefix(name))
            .and_then(|rest| rest.strip_prefix('.'))
            .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|c| c.is_ascii_digit()));
        if !is_temp {
            continue;
        }
        let path = entry.path();
        match fs::remove_file(&path) {
            Ok(()) => {
                tracing::debug!(target: "etc::etchash", path = %path.display(), "Deleted stale temporary dataset file");
            }
            Err(err) => {
                tracing::warn!(target: "etc::etchash", path = %path.display(), %err, "Cannot delete stale temporary dataset file");
            }
        }
    }
}

/// Writes `len` zero bytes so every block is allocated before mapping: a full disk then fails
/// here as an error instead of as SIGBUS on a store through a sparse mapping.
fn reserve(file: &mut fs::File, len: usize) -> io::Result<()> {
    const CHUNK: usize = 1 << 20;
    let zeros = vec![0u8; CHUNK.min(len)];
    let mut left = len;
    while left > 0 {
        let n = left.min(CHUNK);
        file.write_all(&zeros[..n])?;
        left -= n;
    }
    Ok(())
}

/// Removes the temporary file on every exit that does not rename it, unwinding included.
struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Fills `out` (a whole number of items) from `cache`, each thread a contiguous range.
fn fill_items(cache: &[u8], out: &mut [u8]) {
    let items = out.len() / HASH_BYTES;
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let per_thread = items.div_ceil(threads).next_multiple_of(LANES).max(LANES);
    std::thread::scope(|s| {
        for (chunk_index, chunk) in out.chunks_mut(per_thread * HASH_BYTES).enumerate() {
            s.spawn(move || {
                let first = (chunk_index * per_thread) as u32;
                let (items, _) = chunk.as_chunks_mut::<HASH_BYTES>();
                let (groups, rest) = items.as_chunks_mut::<LANES>();
                let whole = groups.len() * LANES;
                for (group_index, group) in groups.iter_mut().enumerate() {
                    let start = first + (group_index * LANES) as u32;
                    let lanes = dataset_items_lanes::<LANES>(cache, start);
                    for (dst, item) in group.iter_mut().zip(&lanes) {
                        write_item(dst, item);
                    }
                }
                for (k, dst) in rest.iter_mut().enumerate() {
                    write_item(dst, &dataset_item(cache, first + (whole + k) as u32));
                }
            });
        }
    });
}

fn write_item(dst: &mut [u8; HASH_BYTES], item: &[u32; HASH_WORDS]) {
    for (bytes, word) in dst.as_chunks_mut::<4>().0.iter_mut().zip(item) {
        bytes.copy_from_slice(&word.to_le_bytes());
    }
}

/// `dataset_item` for the `L` items from `first`, computed in lockstep: one item is a chain of
/// 256 dependent cache reads, so interleaving lets the reads of the lanes overlap.
fn dataset_items_lanes<const L: usize>(cache: &[u8], first: u32) -> [[u32; HASH_WORDS]; L] {
    let rows = (cache.len() / HASH_BYTES) as u32;
    let mut words = [[0u32; HASH_WORDS]; L];
    for (lane, lane_words) in words.iter_mut().enumerate() {
        let index = first + lane as u32;
        let offset = (index % rows) as usize * HASH_BYTES;
        let mut mix = [0u8; HASH_BYTES];
        mix.copy_from_slice(&cache[offset..offset + HASH_BYTES]);
        let head = read_u32(&mix, 0) ^ index;
        mix[..4].copy_from_slice(&head.to_le_bytes());
        let mix: [u8; HASH_BYTES] = Keccak512::digest(mix).into();
        for (i, word) in lane_words.iter_mut().enumerate() {
            *word = read_u32(&mix, i * 4);
        }
    }
    for parent in 0..DATASET_PARENTS {
        let mut parent_rows = [0usize; L];
        for (lane, row) in parent_rows.iter_mut().enumerate() {
            let index = first + lane as u32;
            *row = (fnv(index ^ parent, words[lane][parent as usize % HASH_WORDS]) % rows) as usize *
                HASH_BYTES;
        }
        for (lane_words, row) in words.iter_mut().zip(parent_rows) {
            for (i, word) in lane_words.iter_mut().enumerate() {
                *word = fnv(*word, read_u32(cache, row + i * 4));
            }
        }
    }
    words.map(|lane_words| {
        let mut bytes = [0u8; HASH_BYTES];
        write_item(&mut bytes, &lane_words);
        let hash: [u8; HASH_BYTES] = Keccak512::digest(bytes).into();
        core::array::from_fn(|i| read_u32(&hash, i * 4))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::generate_cache;
    use etc_chainspec::ETHASH_EPOCH_LENGTH;

    /// A 1024-byte cache and a dataset prefix whose item count is not a multiple of the lanes
    /// or of the thread ranges, so every remainder path runs.
    const SIZE: usize = 64 * 1027;

    fn small_cache() -> Vec<u8> {
        generate_cache(1024, seed_hash(0, ETHASH_EPOCH_LENGTH))
    }

    fn entries(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn file_name_matches_the_format() {
        let seed = seed_hash(1, ETHASH_EPOCH_LENGTH);
        assert_eq!(file_name(1, seed), "full-R23-1-290decd9548b62a8");
        assert_eq!(file_name(0, B256::ZERO), "full-R23-0-0000000000000000");
        assert_eq!(parse_file_name("full-R23-1-290decd9548b62a8"), Some(1));
        assert_eq!(parse_file_name("full-R23-195-290decd9548b62a8"), Some(195));
        // Temporary and big-endian files match too, so retention removes them.
        assert_eq!(parse_file_name("full-R23-1-290decd9548b62a8.4226054932953853345"), Some(1));
        assert_eq!(parse_file_name("full-R23-7-290decd9548b62a8.be"), Some(7));
        for other in [
            "full-R22-1-290decd9548b62a8",
            "full-R23--290decd9548b62a8",
            "full-R23-290decd9548b62a8",
            "full-R23-1-",
            "cache-R23-1-290decd9548b62a8",
        ] {
            assert_eq!(parse_file_name(other), None, "{other}");
        }
    }

    #[test]
    fn magic_and_length_are_written_and_checked() {
        let dir = tempfile::tempdir().unwrap();
        let seed = B256::repeat_byte(7);
        let dataset = Dataset::generate_sized(dir.path(), 3, seed, small_cache, SIZE).unwrap();
        assert_eq!(dataset.epoch(), 3);
        assert_eq!(dataset.full_size(), SIZE);
        assert_eq!(entries(dir.path()), [file_name(3, seed)]);

        let bytes = fs::read(dataset.path()).unwrap();
        assert_eq!(bytes.len(), 8 + SIZE);
        assert_eq!(bytes[..8], [0xfe, 0xca, 0xdd, 0xba, 0xad, 0xde, 0xe1, 0xfe]);

        assert!(Dataset::load_sized(dir.path(), 3, seed, SIZE).unwrap().is_some());
        // A different expected size, seed or epoch is refused, as a file that is absent or wrong.
        assert!(Dataset::load_sized(dir.path(), 3, seed, SIZE + 64).unwrap().is_none());
        assert!(Dataset::load_sized(dir.path(), 3, B256::ZERO, SIZE).unwrap().is_none());
        assert!(Dataset::load(dir.path(), 3, seed).unwrap().is_none());

        let mut corrupt = bytes;
        corrupt[0] ^= 1;
        fs::write(dir.path().join(file_name(3, seed)), corrupt).unwrap();
        assert!(Dataset::load_sized(dir.path(), 3, seed, SIZE).unwrap().is_none());
    }

    #[test]
    fn a_truncated_file_is_refused_by_load() {
        let dir = tempfile::tempdir().unwrap();
        let seed = B256::repeat_byte(1);
        let path = Dataset::generate_sized(dir.path(), 0, seed, small_cache, SIZE)
            .unwrap()
            .path()
            .to_path_buf();
        let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len((8 + SIZE - 64) as u64).unwrap();
        drop(file);
        assert!(Dataset::load_sized(dir.path(), 0, seed, SIZE).unwrap().is_none());
        fs::write(&path, MAGIC).unwrap();
        assert!(Dataset::load_sized(dir.path(), 0, seed, SIZE).unwrap().is_none());
    }

    #[test]
    fn an_unopenable_file_is_an_error_not_an_absent_one() {
        let dir = tempfile::tempdir().unwrap();
        let seed = B256::repeat_byte(4);
        // A directory under the file's name opens, but its length is not a dataset's.
        fs::create_dir(dir.path().join(file_name(0, seed))).unwrap();
        assert!(Dataset::load_sized(dir.path(), 0, seed, SIZE).unwrap().is_none());
        // A parent that is a file makes the open fail with something other than "not found".
        let parent = dir.path().join("file");
        fs::write(&parent, b"x").unwrap();
        assert!(Dataset::load_sized(&parent, 0, seed, SIZE).is_err());
        // A missing directory is simply absent.
        assert!(Dataset::load_sized(&dir.path().join("none"), 0, seed, SIZE).unwrap().is_none());
    }

    #[test]
    fn a_failing_disk_step_costs_no_cache_build() {
        let dir = tempfile::tempdir().unwrap();
        let blocked = dir.path().join("file");
        fs::write(&blocked, b"x").unwrap();
        let built = std::cell::Cell::new(false);
        let cache = || {
            built.set(true);
            small_cache()
        };
        // The directory cannot be created under a file.
        Dataset::generate_sized(&blocked.join("dag"), 0, B256::ZERO, cache, SIZE).unwrap_err();
        assert!(!built.get(), "the cache was built before the disk steps");

        // With a usable directory the cache is built after the temporary file exists.
        let seen = std::cell::Cell::new(0);
        let cache = || {
            seen.set(entries(dir.path()).iter().filter(|n| n.contains('.')).count());
            small_cache()
        };
        Dataset::generate_sized(dir.path(), 0, B256::ZERO, cache, SIZE).unwrap();
        assert_eq!(seen.get(), 1);
    }

    #[test]
    fn stale_temporaries_of_the_same_file_are_removed_before_generating() {
        let dir = tempfile::tempdir().unwrap();
        let seed = B256::repeat_byte(9);
        let name = file_name(2, seed);
        let other = file_name(3, seed);
        // A shutdown mid-generation leaves `<name>.<random>` behind with its full size.
        for leftover in [format!("{name}.123"), format!("{name}.18446744073709551615")] {
            fs::write(dir.path().join(leftover), vec![0u8; 4096]).unwrap();
        }
        // Another epoch's temporary, a big-endian file and a non-numeric suffix stay.
        let keep = [
            format!("{other}.456"),
            format!("{name}.be"),
            format!("{name}.txt"),
            format!("{name}."),
        ];
        for file in &keep {
            fs::write(dir.path().join(file), b"keep").unwrap();
        }

        Dataset::generate_sized(dir.path(), 2, seed, small_cache, SIZE).unwrap();
        let mut expected = Vec::from(keep);
        expected.push(name);
        expected.sort();
        assert_eq!(entries(dir.path()), expected);
    }

    #[test]
    fn legacy_names_are_the_ones_without_an_epoch() {
        for legacy in ["full-R23-290decd9548b62a8", "full-R23-0123456789abcdef", "full-R23-x"] {
            assert!(is_legacy_file_name(legacy), "{legacy}");
        }
        for current in [
            "full-R23-1-290decd9548b62a8",
            "full-R23-1-290decd9548b62a8.123",
            "full-R23-",
            "full-R22-290decd9548b62a8",
            "notes.txt",
        ] {
            assert!(!is_legacy_file_name(current), "{current}");
        }
    }

    #[test]
    fn a_partial_write_leaves_no_file_under_the_final_name() {
        let dir = tempfile::tempdir().unwrap();
        let name = "full-R23-5-0101010101010101";
        let final_path = dir.path().join(name);

        // While the content is written it lives under `<name>.<random>` only, its blocks
        // already allocated (not sparse), so a full disk cannot fault a store into the map.
        let len = (1 << 20) + 4096 * 3;
        write_atomically(dir.path(), name, len, |buf| {
            assert!(!final_path.exists());
            let names = entries(dir.path());
            assert_eq!(names.len(), 1);
            let suffix = names[0].strip_prefix(&format!("{name}.")).unwrap();
            assert!(suffix.parse::<u64>().is_ok(), "{suffix}");
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let meta = fs::metadata(dir.path().join(&names[0])).unwrap();
                assert!(meta.blocks() * 512 >= len as u64, "{} blocks", meta.blocks());
            }
            assert_eq!(buf.len(), len);
            buf.fill(0xab);
            Ok(())
        })
        .unwrap();
        assert_eq!(entries(dir.path()), [name]);
        assert!(fs::read(&final_path).unwrap().iter().all(|b| *b == 0xab));
        fs::remove_file(&final_path).unwrap();

        // A write that fails midway removes its temporary file and never takes the final name.
        let err = write_atomically(dir.path(), name, 64, |buf| {
            buf[..8].copy_from_slice(&MAGIC);
            Err(io::Error::other("interrupted"))
        })
        .unwrap_err();
        assert_eq!(err.to_string(), "interrupted");
        assert!(entries(dir.path()).is_empty());

        // A panic while filling unwinds through the guard, which removes the temporary file.
        let panicked = std::panic::catch_unwind(|| {
            let _ = write_atomically(dir.path(), name, 64, |_| panic!("generation thread"));
        });
        assert!(panicked.is_err());
        assert!(entries(dir.path()).is_empty());
    }

    #[test]
    fn items_of_a_small_generated_prefix_equal_dataset_item() {
        let dir = tempfile::tempdir().unwrap();
        let cache = small_cache();
        let dataset =
            Dataset::generate_sized(dir.path(), 0, B256::ZERO, || cache.clone(), SIZE).unwrap();
        for index in 0..(SIZE / HASH_BYTES) as u32 {
            assert_eq!(dataset.item(index), dataset_item(&cache, index), "item {index}");
        }
        // Reloading the file maps the same items.
        let loaded = Dataset::load_sized(dir.path(), 0, B256::ZERO, SIZE).unwrap().unwrap();
        assert_eq!(loaded.item(1026), dataset_item(&cache, 1026));
    }

    #[test]
    fn lanes_equal_dataset_item() {
        let cache = small_cache();
        for first in [0, 13, u32::MAX - 8] {
            let lanes = dataset_items_lanes::<LANES>(&cache, first);
            for (lane, item) in lanes.iter().enumerate() {
                assert_eq!(*item, dataset_item(&cache, first + lane as u32));
            }
        }
    }

    #[test]
    #[ignore = "slow: generates the 1 GiB epoch-0 dataset"]
    fn generate_then_load_epoch_0_through_the_public_api() {
        let dir = tempfile::tempdir().unwrap();
        let cache_epoch = CacheEpoch { epoch: 0, epoch_length: ETHASH_EPOCH_LENGTH };
        let seed = seed_hash(0, ETHASH_EPOCH_LENGTH);
        let generated = Dataset::generate(dir.path(), cache_epoch).unwrap();
        assert_eq!(entries(dir.path()), [file_name(0, seed)]);
        assert_eq!(generated.full_size(), dataset_size(0));
        drop(generated);

        let dataset = Dataset::load(dir.path(), 0, seed).unwrap().unwrap();
        let cache = make_cache(cache_epoch);
        let items = (dataset_size(0) / HASH_BYTES) as u32;
        for index in (0..64)
            .chain(items - 64..items)
            .chain((0..4096u32).map(|i| i.wrapping_mul(0x9e37_79b9) % items))
        {
            assert_eq!(dataset.item(index), dataset_item(&cache, index), "item {index}");
        }
    }

    /// Compares against an epoch-1 dataset file written by another miner, found in the directory
    /// `ETCHASH_REFERENCE_DIR`; fails when the variable or the file is missing.
    #[test]
    #[ignore = "slow: needs ETCHASH_REFERENCE_DIR with an epoch-1 dataset file from another miner"]
    fn items_match_a_reference_file() {
        let source_dir = std::env::var_os("ETCHASH_REFERENCE_DIR")
            .map(PathBuf::from)
            .expect("ETCHASH_REFERENCE_DIR names the directory with the reference file");
        let cache_epoch = CacheEpoch { epoch: 1, epoch_length: ETHASH_EPOCH_LENGTH };
        let seed = seed_hash(1, ETHASH_EPOCH_LENGTH);
        let name = file_name(1, seed);
        // Files left by an interrupted run keep their `<name>.<random>` name.
        let source = fs::read_dir(&source_dir)
            .unwrap_or_else(|err| panic!("cannot read {}: {err}", source_dir.display()))
            .flatten()
            .map(|e| e.path())
            .find(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with(&name) && !n.ends_with(".be"))
            })
            .unwrap_or_else(|| panic!("no {name}* in {}", source_dir.display()));
        // Put it under its final name so `Dataset::load` itself checks name, magic and size.
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join(&name);
        if fs::hard_link(&source, &target).is_err() {
            fs::copy(&source, &target).unwrap();
        }
        let dataset = Dataset::load(dir.path(), 1, seed).unwrap().expect("reference file loads");
        assert_eq!(dataset.full_size(), dataset_size(1));

        let cache = make_cache(cache_epoch);
        let items = (dataset_size(1) / HASH_BYTES) as u32;
        let mut indices: Vec<u32> = (0..4096).chain(items - 4096..items).collect();
        indices.extend((0..4096u32).map(|i| i.wrapping_mul(0x9e37_79b9) % items));
        // An unrenamed file may be an interrupted write: its unwritten items read as zeros.
        let mut compared = 0;
        for index in indices {
            let want = dataset.item(index);
            if want != [0; 16] {
                assert_eq!(dataset_item(&cache, index), want, "item {index}");
                compared += 1;
            }
        }
        eprintln!("{compared} items of {} match", source.display());
        assert!(compared >= 4096);
    }
}
