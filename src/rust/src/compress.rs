//! Dictionary-backed value compression for Datalevin's existing Zstandard format.
//!
//! The JVM builds `ZstdDictCompress`/`ZstdDictDecompress` once per
//! compressor and reuses them (`datalevin.compress/zstd-compressor`).
//! [`Compressor`] mirrors that: the dictionary contexts are created once
//! in [`Compressor::new`] and every call reuses them, so dictionary
//! setup never dominates small-value compression. The free functions
//! keep the previous API but resolve through a bounded process-wide
//! cache keyed by dictionary content, so repeated calls with the same
//! dictionary also reuse contexts instead of recreating them.

use std::sync::{Arc, Mutex, OnceLock};
use zstd::zstd_safe::{CCtx, CDict, DCtx, DDict};

pub mod manifest;

#[derive(Debug)]
pub enum Error {
    Setup,
    Codec(usize),
}

/// Minimum dictionary size cached process-wide; smaller dictionaries are
/// created per call (setup is cheap, and this bounds cache memory for
/// one-shot test dictionaries).
const CACHE_MIN_DICTIONARY_BYTES: usize = 1024;
/// Dictionaries larger than this are never retained process-wide; they
/// are built per call instead of pinning unbounded bytes.
const CACHE_MAX_DICTIONARY_BYTES: usize = 16 * 1024 * 1024;
const CACHE_MAX_ENTRIES: usize = 8;
const CACHE_MAX_TOTAL_BYTES: usize = 64 * 1024 * 1024;
const CONTEXT_POOL_MAX: usize = 8;

struct CachedContexts {
    compress: CDict<'static>,
    decompress: DDict<'static>,
    compress_contexts: Mutex<Vec<CCtx<'static>>>,
    decompress_contexts: Mutex<Vec<DCtx<'static>>>,
}

impl CachedContexts {
    fn new(dictionary: &[u8]) -> Option<Self> {
        Some(Self {
            compress: CDict::try_create(dictionary, 3)?,
            decompress: DDict::try_create(dictionary)?,
            compress_contexts: Mutex::new(Vec::new()),
            decompress_contexts: Mutex::new(Vec::new()),
        })
    }

    fn compress_with(&self, input: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        let mut context = self
            .compress_contexts
            .lock()
            .ok()
            .and_then(|mut pool| pool.pop())
            .map(Ok)
            .unwrap_or_else(|| CCtx::try_create().ok_or(Error::Setup))?;
        let result = context
            .compress_using_cdict(output, input, &self.compress)
            .map_err(Error::Codec);
        if let Ok(mut pool) = self.compress_contexts.lock() {
            if pool.len() < CONTEXT_POOL_MAX {
                pool.push(context);
            }
        }
        result
    }

    fn decompress_with(&self, input: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        let mut context = self
            .decompress_contexts
            .lock()
            .ok()
            .and_then(|mut pool| pool.pop())
            .map(Ok)
            .unwrap_or_else(|| DCtx::try_create().ok_or(Error::Setup))?;
        let result = context
            .decompress_using_ddict(output, input, &self.decompress)
            .map_err(Error::Codec);
        if let Ok(mut pool) = self.decompress_contexts.lock() {
            if pool.len() < CONTEXT_POOL_MAX {
                pool.push(context);
            }
        }
        result
    }
}

fn cache() -> &'static Mutex<Vec<(Arc<Vec<u8>>, Arc<CachedContexts>)>> {
    static CACHE: OnceLock<Mutex<Vec<(Arc<Vec<u8>>, Arc<CachedContexts>)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(Vec::new()))
}

fn cached_contexts(dictionary: &[u8]) -> Option<Arc<CachedContexts>> {
    if dictionary.len() < CACHE_MIN_DICTIONARY_BYTES
        || dictionary.len() > CACHE_MAX_DICTIONARY_BYTES
    {
        return None;
    }
    // Fast path: snapshot same-length candidates' Arcs under the lock,
    // compare outside it (no whole-dictionary clone under lock).
    let candidates: Vec<(Arc<Vec<u8>>, Arc<CachedContexts>)> = {
        let Ok(entries) = cache().lock() else {
            return None;
        };
        entries
            .iter()
            .filter(|(bytes, _)| bytes.len() == dictionary.len())
            .map(|(bytes, contexts)| (bytes.clone(), contexts.clone()))
            .collect()
    };
    for (bytes, contexts) in candidates {
        if bytes.as_slice() == dictionary {
            return Some(contexts);
        }
    }
    // Build outside the lock, then insert if still absent and within caps.
    let contexts = Arc::new(CachedContexts::new(dictionary)?);
    let mut entries = cache().lock().ok()?;
    if let Some((_, existing)) = entries
        .iter()
        .find(|(bytes, _)| bytes.as_slice() == dictionary)
    {
        return Some(existing.clone());
    }
    // Evict FIFO until both caps hold; `total` tracks removals.
    let mut total: usize = entries.iter().map(|(bytes, _)| bytes.len()).sum();
    while !entries.is_empty()
        && (entries.len() >= CACHE_MAX_ENTRIES || total + dictionary.len() > CACHE_MAX_TOTAL_BYTES)
    {
        total -= entries.remove(0).0.len();
    }
    if total + dictionary.len() <= CACHE_MAX_TOTAL_BYTES {
        entries.push((Arc::new(dictionary.to_vec()), contexts.clone()));
    }
    Some(contexts)
}

pub fn valid_dictionary(dictionary: &[u8]) -> bool {
    CDict::try_create(dictionary, 3).is_some() && DDict::try_create(dictionary).is_some()
}

/// A reusable dictionary-backed compressor, mirroring the JVM's
/// `ZstdDictCompress`/`ZstdDictDecompress` pair. Dictionaries are created
/// once; contexts are pooled so `&self` methods can run concurrently.
pub struct Compressor {
    contexts: CachedContexts,
}

impl Compressor {
    /// Build a compressor for `dictionary`, or `Error::Setup` if the
    /// dictionary is invalid.
    pub fn new(dictionary: &[u8]) -> Result<Self, Error> {
        Ok(Self {
            contexts: CachedContexts::new(dictionary).ok_or(Error::Setup)?,
        })
    }

    /// Compress into caller-provided storage, retaining writes even on
    /// codec errors.
    pub fn compress(&self, input: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        self.contexts.compress_with(input, output)
    }

    pub fn decompress(&self, input: &[u8], output: &mut [u8]) -> Result<usize, Error> {
        self.contexts.decompress_with(input, output)
    }
}

/// Compress into caller-provided storage, retaining writes even on codec
/// errors. Resolves through the process-wide cache for dictionaries of
/// at least [`CACHE_MIN_DICTIONARY_BYTES`] bytes.
pub fn compress(dictionary: &[u8], input: &[u8], output: &mut [u8]) -> Result<usize, Error> {
    match cached_contexts(dictionary) {
        Some(contexts) => contexts.compress_with(input, output),
        None => {
            let dictionary = CDict::try_create(dictionary, 3).ok_or(Error::Setup)?;
            let mut context = CCtx::try_create().ok_or(Error::Setup)?;
            context
                .compress_using_cdict(output, input, &dictionary)
                .map_err(Error::Codec)
        }
    }
}

pub fn decompress(dictionary: &[u8], input: &[u8], output: &mut [u8]) -> Result<usize, Error> {
    match cached_contexts(dictionary) {
        Some(contexts) => contexts.decompress_with(input, output),
        None => {
            let dictionary = DDict::try_create(dictionary).ok_or(Error::Setup)?;
            let mut context = DCtx::try_create().ok_or(Error::Setup)?;
            context
                .decompress_using_ddict(output, input, &dictionary)
                .map_err(Error::Codec)
        }
    }
}

impl Error {
    pub fn code(&self) -> Option<i64> {
        match self {
            Self::Codec(code) => Some((*code as i64).wrapping_neg()),
            Self::Setup => None,
        }
    }

    pub fn message(&self) -> &'static str {
        match self {
            Self::Codec(code) => zstd::zstd_safe::get_error_name(*code),
            Self::Setup => "Zstandard dictionary or context creation failed",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trained_dictionary() -> Vec<u8> {
        let samples: Vec<Vec<u8>> = (0..64)
            .map(|i| format!("sample-{i}-the quick brown fox jumps over the lazy dog").into_bytes())
            .collect();
        let mut buffer = vec![0u8; 4096];
        let mut sizes = Vec::with_capacity(samples.len());
        let mut joined = Vec::new();
        for sample in &samples {
            sizes.push(sample.len());
            joined.extend_from_slice(sample);
        }
        let size = zstd::zstd_safe::train_from_buffer(&mut buffer, &joined, &sizes)
            .expect("dictionary training should succeed");
        buffer.truncate(size);
        buffer
    }

    #[test]
    fn compressor_round_trips_and_reuses_contexts() {
        let dictionary = trained_dictionary();
        let compressor = Compressor::new(&dictionary).expect("valid dictionary");
        let input = b"Datalevin value compression round trip payload. ".repeat(8);
        let mut compressed = vec![0u8; input.len() + 1024];
        let size = compressor
            .compress(&input, &mut compressed)
            .expect("compress");
        assert!(size < input.len(), "dictionary should help some");
        let mut restored = vec![0u8; input.len()];
        let restored_size = compressor
            .decompress(&compressed[..size], &mut restored)
            .expect("decompress");
        assert_eq!(&restored[..restored_size], input.as_slice());
        // Second round trip reuses the pooled contexts.
        let size2 = compressor
            .compress(&input, &mut compressed)
            .expect("compress again");
        assert_eq!(size2, size);
    }

    #[test]
    fn compressor_accepts_raw_and_rejects_corrupt_dictionaries() {
        // Zstd treats arbitrary bytes as a raw content dictionary, so
        // these construct fine (matching the pre-existing free functions).
        assert!(Compressor::new(b"not a dictionary").is_ok());
        assert!(Compressor::new(b"").is_ok());
        // A dictionary header claiming more entropy tables than the
        // buffer holds is rejected by ZSTD_createCDict.
        let corrupt = [
            0x37, 0xA4, 0x30, 0xEC, // dictionary magic
            0x01, 0x00, 0x00, 0x00, // dictionary id
            0xFF, 0xFF, 0xFF, 0xFF, // truncated entropy-code header
        ];
        assert!(matches!(Compressor::new(&corrupt), Err(Error::Setup)));
    }

    #[test]
    fn free_functions_round_trip_through_cache() {
        let dictionary = trained_dictionary();
        let input = b"payload through the process-wide cache ".repeat(4);
        let mut compressed = vec![0u8; input.len() + 1024];
        let size = compress(&dictionary, &input, &mut compressed).expect("compress");
        let mut restored = vec![0u8; input.len()];
        let restored_size =
            decompress(&dictionary, &compressed[..size], &mut restored).expect("decompress");
        assert_eq!(&restored[..restored_size], input.as_slice());
    }
}
