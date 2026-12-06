//! Disk-cached HTTP client and block-cached `parquet::file::reader::ChunkReader` over HTTPS Range.

use std::collections::HashMap;
use std::fs;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::reader::{ChunkReader, Length};
use sha2::{Digest, Sha256};

use crate::error::IngestError;

mod direct;

const RANGE_BLOCK_SIZE: u64 = 262_144;
const FETCH_ATTEMPTS: u32 = 3;
/// Connections kept open to one host between requests. A crawl of one publisher from
/// several threads would otherwise open a new TLS connection for most of its requests.
const IDLE_CONNECTIONS_PER_HOST: usize = 8;

/// Disk-backed HTTP GET cache for STAC catalogs, GeoJSON pages, DEM tiles, and aerial imagery.
#[derive(Clone, Debug)]
pub struct HttpCache {
    root: PathBuf,
    agent: ureq::Agent,
}

impl HttpCache {
    /// Creates an [`HttpCache`] storing cached responses under `root`.
    ///
    /// # Errors
    ///
    /// Returns [`IngestError::Io`] if the cache directory cannot be created.
    pub fn new(root: &Path) -> Result<Self, IngestError> {
        fs::create_dir_all(root).map_err(|source| IngestError::Io {
            path: root.to_path_buf(),
            source,
        })?;
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(15))
            .timeout_read(Duration::from_secs(60))
            .max_idle_connections_per_host(IDLE_CONNECTIONS_PER_HOST)
            .user_agent("earth3d/0.1 (+https://github.com/luofang34/earth3d)")
            .build();
        Ok(Self {
            root: root.to_path_buf(),
            agent,
        })
    }

    /// Returns the root cache directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Fetches `url`, returning cached bytes if present or storing them atomically on cache miss.
    ///
    /// # Errors
    ///
    /// Returns [`IngestError::Http`] on transport/status failure or [`IngestError::Io`] on disk errors.
    pub fn get_bytes(&self, url: &str) -> Result<Vec<u8>, IngestError> {
        let key = sha256_hex(url.as_bytes());
        let cache_dir = self.root.join("http");
        let cache_path = cache_dir.join(format!("{key}.bin"));
        if let Ok(bytes) = fs::read(&cache_path) {
            return Ok(bytes);
        }
        let bytes = fetch_with_retry(&self.agent, url, None)?;
        fs::create_dir_all(&cache_dir).map_err(|source| IngestError::Io {
            path: cache_dir.clone(),
            source,
        })?;
        // Parallel callers may miss on the same URL at once; a temporary file of its own lets
        // each finish and rename whole, where a shared one is renamed away under the slower.
        let part = cache_dir.join(format!(
            "{key}.{}.{:?}.part",
            std::process::id(),
            std::thread::current().id()
        ));
        fs::write(&part, &bytes).map_err(|source| IngestError::Io {
            path: part.clone(),
            source,
        })?;
        fs::rename(&part, &cache_path).map_err(|source| IngestError::Io {
            path: cache_path,
            source,
        })?;
        Ok(bytes)
    }

    /// Asks for `url` with one extra request header and returns the named response header.
    /// The answer is neither cached nor read past its headers: what a server says to a given
    /// request header is a fact about the server now, and bodies are wanted from the cache.
    ///
    /// # Errors
    ///
    /// Returns [`IngestError::Http`] on transport or status failure.
    pub fn response_header(
        &self,
        url: &str,
        (request, value): (&str, &str),
        response: &str,
    ) -> Result<Option<String>, IngestError> {
        let answer = self
            .agent
            .get(url)
            .set(request, value)
            .call()
            .map_err(|err| IngestError::Http {
                url: url.to_string(),
                reason: err.to_string(),
            })?;
        Ok(answer.header(response).map(str::to_string))
    }

    /// Fetches `url` and parses UTF-8 text.
    ///
    /// # Errors
    ///
    /// Returns [`IngestError`] on network failure or invalid UTF-8.
    pub fn get_text(&self, url: &str) -> Result<String, IngestError> {
        let bytes = self.get_bytes(url)?;
        String::from_utf8(bytes).map_err(|err| IngestError::Http {
            url: url.to_string(),
            reason: format!("invalid UTF-8 response: {err}"),
        })
    }

    /// Fetches `url` and deserializes JSON.
    ///
    /// # Errors
    ///
    /// Returns [`IngestError`] on network or JSON deserialization failure.
    pub fn get_json<T: serde::de::DeserializeOwned>(&self, url: &str) -> Result<T, IngestError> {
        let bytes = self.get_bytes(url)?;
        serde_json::from_slice(&bytes).map_err(|err| IngestError::Json {
            context: url.to_string(),
            reason: err.to_string(),
        })
    }

    /// Opens the body of `url` as a stream, downloading it once into the cache.
    ///
    /// The cached copy is gzip-compressed and is written and read as a stream, so a text body
    /// of hundreds of megabytes (CityGML) costs a fraction of its size on disk and is never
    /// held in memory whole.
    ///
    /// # Errors
    ///
    /// Returns [`IngestError::Http`] on transport/status failure or [`IngestError::Io`] on disk errors.
    pub fn open_gzip_cached(
        &self,
        url: &str,
    ) -> Result<BufReader<GzDecoder<fs::File>>, IngestError> {
        let cache_dir = self.root.join("http_gz");
        let cache_path = cache_dir.join(format!("{}.gz", sha256_hex(url.as_bytes())));
        if !cache_path.is_file() {
            fs::create_dir_all(&cache_dir).map_err(|source| IngestError::Io {
                path: cache_dir,
                source,
            })?;
            self.download_gzip(url, &cache_path)?;
        }
        let file = fs::File::open(&cache_path).map_err(|source| IngestError::Io {
            path: cache_path,
            source,
        })?;
        Ok(BufReader::new(GzDecoder::new(file)))
    }

    fn download_gzip(&self, url: &str, cache_path: &Path) -> Result<(), IngestError> {
        let part = cache_path.with_extension("gz.part");
        let io_err = |source| IngestError::Io {
            path: part.clone(),
            source,
        };
        let mut last_err = String::new();
        for attempt in 0..FETCH_ATTEMPTS {
            let outcome = self.agent.get(url).call().map_err(|e| e.to_string());
            let copied = outcome.and_then(|resp| {
                let file = fs::File::create(&part).map_err(|e| e.to_string())?;
                let mut gz = GzEncoder::new(file, Compression::fast());
                std::io::copy(&mut resp.into_reader(), &mut gz).map_err(|e| e.to_string())?;
                gz.finish().map(drop).map_err(|e| e.to_string())
            });
            match copied {
                Ok(()) => return fs::rename(&part, cache_path).map_err(io_err),
                Err(reason) => last_err = reason,
            }
            if attempt.wrapping_add(1) < FETCH_ATTEMPTS {
                std::thread::sleep(Duration::from_millis(
                    300_u64 * u64::from(attempt.wrapping_add(1)),
                ));
            }
        }
        fs::remove_file(&part).ok();
        Err(IngestError::Http {
            url: url.to_string(),
            reason: last_err,
        })
    }

    /// Opens an HTTP Range-backed Parquet reader for `url` using disk-cached 256 KiB blocks.
    ///
    /// # Errors
    ///
    /// Returns [`IngestError`] if the remote file length cannot be determined.
    pub fn open_range_reader(
        &self,
        url: &str,
        known_len: Option<u64>,
    ) -> Result<HttpRangeReader, IngestError> {
        let total_len = match known_len {
            Some(len) => len,
            None => head_content_length(&self.agent, url)?,
        };
        let url_hash = sha256_hex(url.as_bytes());
        let range_dir = self.root.join("parquet_ranges").join(url_hash);
        fs::create_dir_all(&range_dir).map_err(|source| IngestError::Io {
            path: range_dir.clone(),
            source,
        })?;
        Ok(HttpRangeReader {
            url: Arc::from(url),
            total_len,
            range_dir: Arc::from(range_dir),
            agent: self.agent.clone(),
            mem_blocks: Arc::new(Mutex::new(HashMap::new())),
        })
    }
}

impl HttpRangeReader {
    /// Wraps this range reader into a sequential/seekable [`HttpRangeStream`].
    #[must_use]
    pub fn into_stream(self) -> HttpRangeStream {
        HttpRangeStream {
            reader: self,
            pos: 0,
        }
    }
}

/// Parquet [`ChunkReader`] backed by 256 KiB disk-and-memory-cached HTTP `Range` blocks.
#[derive(Clone, Debug)]
pub struct HttpRangeReader {
    url: Arc<str>,
    total_len: u64,
    range_dir: Arc<PathBuf>,
    agent: ureq::Agent,
    mem_blocks: Arc<Mutex<HashMap<u64, Bytes>>>,
}

impl HttpRangeReader {
    fn fetch_block(&self, block_idx: u64) -> ParquetResult<Bytes> {
        if let Ok(guard) = self.mem_blocks.lock()
            && let Some(cached) = guard.get(&block_idx)
        {
            return Ok(cached.clone());
        }
        let cache_file = self.range_dir.join(format!("blk_{block_idx}.bin"));
        if let Ok(cached) = fs::read(&cache_file) {
            let bytes = Bytes::from(cached);
            self.cache_mem_block(block_idx, bytes.clone());
            return Ok(bytes);
        }
        let start = block_idx.saturating_mul(RANGE_BLOCK_SIZE);
        if start >= self.total_len {
            return Ok(Bytes::new());
        }
        let end = start
            .saturating_add(RANGE_BLOCK_SIZE)
            .saturating_sub(1)
            .min(self.total_len.saturating_sub(1));
        let range_header = format!("bytes={start}-{end}");
        let raw = fetch_with_retry(&self.agent, &self.url, Some(&range_header))
            .map_err(|err| ParquetError::General(err.to_string()))?;
        let part = cache_file.with_extension("bin.part");
        if fs::write(&part, &raw).is_ok() {
            drop(fs::rename(&part, &cache_file));
        }
        let bytes = Bytes::from(raw);
        self.cache_mem_block(block_idx, bytes.clone());
        Ok(bytes)
    }

    fn cache_mem_block(&self, block_idx: u64, bytes: Bytes) {
        if let Ok(mut guard) = self.mem_blocks.lock() {
            if guard.len() > 128 {
                guard.clear();
            }
            guard.insert(block_idx, bytes);
        }
    }

    fn read_slice_at(&self, start: u64, out: &mut [u8]) -> ParquetResult<usize> {
        let avail = self.total_len.saturating_sub(start);
        let to_read = (out.len() as u64).min(avail) as usize;
        if to_read == 0 {
            return Ok(0);
        }
        let mut done = 0_usize;
        while done < to_read {
            let cur = start.saturating_add(done as u64);
            let block_idx = cur / RANGE_BLOCK_SIZE;
            let in_block = (cur % RANGE_BLOCK_SIZE) as usize;
            let block = self.fetch_block(block_idx)?;
            let Some(block_tail) = block.get(in_block..) else {
                break;
            };
            if block_tail.is_empty() {
                break;
            }
            let take = (to_read - done).min(block_tail.len());
            if let (Some(dst), Some(src)) = (
                out.get_mut(done..done.saturating_add(take)),
                block_tail.get(..take),
            ) {
                dst.copy_from_slice(src);
            }
            done = done.saturating_add(take);
        }
        Ok(done)
    }
}

/// Streaming [`Read`] adapter over [`HttpRangeReader`] without eager read-to-EOF.
pub struct HttpRangeStream {
    reader: HttpRangeReader,
    pos: u64,
}

impl Read for HttpRangeStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self
            .reader
            .read_slice_at(self.pos, buf)
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        self.pos = self.pos.saturating_add(n as u64);
        Ok(n)
    }
}

impl Seek for HttpRangeStream {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let total = i128::from(self.reader.total_len);
        let next = match pos {
            SeekFrom::Start(off) => i128::from(off),
            SeekFrom::Current(delta) => i128::from(self.pos).saturating_add(i128::from(delta)),
            SeekFrom::End(delta) => total.saturating_add(i128::from(delta)),
        };
        if next < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "negative seek position",
            ));
        }
        self.pos = u64::try_from(next).unwrap_or(u64::MAX);
        Ok(self.pos)
    }
}

impl Length for HttpRangeReader {
    fn len(&self) -> u64 {
        self.total_len
    }
}

impl ChunkReader for HttpRangeReader {
    type T = HttpRangeStream;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        Ok(HttpRangeStream {
            reader: self.clone(),
            pos: start,
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let avail = self.total_len.saturating_sub(start) as usize;
        let target_len = length.min(avail);
        let mut out = vec![0_u8; target_len];
        let mut done = 0_usize;
        while done < target_len {
            let n = self.read_slice_at(
                start.saturating_add(done as u64),
                out.get_mut(done..).unwrap_or(&mut []),
            )?;
            if n == 0 {
                break;
            }
            done = done.saturating_add(n);
        }
        out.truncate(done);
        Ok(Bytes::from(out))
    }
}

fn head_content_length(agent: &ureq::Agent, url: &str) -> Result<u64, IngestError> {
    let resp = agent.head(url).call().map_err(|err| IngestError::Http {
        url: url.to_string(),
        reason: err.to_string(),
    })?;
    let header = resp
        .header("Content-Length")
        .ok_or_else(|| IngestError::Http {
            url: url.to_string(),
            reason: "missing Content-Length header on HEAD".to_string(),
        })?;
    header.parse::<u64>().map_err(|err| IngestError::Http {
        url: url.to_string(),
        reason: format!("invalid Content-Length '{header}': {err}"),
    })
}

fn fetch_with_retry(
    agent: &ureq::Agent,
    url: &str,
    range: Option<&str>,
) -> Result<Vec<u8>, IngestError> {
    let mut last_err = String::new();
    for attempt in 0..3_u32 {
        let req = match range {
            Some(r) => agent.get(url).set("Range", r),
            None => agent.get(url),
        };
        match req.call() {
            Ok(resp) => {
                let mut buf = Vec::new();
                resp.into_reader()
                    .read_to_end(&mut buf)
                    .map_err(|err| IngestError::Http {
                        url: url.to_string(),
                        reason: err.to_string(),
                    })?;
                return Ok(buf);
            }
            Err(err) => {
                last_err = err.to_string();
                if attempt < 2 {
                    std::thread::sleep(Duration::from_millis(
                        300_u64 * u64::from(attempt.wrapping_add(1)),
                    ));
                }
            }
        }
    }
    Err(IngestError::Http {
        url: url.to_string(),
        reason: last_err,
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

#[cfg(test)]
mod tests;
