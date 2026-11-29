//! A track on TIDAL's CDN as a seekable byte stream, fetched in ranges as it is read.

use std::collections::VecDeque;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use std::time::Duration;

const BLOCK: u64 = 1 << 20;
/// Blocks kept: enough for the decoder to look back to the file header after a seek.
const KEPT_BLOCKS: usize = 8;

fn io_error(text: String) -> std::io::Error {
    std::io::Error::other(text)
}

pub struct HttpSource {
    agent: ureq::Agent,
    url: String,
    length: u64,
    position: u64,
    blocks: VecDeque<(u64, Arc<Vec<u8>>)>,
}

impl HttpSource {
    pub fn open(url: &str) -> std::io::Result<Self> {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(30)))
            .user_agent(crate::tidal::USER_AGENT)
            .build()
            .new_agent();
        let mut source = Self { agent, url: url.to_owned(), length: 0, position: 0, blocks: VecDeque::new() };
        let (first, total) = source.fetch(0)?;
        source.length = total;
        source.blocks.push_back((0, Arc::new(first)));
        Ok(source)
    }

    /// One block and the file's total length.
    fn fetch_once(&self, index: u64) -> std::io::Result<(Vec<u8>, u64)> {
        let start = index * BLOCK;
        let end = match self.length {
            0 => start + BLOCK - 1,
            length => (start + BLOCK).min(length) - 1,
        };
        let response = self
            .agent
            .get(&self.url)
            .header("range", format!("bytes={start}-{end}"))
            .call()
            .map_err(|e| io_error(e.to_string()))?;
        let status = response.status().as_u16();
        if status != 206 {
            return Err(io_error(format!("the stream server answered HTTP {status} to a range request")));
        }
        let total = response
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit('/').next())
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| io_error("range answer without a usable Content-Range".into()))?;
        let mut data = Vec::with_capacity((end - start + 1) as usize);
        response.into_body().into_reader().take(BLOCK).read_to_end(&mut data)?;
        Ok((data, total))
    }

    fn fetch(&self, index: u64) -> std::io::Result<(Vec<u8>, u64)> {
        let mut last = None;
        for attempt in 0..3 {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(300 * attempt));
            }
            match self.fetch_once(index) {
                Ok(done) => return Ok(done),
                Err(e) => {
                    tracing::warn!(block = index, "stream fetch failed: {e}");
                    last = Some(e);
                }
            }
        }
        Err(last.unwrap())
    }

    fn block(&mut self, index: u64) -> std::io::Result<Arc<Vec<u8>>> {
        if let Some((_, data)) = self.blocks.iter().find(|(i, _)| *i == index) {
            return Ok(data.clone());
        }
        let data = Arc::new(self.fetch(index)?.0);
        if self.blocks.len() >= KEPT_BLOCKS {
            // The first block holds the header; drop the oldest of the others.
            self.blocks.remove(1);
        }
        self.blocks.push_back((index, data.clone()));
        Ok(data)
    }
}

impl Read for HttpSource {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.position >= self.length || out.is_empty() {
            return Ok(0);
        }
        let block = self.block(self.position / BLOCK)?;
        let offset = (self.position % BLOCK) as usize;
        if offset >= block.len() {
            return Err(io_error("the stream server sent a short block".into()));
        }
        let n = out.len().min(block.len() - offset);
        out[..n].copy_from_slice(&block[offset..offset + n]);
        self.position += n as u64;
        Ok(n)
    }
}

impl Seek for HttpSource {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        let target = match to {
            SeekFrom::Start(at) => at as i64,
            SeekFrom::End(by) => self.length as i64 + by,
            SeekFrom::Current(by) => self.position as i64 + by,
        };
        if target < 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "seek before the start"));
        }
        self.position = target as u64;
        Ok(self.position)
    }
}

impl symphonia::core::io::MediaSource for HttpSource {
    fn is_seekable(&self) -> bool {
        true
    }
    fn byte_len(&self) -> Option<u64> {
        Some(self.length)
    }
}
