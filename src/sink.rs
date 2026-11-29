//! The connection to a snapserver `tcp://…?mode=server` source.
//!
//! The snapserver treats the source as playing exactly while a client is connected, so the
//! player opens this when audio should be heard and closes it when it should not.

use std::io::Write;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_INTERVAL: Duration = Duration::from_secs(5);

pub struct Sink {
    address: String,
    stream: Option<TcpStream>,
    retry_at: Option<Instant>,
}

impl Sink {
    pub fn new(address: String) -> Self {
        Self { address, stream: None, retry_at: None }
    }

    fn connect(&self) -> std::io::Result<TcpStream> {
        let mut last = std::io::Error::new(std::io::ErrorKind::NotFound, "no address");
        for address in self.address.to_socket_addrs()?.collect::<Vec<SocketAddr>>() {
            match TcpStream::connect_timeout(&address, CONNECT_TIMEOUT) {
                Ok(stream) => {
                    stream.set_nodelay(true)?;
                    stream.set_write_timeout(Some(SEND_TIMEOUT))?;
                    return Ok(stream);
                }
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Sends the audio, connecting first if needed. While the snapserver is away the audio
    /// is dropped, and the connection is tried again every few seconds.
    pub fn write(&mut self, pcm: &[u8]) {
        if self.stream.is_none() {
            if self.retry_at.is_some_and(|at| Instant::now() < at) {
                return;
            }
            match self.connect() {
                Ok(stream) => {
                    tracing::info!(address = %self.address, "connected to the snapserver");
                    self.stream = Some(stream);
                    self.retry_at = None;
                }
                Err(e) => {
                    tracing::warn!(address = %self.address, "cannot reach the snapserver: {e}");
                    self.retry_at = Some(Instant::now() + RETRY_INTERVAL);
                    return;
                }
            }
        }
        if let Err(e) = self.stream.as_mut().unwrap().write_all(pcm) {
            tracing::warn!("lost the snapserver: {e}");
            self.stream = None;
            self.retry_at = Some(Instant::now() + RETRY_INTERVAL);
        }
    }

    pub fn close(&mut self) {
        if self.stream.take().is_some() {
            tracing::info!("disconnected from the snapserver");
        }
        self.retry_at = None;
    }
}
