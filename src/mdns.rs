//! Advertises the receiver as `_tidalconnect._tcp`, which is how the TIDAL app finds it.

use std::net::IpAddr;

use anyhow::Context;
use mdns_sd::{ServiceDaemon, ServiceInfo};

const SERVICE_TYPE: &str = "_tidalconnect._tcp.local.";

pub struct Advertisement {
    pub model_name: String,
    pub friendly_name: String,
    pub device_id: String,
    pub port: u16,
    /// Addresses to publish. Empty: every address of every interface, which on a host with
    /// container bridges includes ones a phone cannot reach.
    pub addresses: Vec<IpAddr>,
}

/// Keeps the service registered for as long as it is alive.
pub struct Mdns {
    daemon: ServiceDaemon,
    fullname: String,
}

impl Mdns {
    pub fn advertise(ad: &Advertisement) -> anyhow::Result<Self> {
        let daemon = ServiceDaemon::new().context("cannot start the mDNS responder")?;
        // Same instance name and TXT record as tidal-connect-ng. `ca` is a capability mask
        // that it always leaves at 0.
        let instance = format!("{}-{}", ad.model_name, ad.device_id);
        let host = format!("tidal-{}.local.", &ad.device_id[..8]);
        let txt = [
            ("mn", ad.model_name.as_str()),
            ("ca", "0"),
            ("id", ad.device_id.as_str()),
            ("fn", ad.friendly_name.as_str()),
            ("ve", "1"),
        ];
        let mut info = ServiceInfo::new(SERVICE_TYPE, &instance, &host, &ad.addresses[..], ad.port, &txt[..])
            .context("invalid mDNS service")?;
        if ad.addresses.is_empty() {
            info = info.enable_addr_auto();
        }
        let fullname = info.get_fullname().to_owned();
        daemon.register(info).context("cannot register the mDNS service")?;
        tracing::info!(%instance, %host, port = ad.port, "advertising on mDNS");
        Ok(Self { daemon, fullname })
    }
}

impl Drop for Mdns {
    fn drop(&mut self) {
        // Sends the goodbye packets, so the app drops the device at once.
        if let Ok(done) = self.daemon.unregister(&self.fullname) {
            let _ = done.recv_timeout(std::time::Duration::from_secs(1));
        }
        let _ = self.daemon.shutdown();
    }
}
