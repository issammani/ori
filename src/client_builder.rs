//! Configuration of client connections.

use std::net::ToSocketAddrs;
use std::time::Duration;

use crate::{Client, ClientError, ClusterConfig};

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Configures connections to standalone servers and cluster nodes.
///
/// By default, connections have a five-second connection timeout
/// and thirty-second read and write timeouts.
#[derive(Debug, Clone, Copy)]
pub struct ClientBuilder {
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) read_timeout: Option<Duration>,
    pub(crate) write_timeout: Option<Duration>,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            connect_timeout: Some(DEFAULT_CONNECT_TIMEOUT),
            read_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            write_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
        }
    }
}

impl ClientBuilder {
    /// Creates a client builder with default connection settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the timeout for establishing a TCP connection.
    ///
    /// The timeout applies to each resolved socket address,
    /// not to DNS resolution.
    pub fn connect_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.connect_timeout = timeout.into();

        self
    }

    /// Sets the timeout for individual socket reads.
    ///
    /// Passing `None` disables the timeout.
    pub fn read_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.read_timeout = timeout.into();

        self
    }

    /// Sets the timeout for individual socket writes.
    ///
    /// Passing `None` disables the timeout.
    pub fn write_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.write_timeout = timeout.into();

        self
    }

    /// Sets both read and write timeouts.
    ///
    /// This does not impose an end-to-end request deadline.
    pub fn request_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        let timeout = timeout.into();

        self.read_timeout = timeout;
        self.write_timeout = timeout;

        self
    }

    /// Establishes a connection using the configured settings.
    pub fn connect(self, address: impl ToSocketAddrs) -> Result<Client, ClientError> {
        Client::connect_with(address, self)
    }

    /// Creates a cluster client using the configured settings.
    ///
    /// Connections are established lazily.
    pub fn cluster(self, config: ClusterConfig) -> Client {
        Client::cluster_with(config, self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uses_default_timeouts() {
        let builder = ClientBuilder::new();

        assert_eq!(builder.connect_timeout, Some(Duration::from_secs(5)));
        assert_eq!(builder.read_timeout, Some(Duration::from_secs(30)));
        assert_eq!(builder.write_timeout, Some(Duration::from_secs(30)));
    }

    #[test]
    fn configures_timeouts_independently() {
        let builder = ClientBuilder::new()
            .connect_timeout(Duration::from_secs(1))
            .read_timeout(Duration::from_secs(2))
            .write_timeout(Duration::from_secs(3));

        assert_eq!(builder.connect_timeout, Some(Duration::from_secs(1)));
        assert_eq!(builder.read_timeout, Some(Duration::from_secs(2)));
        assert_eq!(builder.write_timeout, Some(Duration::from_secs(3)));
    }

    #[test]
    fn configures_request_timeout() {
        let timeout = Duration::from_secs(10);
        let builder = ClientBuilder::new().request_timeout(timeout);

        assert_eq!(builder.read_timeout, Some(timeout));
        assert_eq!(builder.write_timeout, Some(timeout));
    }

    #[test]
    fn disables_timeouts() {
        let builder = ClientBuilder::new()
            .connect_timeout(None)
            .request_timeout(None);

        assert_eq!(builder.connect_timeout, None);
        assert_eq!(builder.read_timeout, None);
        assert_eq!(builder.write_timeout, None);
    }
}
