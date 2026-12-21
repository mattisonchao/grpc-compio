//! Prometheus scraping and health probes (the `prometheus` feature): a
//! [`MetricsEndpoint`] that renders the OpenTelemetry SDK's metrics as
//! Prometheus text, and [`serve_metrics`], an admin server with
//! `/metrics`, `/live` and `/ready`.

mod admin;
mod endpoint;
mod text;

pub use self::admin::{AdminServer, serve_metrics};
pub use self::endpoint::{MetricsEndpoint, MetricsQuery, MetricsReader};

#[cfg(test)]
mod tests;
