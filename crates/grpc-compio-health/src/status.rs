use std::fmt;

use super::pb::health_check_response::ServingStatus as Wire;

/// The health a [`HealthReporter`](crate::HealthReporter) can give a service.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ServingStatus {
    /// Nothing is known about the service's health yet.
    Unknown,
    /// The service is healthy and accepting calls.
    Serving,
    /// The service should not be sent calls.
    NotServing,
}

impl ServingStatus {
    fn name(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::Serving => "Serving",
            Self::NotServing => "NotServing",
        }
    }
}

impl fmt::Display for ServingStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl From<ServingStatus> for Wire {
    fn from(status: ServingStatus) -> Wire {
        match status {
            ServingStatus::Unknown => Wire::Unknown,
            ServingStatus::Serving => Wire::Serving,
            ServingStatus::NotServing => Wire::NotServing,
        }
    }
}
