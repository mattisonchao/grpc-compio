use std::time::Duration;

use prost_types::Any;

use crate::detail::for_each_detail;
use crate::{ErrorDetail, pb};

/// The error details of a status, at most one of each standard type, plus
/// the details of other types as they came.
///
/// Build it with the `with_*` constructors and the `set_*` and `add_*`
/// methods, send it with
/// [`StatusExt::with_error_details`](crate::StatusExt::with_error_details),
/// and read it back with
/// [`StatusExt::check_error_details`](crate::StatusExt::check_error_details):
///
/// ```
/// use std::time::Duration;
///
/// use grpc_compio::Code;
/// use grpc_compio_types::{ErrorDetails, StatusExt};
///
/// let mut details = ErrorDetails::with_bad_request_violation("name", "must not be empty");
/// details.set_retry_info(Duration::from_secs(1));
/// let status = grpc_compio::Status::with_error_details(Code::InvalidArgument, "bad name", details);
///
/// let read = status.check_error_details().unwrap();
/// assert_eq!(read.bad_request().unwrap().field_violations[0].field, "name");
/// ```
///
/// A later detail of a type replaces an earlier one of the same type.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ErrorDetails {
    pub(crate) retry_info: Option<pb::RetryInfo>,
    pub(crate) debug_info: Option<pb::DebugInfo>,
    pub(crate) quota_failure: Option<pb::QuotaFailure>,
    pub(crate) error_info: Option<pb::ErrorInfo>,
    pub(crate) precondition_failure: Option<pb::PreconditionFailure>,
    pub(crate) bad_request: Option<pb::BadRequest>,
    pub(crate) request_info: Option<pb::RequestInfo>,
    pub(crate) resource_info: Option<pb::ResourceInfo>,
    pub(crate) help: Option<pb::Help>,
    pub(crate) localized_message: Option<pb::LocalizedMessage>,
    pub(crate) unknown: Vec<Any>,
}

macro_rules! getters {
    ($(($ty:ident, $getter:ident, $alias:literal),)*) => {
        impl ErrorDetails {
            $(
                #[doc = concat!("The `google.rpc.", stringify!($ty), "` detail, if there is one.")]
                pub fn $getter(&self) -> Option<&pb::$ty> {
                    self.$getter.as_ref()
                }
            )*

            /// Adds `detail`, replacing one of the same standard type. A
            /// detail of another type ([`ErrorDetail::Unknown`]) is added
            /// after the others.
            pub fn insert(&mut self, detail: impl Into<ErrorDetail>) -> &mut ErrorDetails {
                match detail.into() {
                    $(ErrorDetail::$ty(detail) => self.$getter = Some(detail),)*
                    ErrorDetail::Unknown(any) => self.unknown.push(any),
                }
                self
            }

            /// Every detail, the standard ones first (in the order of
            /// [`ErrorDetail`]'s variants), then the others as they came.
            pub fn into_vec(self) -> Vec<ErrorDetail> {
                let mut all = Vec::new();
                $(
                    if let Some(detail) = self.$getter {
                        all.push(ErrorDetail::$ty(detail));
                    }
                )*
                all.extend(self.unknown.into_iter().map(ErrorDetail::Unknown));
                all
            }

            /// Whether there are no details.
            pub fn is_empty(&self) -> bool {
                $(self.$getter.is_none() &&)* self.unknown.is_empty()
            }
        }
    };
}
for_each_detail!(getters);

impl ErrorDetails {
    /// No details.
    pub fn new() -> ErrorDetails {
        ErrorDetails::default()
    }

    /// The details of other types than the standard ones, as they came.
    pub fn unknown(&self) -> &[Any] {
        &self.unknown
    }

    // --- RetryInfo ---------------------------------------------------------

    /// Details with a `RetryInfo`: retry after `retry_delay`, or `None` to
    /// leave the delay out.
    pub fn with_retry_info(retry_delay: impl Into<Option<Duration>>) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_retry_info(retry_delay);
        details
    }

    /// Sets the `RetryInfo`: see [`with_retry_info`](Self::with_retry_info).
    /// A delay too long for a protobuf `Duration` is cut to the longest one.
    pub fn set_retry_info(
        &mut self,
        retry_delay: impl Into<Option<Duration>>,
    ) -> &mut ErrorDetails {
        let retry_delay = retry_delay.into().map(|delay| {
            prost_types::Duration::try_from(delay).unwrap_or(prost_types::Duration {
                seconds: i64::MAX,
                nanos: 999_999_999,
            })
        });
        self.insert(pb::RetryInfo { retry_delay })
    }

    // --- DebugInfo ---------------------------------------------------------

    /// Details with a `DebugInfo`: a stack trace and a detail.
    pub fn with_debug_info(
        stack_entries: impl IntoIterator<Item = impl Into<String>>,
        detail: impl Into<String>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_debug_info(stack_entries, detail);
        details
    }

    /// Sets the `DebugInfo`.
    pub fn set_debug_info(
        &mut self,
        stack_entries: impl IntoIterator<Item = impl Into<String>>,
        detail: impl Into<String>,
    ) -> &mut ErrorDetails {
        self.insert(pb::DebugInfo {
            stack_entries: stack_entries.into_iter().map(Into::into).collect(),
            detail: detail.into(),
        })
    }

    // --- QuotaFailure ------------------------------------------------------

    /// Details with a `QuotaFailure` of `violations`.
    pub fn with_quota_failure(
        violations: impl IntoIterator<Item = pb::quota_failure::Violation>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_quota_failure(violations);
        details
    }

    /// Details with a `QuotaFailure` of one violation.
    pub fn with_quota_failure_violation(
        subject: impl Into<String>,
        description: impl Into<String>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.add_quota_failure_violation(subject, description);
        details
    }

    /// Sets the `QuotaFailure`.
    pub fn set_quota_failure(
        &mut self,
        violations: impl IntoIterator<Item = pb::quota_failure::Violation>,
    ) -> &mut ErrorDetails {
        self.insert(pb::QuotaFailure {
            violations: violations.into_iter().collect(),
        })
    }

    /// Adds a violation to the `QuotaFailure`, creating it if needed.
    pub fn add_quota_failure_violation(
        &mut self,
        subject: impl Into<String>,
        description: impl Into<String>,
    ) -> &mut ErrorDetails {
        let failure = self.quota_failure.get_or_insert_default();
        failure.violations.push(pb::quota_failure::Violation {
            subject: subject.into(),
            description: description.into(),
            ..Default::default()
        });
        self
    }

    // --- ErrorInfo ---------------------------------------------------------

    /// Details with an `ErrorInfo`: the error's `reason`, the `domain` that
    /// defines it, and `metadata` about it.
    pub fn with_error_info(
        reason: impl Into<String>,
        domain: impl Into<String>,
        metadata: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_error_info(reason, domain, metadata);
        details
    }

    /// Sets the `ErrorInfo`.
    pub fn set_error_info(
        &mut self,
        reason: impl Into<String>,
        domain: impl Into<String>,
        metadata: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> &mut ErrorDetails {
        self.insert(pb::ErrorInfo {
            reason: reason.into(),
            domain: domain.into(),
            metadata: metadata
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        })
    }

    // --- PreconditionFailure -----------------------------------------------

    /// Details with a `PreconditionFailure` of `violations`.
    pub fn with_precondition_failure(
        violations: impl IntoIterator<Item = pb::precondition_failure::Violation>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_precondition_failure(violations);
        details
    }

    /// Details with a `PreconditionFailure` of one violation.
    pub fn with_precondition_failure_violation(
        violation_type: impl Into<String>,
        subject: impl Into<String>,
        description: impl Into<String>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.add_precondition_failure_violation(violation_type, subject, description);
        details
    }

    /// Sets the `PreconditionFailure`.
    pub fn set_precondition_failure(
        &mut self,
        violations: impl IntoIterator<Item = pb::precondition_failure::Violation>,
    ) -> &mut ErrorDetails {
        self.insert(pb::PreconditionFailure {
            violations: violations.into_iter().collect(),
        })
    }

    /// Adds a violation to the `PreconditionFailure`, creating it if needed.
    pub fn add_precondition_failure_violation(
        &mut self,
        violation_type: impl Into<String>,
        subject: impl Into<String>,
        description: impl Into<String>,
    ) -> &mut ErrorDetails {
        let failure = self.precondition_failure.get_or_insert_default();
        failure
            .violations
            .push(pb::precondition_failure::Violation {
                r#type: violation_type.into(),
                subject: subject.into(),
                description: description.into(),
            });
        self
    }

    // --- BadRequest --------------------------------------------------------

    /// Details with a `BadRequest` of `field_violations`.
    pub fn with_bad_request(
        field_violations: impl IntoIterator<Item = pb::bad_request::FieldViolation>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_bad_request(field_violations);
        details
    }

    /// Details with a `BadRequest` of one field violation.
    pub fn with_bad_request_violation(
        field: impl Into<String>,
        description: impl Into<String>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.add_bad_request_violation(field, description);
        details
    }

    /// Sets the `BadRequest`.
    pub fn set_bad_request(
        &mut self,
        field_violations: impl IntoIterator<Item = pb::bad_request::FieldViolation>,
    ) -> &mut ErrorDetails {
        self.insert(pb::BadRequest {
            field_violations: field_violations.into_iter().collect(),
        })
    }

    /// Adds a field violation to the `BadRequest`, creating it if needed.
    pub fn add_bad_request_violation(
        &mut self,
        field: impl Into<String>,
        description: impl Into<String>,
    ) -> &mut ErrorDetails {
        let bad_request = self.bad_request.get_or_insert_default();
        bad_request
            .field_violations
            .push(pb::bad_request::FieldViolation {
                field: field.into(),
                description: description.into(),
                ..Default::default()
            });
        self
    }

    // --- RequestInfo -------------------------------------------------------

    /// Details with a `RequestInfo`: the request's ID, and data about how
    /// it was served.
    pub fn with_request_info(
        request_id: impl Into<String>,
        serving_data: impl Into<String>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_request_info(request_id, serving_data);
        details
    }

    /// Sets the `RequestInfo`.
    pub fn set_request_info(
        &mut self,
        request_id: impl Into<String>,
        serving_data: impl Into<String>,
    ) -> &mut ErrorDetails {
        self.insert(pb::RequestInfo {
            request_id: request_id.into(),
            serving_data: serving_data.into(),
        })
    }

    // --- ResourceInfo ------------------------------------------------------

    /// Details with a `ResourceInfo`: the resource's type, name and owner,
    /// and what went wrong with it.
    pub fn with_resource_info(
        resource_type: impl Into<String>,
        resource_name: impl Into<String>,
        owner: impl Into<String>,
        description: impl Into<String>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_resource_info(resource_type, resource_name, owner, description);
        details
    }

    /// Sets the `ResourceInfo`.
    pub fn set_resource_info(
        &mut self,
        resource_type: impl Into<String>,
        resource_name: impl Into<String>,
        owner: impl Into<String>,
        description: impl Into<String>,
    ) -> &mut ErrorDetails {
        self.insert(pb::ResourceInfo {
            resource_type: resource_type.into(),
            resource_name: resource_name.into(),
            owner: owner.into(),
            description: description.into(),
        })
    }

    // --- Help --------------------------------------------------------------

    /// Details with a `Help` of `links`.
    pub fn with_help(links: impl IntoIterator<Item = pb::help::Link>) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_help(links);
        details
    }

    /// Details with a `Help` of one link.
    pub fn with_help_link(description: impl Into<String>, url: impl Into<String>) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.add_help_link(description, url);
        details
    }

    /// Sets the `Help`.
    pub fn set_help(
        &mut self,
        links: impl IntoIterator<Item = pb::help::Link>,
    ) -> &mut ErrorDetails {
        self.insert(pb::Help {
            links: links.into_iter().collect(),
        })
    }

    /// Adds a link to the `Help`, creating it if needed.
    pub fn add_help_link(
        &mut self,
        description: impl Into<String>,
        url: impl Into<String>,
    ) -> &mut ErrorDetails {
        let help = self.help.get_or_insert_default();
        help.links.push(pb::help::Link {
            description: description.into(),
            url: url.into(),
        });
        self
    }

    // --- LocalizedMessage --------------------------------------------------

    /// Details with a `LocalizedMessage`: the error in `locale` (a BCP 47
    /// tag such as `en-US`).
    pub fn with_localized_message(
        locale: impl Into<String>,
        message: impl Into<String>,
    ) -> ErrorDetails {
        let mut details = ErrorDetails::new();
        details.set_localized_message(locale, message);
        details
    }

    /// Sets the `LocalizedMessage`.
    pub fn set_localized_message(
        &mut self,
        locale: impl Into<String>,
        message: impl Into<String>,
    ) -> &mut ErrorDetails {
        self.insert(pb::LocalizedMessage {
            locale: locale.into(),
            message: message.into(),
        })
    }
}

impl FromIterator<ErrorDetail> for ErrorDetails {
    /// Details from a list: a later detail of a type replaces an earlier
    /// one.
    fn from_iter<I: IntoIterator<Item = ErrorDetail>>(details: I) -> ErrorDetails {
        let mut all = ErrorDetails::new();
        for detail in details {
            all.insert(detail);
        }
        all
    }
}

impl From<ErrorDetails> for Vec<ErrorDetail> {
    fn from(details: ErrorDetails) -> Vec<ErrorDetail> {
        details.into_vec()
    }
}
