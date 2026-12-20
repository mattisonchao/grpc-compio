use prost::{Message, Name};
use prost_types::Any;

use crate::{DetailsError, pb};

/// One error detail of a status: a standard `google.rpc` error detail, or
/// an [`Any`] of another type, kept as it came.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ErrorDetail {
    /// `google.rpc.RetryInfo`: when the client may retry.
    RetryInfo(pb::RetryInfo),
    /// `google.rpc.DebugInfo`: a stack trace and a detail, for debugging.
    DebugInfo(pb::DebugInfo),
    /// `google.rpc.QuotaFailure`: the quotas the call ran out of.
    QuotaFailure(pb::QuotaFailure),
    /// `google.rpc.ErrorInfo`: the reason, its domain and metadata.
    ErrorInfo(pb::ErrorInfo),
    /// `google.rpc.PreconditionFailure`: the preconditions that failed.
    PreconditionFailure(pb::PreconditionFailure),
    /// `google.rpc.BadRequest`: the request fields that are wrong.
    BadRequest(pb::BadRequest),
    /// `google.rpc.RequestInfo`: the request's ID, for a bug report.
    RequestInfo(pb::RequestInfo),
    /// `google.rpc.ResourceInfo`: the resource the call was about.
    ResourceInfo(pb::ResourceInfo),
    /// `google.rpc.Help`: links to documentation.
    Help(pb::Help),
    /// `google.rpc.LocalizedMessage`: the error in the user's language.
    LocalizedMessage(pb::LocalizedMessage),
    /// A detail of any other type, as it came.
    Unknown(Any),
}

/// Calls `$m!` with every standard detail type: its variant (also its
/// message type in `pb`), its getter name and tonic's reader name.
macro_rules! for_each_detail {
    ($m:ident) => {
        $m! {
            (RetryInfo, retry_info, "get_details_retry_info"),
            (DebugInfo, debug_info, "get_details_debug_info"),
            (QuotaFailure, quota_failure, "get_details_quota_failure"),
            (ErrorInfo, error_info, "get_details_error_info"),
            (PreconditionFailure, precondition_failure, "get_details_precondition_failure"),
            (BadRequest, bad_request, "get_details_bad_request"),
            (RequestInfo, request_info, "get_details_request_info"),
            (ResourceInfo, resource_info, "get_details_resource_info"),
            (Help, help, "get_details_help"),
            (LocalizedMessage, localized_message, "get_details_localized_message"),
        }
    };
}
pub(crate) use for_each_detail;

macro_rules! detail_impls {
    ($(($ty:ident, $getter:ident, $alias:literal),)*) => {
        $(
            impl From<pb::$ty> for ErrorDetail {
                fn from(detail: pb::$ty) -> ErrorDetail {
                    ErrorDetail::$ty(detail)
                }
            }
        )*

        impl ErrorDetail {
            /// Reads an [`Any`]: a standard detail by its type URL (the
            /// name after its last `/`), any other type as
            /// [`ErrorDetail::Unknown`].
            ///
            /// # Errors
            ///
            /// [`DetailsError::Detail`] when the type URL names a standard
            /// detail but the bytes don't decode as one.
            pub fn from_any(any: Any) -> Result<ErrorDetail, DetailsError> {
                let name = any.type_url.rsplit('/').next().unwrap_or_default();
                $(
                    if name == <pb::$ty as Name>::full_name() {
                        return match pb::$ty::decode(any.value.as_slice()) {
                            Ok(detail) => Ok(ErrorDetail::$ty(detail)),
                            Err(source) => Err(DetailsError::Detail {
                                type_url: any.type_url,
                                source,
                            }),
                        };
                    }
                )*
                Ok(ErrorDetail::Unknown(any))
            }

            /// The detail as an [`Any`], with the type URL
            /// `type.googleapis.com/google.rpc.<Name>`.
            pub fn into_any(self) -> Any {
                match self {
                    $(
                        ErrorDetail::$ty(detail) => Any {
                            type_url: <pb::$ty as Name>::type_url(),
                            value: detail.encode_to_vec(),
                        },
                    )*
                    ErrorDetail::Unknown(any) => any,
                }
            }
        }
    };
}
for_each_detail!(detail_impls);
