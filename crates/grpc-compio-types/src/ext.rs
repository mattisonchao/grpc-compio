use std::borrow::Cow;

use bytes::Bytes;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Code, Status};
use prost::Message;
use prost_types::Any;

use crate::detail::for_each_detail;
use crate::{DetailsError, ErrorDetail, ErrorDetails, pb};

mod sealed {
    use std::borrow::Cow;

    use prost_types::Any;

    use crate::DetailsError;

    pub trait Sealed {
        /// The encoded details, or an error if they aren't a
        /// `google.rpc.Status`.
        fn anys(&self) -> Result<Cow<'_, [Any]>, DetailsError>;
    }
}
use sealed::Sealed;

/// Decodes each `Any`. With `lossy`, skips the ones that don't decode.
fn decode(anys: &[Any], lossy: bool) -> Result<Vec<ErrorDetail>, DetailsError> {
    let mut details = Vec::with_capacity(anys.len());
    for any in anys {
        match ErrorDetail::from_any(any.clone()) {
            Ok(detail) => details.push(detail),
            Err(_) if lossy => {}
            Err(err) => return Err(err),
        }
    }
    Ok(details)
}

/// The readers both traits share, on top of [`Sealed::anys`].
macro_rules! readers {
    ($(($ty:ident, $getter:ident, $alias:literal),)*) => {
        /// Every error detail, at most one of each standard type (a later
        /// one replaces an earlier one). No details read as empty
        /// [`ErrorDetails`].
        ///
        /// # Errors
        ///
        /// [`DetailsError`] when the details aren't a `google.rpc.Status`,
        /// or a standard detail in it doesn't decode.
        fn check_error_details(&self) -> Result<ErrorDetails, DetailsError> {
            Ok(self.check_error_details_vec()?.into_iter().collect())
        }

        /// As [`check_error_details`](Self::check_error_details), but
        /// skipping what doesn't decode: details that aren't a
        /// `google.rpc.Status` read as empty, and a standard detail that
        /// doesn't decode is left out.
        #[doc(alias = "get_error_details")]
        fn error_details(&self) -> ErrorDetails {
            self.error_details_vec().into_iter().collect()
        }

        /// Every error detail, in the order they came. No details read as
        /// an empty list.
        ///
        /// # Errors
        ///
        /// As [`check_error_details`](Self::check_error_details).
        fn check_error_details_vec(&self) -> Result<Vec<ErrorDetail>, DetailsError> {
            decode(&self.anys()?, false)
        }

        /// As [`check_error_details_vec`](Self::check_error_details_vec),
        /// but skipping what doesn't decode.
        #[doc(alias = "get_error_details_vec")]
        fn error_details_vec(&self) -> Vec<ErrorDetail> {
            match self.anys() {
                Ok(anys) => decode(&anys, true).unwrap_or_default(),
                Err(_) => Vec::new(),
            }
        }

        $(
            #[doc = concat!(
                "The `google.rpc.", stringify!($ty), "` detail, if there is one ",
                "that decodes (the last one, if there are several)."
            )]
            #[doc(alias = $alias)]
            fn $getter(&self) -> Option<pb::$ty> {
                self.error_details().$getter
            }
        )*
    };
}

macro_rules! status_ext {
    ($($detail:tt)*) => {
        /// Rich error details on [`grpc_compio::Status`]: writers with
        /// tonic's names, and readers.
        ///
        /// The details travel as an encoded `google.rpc.Status` in the
        /// status's details (`grpc-status-details-bin`). As in gRPC C++,
        /// its code and message are the status's own.
        ///
        /// ```
        /// use grpc_compio::{Code, Status};
        /// use grpc_compio_types::{ErrorDetails, StatusExt};
        ///
        /// let status = Status::with_error_details(
        ///     Code::ResourceExhausted,
        ///     "slow down",
        ///     ErrorDetails::with_quota_failure_violation("clientip:10.0.0.1", "too many calls"),
        /// );
        /// let failure = status.quota_failure().unwrap();
        /// assert_eq!(failure.violations[0].subject, "clientip:10.0.0.1");
        /// ```
        pub trait StatusExt: Sealed {
            /// A status with `code`, `message` and `details`.
            fn with_error_details(
                code: Code,
                message: impl Into<String>,
                details: ErrorDetails,
            ) -> Status;

            /// A status with `code`, `message`, `details` and custom
            /// trailers in `metadata`.
            fn with_error_details_and_metadata(
                code: Code,
                message: impl Into<String>,
                details: ErrorDetails,
                metadata: MetadataMap,
            ) -> Status;

            /// A status with `code`, `message` and the list of `details`,
            /// sent in that order.
            fn with_error_details_vec(
                code: Code,
                message: impl Into<String>,
                details: impl IntoIterator<Item = ErrorDetail>,
            ) -> Status;

            /// A status with `code`, `message`, the list of `details` and
            /// custom trailers in `metadata`.
            fn with_error_details_vec_and_metadata(
                code: Code,
                message: impl Into<String>,
                details: impl IntoIterator<Item = ErrorDetail>,
                metadata: MetadataMap,
            ) -> Status;

            readers! { $($detail)* }
        }

        /// The readers of [`StatusExt`] on a decoded `google.rpc.Status`.
        pub trait RpcStatusExt: Sealed {
            readers! { $($detail)* }
        }
    };
}
for_each_detail!(status_ext);

impl Sealed for Status {
    fn anys(&self) -> Result<Cow<'_, [Any]>, DetailsError> {
        if self.details().is_empty() {
            return Ok(Cow::Borrowed(&[]));
        }
        let status = pb::Status::decode(self.details()).map_err(DetailsError::Status)?;
        Ok(Cow::Owned(status.details))
    }
}

impl Sealed for pb::Status {
    fn anys(&self) -> Result<Cow<'_, [Any]>, DetailsError> {
        Ok(Cow::Borrowed(&self.details))
    }
}

impl StatusExt for Status {
    fn with_error_details(code: Code, message: impl Into<String>, details: ErrorDetails) -> Status {
        Status::with_error_details_vec_and_metadata(
            code,
            message,
            details.into_vec(),
            MetadataMap::new(),
        )
    }

    fn with_error_details_and_metadata(
        code: Code,
        message: impl Into<String>,
        details: ErrorDetails,
        metadata: MetadataMap,
    ) -> Status {
        Status::with_error_details_vec_and_metadata(code, message, details.into_vec(), metadata)
    }

    fn with_error_details_vec(
        code: Code,
        message: impl Into<String>,
        details: impl IntoIterator<Item = ErrorDetail>,
    ) -> Status {
        Status::with_error_details_vec_and_metadata(code, message, details, MetadataMap::new())
    }

    fn with_error_details_vec_and_metadata(
        code: Code,
        message: impl Into<String>,
        details: impl IntoIterator<Item = ErrorDetail>,
        metadata: MetadataMap,
    ) -> Status {
        let message = message.into();
        let status = pb::Status {
            code: code as i32,
            message: message.clone(),
            details: details.into_iter().map(ErrorDetail::into_any).collect(),
        };
        let encoded = Bytes::from(status.encode_to_vec());
        Status::with_details_and_metadata(code, message, encoded, metadata)
    }
}

impl RpcStatusExt for pb::Status {}
