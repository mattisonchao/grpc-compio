//! The canonical gRPC status codes, their numbers and names.

#[allow(clippy::wildcard_imports)]
use super::*;

/// Every code, indexed by its number.
pub(super) const CODES: [Code; 17] = [
    Code::Ok,
    Code::Cancelled,
    Code::Unknown,
    Code::InvalidArgument,
    Code::DeadlineExceeded,
    Code::NotFound,
    Code::AlreadyExists,
    Code::PermissionDenied,
    Code::ResourceExhausted,
    Code::FailedPrecondition,
    Code::Aborted,
    Code::OutOfRange,
    Code::Unimplemented,
    Code::Internal,
    Code::Unavailable,
    Code::DataLoss,
    Code::Unauthenticated,
];

/// `grpc-status` values, indexed by code number.
pub(super) const CODE_DIGITS: [&str; 17] = [
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16",
];

impl Code {
    /// The code numbered `value`, or [`Code::Unknown`] for a number gRPC
    /// does not define.
    pub const fn from_i32(value: i32) -> Code {
        if value >= 0 && (value as usize) < CODES.len() {
            CODES[value as usize]
        } else {
            Code::Unknown
        }
    }

    /// Parses a `grpc-status` value: the code's number in decimal ASCII.
    /// Anything else, including numbers gRPC does not define, gives
    /// [`Code::Unknown`].
    pub fn from_bytes(bytes: &[u8]) -> Code {
        let well_formed = match bytes {
            [d] => d.is_ascii_digit(),
            [b'1'..=b'9', d] => d.is_ascii_digit(),
            _ => false,
        };
        if !well_formed {
            tracing::trace!(value = ?bytes, "unparseable grpc-status");
            return Code::Unknown;
        }
        let number = bytes.iter().fold(0, |n, d| n * 10 + i32::from(d - b'0'));
        Code::from_i32(number)
    }

    pub(super) fn to_header_value(self) -> HeaderValue {
        HeaderValue::from_static(CODE_DIGITS[self as usize])
    }

    /// A short English explanation of the code, also what `Display` prints.
    ///
    /// ```
    /// use grpc_compio::Code;
    ///
    /// assert_eq!(Code::NotFound.description(), "requested entity not found");
    /// assert_eq!(Code::Unavailable.to_string(), Code::Unavailable.description());
    /// ```
    pub fn description(&self) -> &'static str {
        match self {
            Code::Ok => "success",
            Code::Cancelled => "operation cancelled",
            Code::Unknown => "unknown error",
            Code::InvalidArgument => "invalid argument",
            Code::DeadlineExceeded => "deadline exceeded",
            Code::NotFound => "requested entity not found",
            Code::AlreadyExists => "entity already exists",
            Code::PermissionDenied => "permission denied",
            Code::ResourceExhausted => "resource exhausted",
            Code::FailedPrecondition => "system not in the required state",
            Code::Aborted => "operation aborted",
            Code::OutOfRange => "out of the valid range",
            Code::Unimplemented => "not implemented or not supported",
            Code::Internal => "internal error",
            Code::Unavailable => "service unavailable",
            Code::DataLoss => "unrecoverable data loss",
            Code::Unauthenticated => "missing or invalid credentials",
        }
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.description())
    }
}

impl From<i32> for Code {
    fn from(value: i32) -> Code {
        Code::from_i32(value)
    }
}

impl From<Code> for i32 {
    #[inline]
    fn from(code: Code) -> i32 {
        code as i32
    }
}
