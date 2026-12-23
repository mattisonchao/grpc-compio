//! Reading service config JSON field by field, collecting every error with
//! the path of the field it is about, as gRPC C++ reports them.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use serde_json::{Map, Value};

use super::duration;

/// Why a service config was rejected.
///
/// Its `Display` form is the one gRPC C++ uses:
/// `errors validating service config: [field:timeout error:...]`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ServiceConfigError {
    /// The text is not JSON.
    #[error("JSON parsing failed: {0}")]
    Json(String),
    /// These fields are invalid.
    #[error("errors validating service config: [{0}]")]
    Fields(FieldErrors),
}

impl ServiceConfigError {
    pub(crate) fn json(err: serde_json::Error) -> Self {
        ServiceConfigError::Json(err.to_string())
    }

    /// The invalid fields and what is wrong with each, sorted by field
    /// path (such as `methodConfig[0].retryPolicy.maxAttempts`). Empty when
    /// the text was not JSON at all.
    pub fn field_errors(&self) -> impl Iterator<Item = (&str, &str)> {
        let fields = match self {
            ServiceConfigError::Json(_) => None,
            ServiceConfigError::Fields(fields) => Some(fields),
        };
        fields.into_iter().flat_map(FieldErrors::iter)
    }
}

/// The invalid fields found while reading a config, each with the path of
/// the field it is about (such as `loadBalancingConfig[0].my_policy.size`).
/// A [`PolicyBuilder`](crate::client::__internal::PolicyBuilder) adds one per
/// invalid field of its config.
///
/// Its `Display` form lists them as gRPC C++ does:
/// `field:a error:..; field:b errors:[..; ..]`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FieldErrors(BTreeMap<String, Vec<String>>);

/// The name the readers in this module use.
pub(crate) type Errors = FieldErrors;

impl FieldErrors {
    /// The path of field `key` of the object at `path`.
    pub fn field(path: &str, key: &str) -> String {
        field(path, key)
    }

    /// Records that the field at `field` is invalid.
    pub fn add(&mut self, field: &str, error: impl Into<String>) {
        self.0
            .entry(field.to_owned())
            .or_default()
            .push(error.into());
    }

    /// Whether no field is invalid.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Each invalid field with one thing wrong with it, sorted by path.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .flat_map(|(field, errors)| errors.iter().map(|e| (field.as_str(), e.as_str())))
    }

    pub(crate) fn into_result<T>(self, value: T) -> Result<T, ServiceConfigError> {
        if self.0.is_empty() {
            Ok(value)
        } else {
            Err(ServiceConfigError::Fields(self))
        }
    }
}

impl fmt::Display for FieldErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, (field, errors)) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            match errors.as_slice() {
                [one] => write!(f, "field:{field} error:{one}")?,
                many => write!(f, "field:{field} errors:[{}]", many.join("; "))?,
            }
        }
        Ok(())
    }
}

/// `path.key`, or `key` at the top level.
pub(crate) fn field(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

/// The value of `key`, with `null` read as absent (as proto3 JSON does).
pub(crate) fn get<'v>(object: &'v Map<String, Value>, key: &str) -> Option<&'v Value> {
    object.get(key).filter(|v| !v.is_null())
}

/// The value of `key`, or an error if it is absent.
pub(crate) fn required<'v>(
    object: &'v Map<String, Value>,
    key: &str,
    path: &str,
    errors: &mut Errors,
) -> Option<&'v Value> {
    let value = get(object, key);
    if value.is_none() {
        errors.add(&field(path, key), "field not present");
    }
    value
}

pub(crate) fn object<'v>(
    value: &'v Value,
    path: &str,
    errors: &mut Errors,
) -> Option<&'v Map<String, Value>> {
    let object = value.as_object();
    if object.is_none() {
        errors.add(path, "is not an object");
    }
    object
}

pub(crate) fn array<'v>(value: &'v Value, path: &str, errors: &mut Errors) -> Option<&'v [Value]> {
    let array = value.as_array().map(Vec::as_slice);
    if array.is_none() {
        errors.add(path, "is not an array");
    }
    array
}

pub(crate) fn string<'v>(value: &'v Value, path: &str, errors: &mut Errors) -> Option<&'v str> {
    let string = value.as_str();
    if string.is_none() {
        errors.add(path, "is not a string");
    }
    string
}

pub(crate) fn boolean(value: &Value, path: &str, errors: &mut Errors) -> Option<bool> {
    let boolean = value.as_bool();
    if boolean.is_none() {
        errors.add(path, "is not a boolean");
    }
    boolean
}

/// A number, or a string holding one (proto3 JSON allows both).
pub(crate) fn number(value: &Value, path: &str, errors: &mut Errors) -> Option<f64> {
    let parsed = match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => {
            errors.add(path, "is not a number");
            return None;
        }
    };
    let parsed = parsed.filter(|n| n.is_finite());
    if parsed.is_none() {
        errors.add(path, "failed to parse number");
    }
    parsed
}

/// An integer, as a number or a string.
pub(crate) fn integer(value: &Value, path: &str, errors: &mut Errors) -> Option<i64> {
    let parsed = match value {
        Value::Number(n) => n.as_i64().or_else(|| {
            n.as_f64()
                .filter(|f| f.fract() == 0.0 && f.abs() < 2f64.powi(63))
                .map(|f| f as i64)
        }),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => {
            errors.add(path, "is not a number");
            return None;
        }
    };
    if parsed.is_none() {
        errors.add(path, "failed to parse number");
    }
    parsed
}

/// A non-negative integer, as a number or a string.
pub(crate) fn unsigned(value: &Value, path: &str, errors: &mut Errors) -> Option<u64> {
    let parsed = match value {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => {
            errors.add(path, "is not a number");
            return None;
        }
    };
    if parsed.is_none() {
        errors.add(path, "failed to parse non-negative number");
    }
    parsed
}

/// A non-negative proto3 JSON duration.
pub(crate) fn duration(value: &Value, path: &str, errors: &mut Errors) -> Option<Duration> {
    let text = string(value, path, errors)?;
    match duration::parse(text) {
        Ok(d) if d.negative && !d.magnitude.is_zero() => {
            errors.add(path, "must not be negative");
            None
        }
        Ok(d) => Some(d.magnitude),
        Err(e) => {
            errors.add(path, e);
            None
        }
    }
}
