//! The optional labels a pick gives its call attempt (gRFC A66).

use std::rc::Rc;

/// The name of gRFC A78's optional label for the locality an attempt went
/// to: [`Picked::with_locality`](super::Picked::with_locality) sets it.
pub const LOCALITY_LABEL: &str = "grpc.lb.locality";

/// An endpoint attribute: optional labels of the metrics of the endpoint's
/// subchannel (gRFC A94), such as gRFC A89's `grpc.lb.backend_service`,
/// which xDS sets to the endpoint's cluster. The subchannel takes
/// `grpc.lb.locality` from here too, or else from the endpoint's
/// [`Locality`](super::Locality). Endpoints at one address with different
/// labels get different subchannels.
///
/// ```
/// use grpc_compio::client::lb::{Attributes, EndpointLabels};
///
/// let labels = EndpointLabels::new().with_label("grpc.lb.backend_service", "cluster-a");
/// let attributes = Attributes::new().with(labels);
/// let labels = attributes.get::<EndpointLabels>().unwrap();
/// assert_eq!(labels.label("grpc.lb.backend_service"), Some("cluster-a"));
/// assert_eq!(labels.labels().count(), 1);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EndpointLabels(OptionalLabels);

impl EndpointLabels {
    /// No labels.
    pub fn new() -> Self {
        Self::default()
    }

    /// These labels with `key` = `value`; setting a key again replaces its
    /// value.
    pub fn with_label(mut self, key: &'static str, value: impl Into<Rc<str>>) -> Self {
        self.0.set(key, value.into());
        self
    }

    /// The value of `key`, if set.
    pub fn label(&self, key: &str) -> Option<&str> {
        self.0.get(key)
    }

    /// Each label, as `(key, value)`, in the order they were first set.
    pub fn labels(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.0.iter()
    }
}

/// The optional labels of one pick, in the order they were first set; a
/// key set again keeps its place and takes the new value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct OptionalLabels(Vec<(&'static str, Rc<str>)>);

impl OptionalLabels {
    /// Sets `key` to `value`.
    pub(crate) fn set(&mut self, key: &'static str, value: Rc<str>) {
        match self.0.iter_mut().find(|(k, _)| *k == key) {
            Some((_, v)) => *v = value,
            None => self.0.push((key, value)),
        }
    }

    /// The value of `key`, if set.
    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.as_ref())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Each label, as `(key, value)`.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.0.iter().map(|(k, v)| (*k, v.as_ref()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_set_again_keeps_its_place() {
        let mut labels = OptionalLabels::default();
        assert!(labels.is_empty());
        labels.set("a", Rc::from("1"));
        labels.set("b", Rc::from("2"));
        labels.set("a", Rc::from("3"));
        let all: Vec<(&str, &str)> = labels.iter().collect();
        assert_eq!(all, [("a", "3"), ("b", "2")]);
        assert_eq!(labels.get("b"), Some("2"));
        assert_eq!(labels.get("c"), None);
    }
}
