/// Extra attributes for the generated modules, client and server types,
/// and service traits.
///
/// Each attribute comes with a pattern saying which items get it. A
/// pattern is a dotted name compared with the item's name segment by
/// segment:
///
/// - `.` matches every item;
/// - a pattern starting with `.`, like `.acme.billing`, matches names that
///   start with those segments;
/// - any other pattern, like `billing.Invoices` or `Invoices`, matches
///   names that end with those segments.
///
/// Modules are matched by package, types by full service name
/// (`package.Service`), and traits by the service's Rust name.
#[derive(Debug, Default, Clone)]
pub struct Attributes {
    module: Vec<(String, String)>,
    structure: Vec<(String, String)>,
    trait_attributes: Vec<(String, String)>,
}

impl Attributes {
    /// Adds `attr` to the client or server modules whose package matches
    /// `pattern`.
    ///
    /// ```
    /// let mut attributes = grpc_compio_build::Attributes::default();
    /// attributes.push_mod("acme.billing", r#"#[cfg(feature = "billing")]"#);
    /// ```
    pub fn push_mod(&mut self, pattern: impl Into<String>, attr: impl Into<String>) {
        self.module.push((pattern.into(), attr.into()));
    }

    /// Adds `attr` to the client or server types of the services matching
    /// `pattern`.
    ///
    /// ```
    /// let mut attributes = grpc_compio_build::Attributes::default();
    /// attributes.push_struct("billing.Invoices", "#[doc(hidden)]");
    /// ```
    pub fn push_struct(&mut self, pattern: impl Into<String>, attr: impl Into<String>) {
        self.structure.push((pattern.into(), attr.into()));
    }

    /// Adds `attr` to the service traits matching `pattern`.
    ///
    /// ```
    /// let mut attributes = grpc_compio_build::Attributes::default();
    /// attributes.push_trait("Invoices", "#[cfg_attr(test, mockall::automock)]");
    /// ```
    pub fn push_trait(&mut self, pattern: impl Into<String>, attr: impl Into<String>) {
        self.trait_attributes.push((pattern.into(), attr.into()));
    }

    pub(crate) fn for_mod(&self, package: &str) -> Vec<syn::Attribute> {
        matching(&self.module, package)
    }

    pub(crate) fn for_struct(&self, service: &str) -> Vec<syn::Attribute> {
        matching(&self.structure, service)
    }

    pub(crate) fn for_trait(&self, name: &str) -> Vec<syn::Attribute> {
        matching(&self.trait_attributes, name)
    }
}

/// The parsed attributes of every `(pattern, attribute)` pair whose
/// pattern matches `name`.
pub(super) fn matching(pairs: &[(String, String)], name: &str) -> Vec<syn::Attribute> {
    pairs
        .iter()
        .filter(|(pattern, _)| pattern_matches(pattern, name))
        .flat_map(|(_, source)| parse_attributes(source))
        .collect()
}

/// Parses attribute source such as `#[derive(Eq)] #[doc(hidden)]`.
fn parse_attributes(source: &str) -> Vec<syn::Attribute> {
    // syn parses attributes only as part of an item, so give them one.
    let item: syn::ItemStruct = syn::parse_str(&format!("{source}\nstruct Carrier;"))
        .unwrap_or_else(|e| panic!("`{source}` is not a list of attributes: {e}"));
    item.attrs
}

/// Whether `pattern` selects `name`; see [`Attributes`] for the rules.
pub(super) fn pattern_matches(pattern: &str, name: &str) -> bool {
    if pattern.is_empty() {
        return false;
    }
    if pattern == "." || pattern == name {
        return true;
    }
    let wanted: Vec<&str> = pattern.split('.').collect();
    let have: Vec<&str> = name.split('.').collect();
    if pattern.starts_with('.') {
        have.starts_with(&wanted)
    } else {
        have.ends_with(&wanted)
    }
}
