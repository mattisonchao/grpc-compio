use grpc_compio::metadata::MetadataMap;

use super::CallHeaders;

impl CallHeaders for MetadataMap {
    fn header(&self, name: &str) -> Option<String> {
        let mut out: Option<String> = None;
        for v in self.get_all(name).iter() {
            let s = v.to_str().ok()?;
            match &mut out {
                Some(o) => {
                    o.push(',');
                    o.push_str(s);
                }
                None => out = Some(s.to_owned()),
            }
        }
        out
    }
}

impl<F: Fn(&str) -> Option<String>> CallHeaders for F {
    fn header(&self, name: &str) -> Option<String> {
        self(name)
    }
}

/// The headers routing may look at: binary headers and gRPC's own
/// (`grpc-*`) count as absent, and `content-type` is always
/// `application/grpc` (gRFC A28).
pub(super) fn visible_header(headers: &dyn CallHeaders, name: &str) -> Option<String> {
    if name.ends_with("-bin") || name.starts_with("grpc-") {
        return None;
    }
    if name == "content-type" {
        return Some("application/grpc".to_owned());
    }
    headers.header(name)
}
