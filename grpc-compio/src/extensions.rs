/// Names the RPC a request is for.
///
/// Generated clients store one in the request's extensions before the call is
/// sent, so interceptors and other middleware can tell which method is being
/// invoked without parsing the `:path`.
#[derive(Debug, Clone)]
pub struct GrpcMethod<'a> {
    service: &'a str,
    method: &'a str,
}

impl<'a> GrpcMethod<'a> {
    /// Builds the extension; called from generated code.
    #[doc(hidden)]
    pub fn new(service: &'a str, method: &'a str) -> Self {
        GrpcMethod { service, method }
    }

    /// The fully qualified service name, such as `helloworld.Greeter`.
    pub fn service(&self) -> &str {
        self.service
    }

    /// The method name within the service, such as `SayHello`.
    pub fn method(&self) -> &str {
        self.method
    }
}
