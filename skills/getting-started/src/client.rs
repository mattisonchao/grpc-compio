//! The helloworld client: calls `SayHello` on the server at `[::1]:50051`.
//!
//! ```text
//! cargo run -p skill-getting-started --bin helloworld-client
//! ```

use grpc_compio::Request;

use hello_world::HelloRequest;
use hello_world::greeter_client::GreeterClient;

#[allow(missing_docs)]
pub mod hello_world {
    grpc_compio::include_proto!("helloworld");
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = GreeterClient::connect("http://[::1]:50051").await?;
    let request = Request::new(HelloRequest {
        name: "grpc-compio".into(),
    });
    let response = client.say_hello(request).await?;
    println!("RESPONSE={response:?}");
    Ok(())
}
