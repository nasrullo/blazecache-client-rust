# BlazeCache Rust Client

High-performance Rust client library for BlazeCache distributed cache.

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
blazecache-client = "0.1.0"
```

## Features

- **Multiple Transports**: TCP, TLS TCP, and QUIC (UDP) support
- **Connection Pooling**: Efficient connection reuse
- **Server Selection**: Consistent hashing and round-robin strategies
- **High Performance**: Optimized binary protocol
- **Async/Await**: Built on Tokio for maximum performance

## Quick Start

```rust
use blazecache_client::{TcpClient, SelectionStrategy};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create client with consistent hashing
    let client = TcpClient::with_strategy(
        vec!["127.0.0.1:6784".to_string()],
        SelectionStrategy::ConsistentHashing
    );
    
    // Set a value
    client.set("key", b"value".to_vec(), 3600).await?;
    
    // Get a value
    let value = client.get("key").await?;
    println!("Got: {:?}", value);
    
    Ok(())
}
```

## Transport Options

### TCP Client
```rust
use blazecache_client::TcpClient;

let client = TcpClient::new(vec!["127.0.0.1:6784".to_string()]);
```

### TLS TCP Client
```rust
use blazecache_client::TcpClient;

let client = TcpClient::new(vec!["127.0.0.1:8443".to_string()]);
// TLS configuration handled automatically
```

### QUIC (UDP) Client
```rust
use blazecache_client::UdpClient;

let client = UdpClient::new("127.0.0.1:8444").await?;
```

## Server Selection Strategies

### Round Robin
```rust
let client = TcpClient::with_strategy(
    servers,
    SelectionStrategy::RoundRobin
);
```

### Consistent Hashing
```rust
let client = TcpClient::with_strategy(
    servers,
    SelectionStrategy::ConsistentHashing
);
```

## License

MIT
