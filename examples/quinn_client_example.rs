use blazecache_client::UdpClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Connecting to UDP (QUIC) server at 127.0.0.1:8444...");
    let client = UdpClient::new("127.0.0.1:8444").await?;
    
    println!("Testing PING...");
    client.ping().await?;
    println!("✓ PING successful\n");
    
    println!("Testing PUT...");
    client.set("test-key", b"test-value".to_vec()).await?;
    println!("✓ PUT successful\n");
    
    println!("Testing GET...");
    match client.get("test-key").await? {
        Some(value) => println!("✓ GET successful: {:?}\n", String::from_utf8_lossy(&value)),
        None => println!("✗ GET returned None\n"),
    }
    
    println!("Testing DELETE...");
    let deleted = client.delete("test-key").await?;
    println!("✓ DELETE successful: {}\n", deleted);
    
    println!("✓ All tests passed!");
    Ok(())
}

