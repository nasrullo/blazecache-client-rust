use blazecache::transports::{UdpClient, ProtocolClient};
use blazecache::serializers::BinarySerializer;
use std::time::Instant;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Semaphore;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let server_addr_str = std::env::var("SERVER_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:6793".to_string());
    let servers: Vec<String> = server_addr_str.split(',').map(|s| s.trim().to_string()).collect();
    let first_server = servers.first().unwrap();
    
    let num_ops: usize = std::env::var("NUM_OPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let num_workers: usize = std::env::var("NUM_WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let value_size: usize = std::env::var("VALUE_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_048_576); // 1 MB default
    let max_value_size: usize = std::env::var("MAX_VALUE_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(104_857_600); // 100 MB max

    println!("=== Rust UDP Load Test (Large Values) ===");
    println!("Servers: {:?}", servers);
    println!("Operations: {} ({} per worker)", num_ops, num_ops / num_workers);
    println!("Workers: {}", num_workers);
    println!("Value size: {} bytes ({} MB)", value_size, value_size / 1_048_576);
    println!("Max value size: {} bytes ({} MB)", max_value_size, max_value_size / 1_048_576);
    println!();

    // Verify connection
    let mut test_client: UdpClient<BinarySerializer> = ProtocolClient::connect(first_server).await?;
    match tokio::time::timeout(std::time::Duration::from_secs(5), test_client.ping()).await {
        Ok(Ok(_)) => println!("✓ Server connection verified\n"),
        Ok(Err(e)) => {
            eprintln!("✗ Server connection failed: {}", e);
            return Err(e);
        }
        Err(_) => {
            eprintln!("✗ Server connection timed out");
            return Err("Connection timeout".into());
        }
    }

    let start = Instant::now();
    let success_count = AtomicU64::new(0);
    let error_count = AtomicU64::new(0);
    let semaphore = Arc::new(Semaphore::new(num_workers));
    let mut handles = Vec::new();

    let ops_per_worker = num_ops / num_workers;
    let remainder = num_ops % num_workers;

    for worker_id in 0..num_workers {
        let ops = if worker_id < remainder {
            ops_per_worker + 1
        } else {
            ops_per_worker
        };

        let server = servers[worker_id % servers.len()].clone();
        let sem = semaphore.clone();
        let success = success_count.clone();
        let errors = error_count.clone();
        let base_value_size = value_size;
        let max_size = max_value_size;

        let handle = tokio::spawn(async move {
            let permit = sem.acquire().await.unwrap();
            let mut client = match ProtocolClient::connect(&server).await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("Worker {}: Failed to connect: {}", worker_id, e);
                    errors.fetch_add(ops as u64, Ordering::Relaxed);
                    return;
                }
            };

            for i in 0..ops {
                // Vary value size up to max_value_size
                let current_value_size = if max_size > base_value_size {
                    base_value_size + ((i * (max_size - base_value_size)) / ops.max(1))
                } else {
                    base_value_size
                };

                let key = format!("rust-key-{}-{}", worker_id, i);
                let value = vec![(worker_id % 256) as u8; current_value_size];

                // PUT
                match client.put(&key, &value, 0).await {
                    Ok(_) => {
                        // GET
                        match client.get(&key).await {
                            Ok(retrieved) => {
                                if retrieved.len() == current_value_size {
                                    success.fetch_add(1, Ordering::Relaxed);
                                } else {
                                    errors.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Err(_) => {
                                errors.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }

            drop(permit);
        });

        handles.push(handle);
    }

    for handle in handles {
        let _ = handle.await;
    }

    let duration = start.elapsed();
    let total_success = success_count.load(Ordering::Relaxed);
    let total_errors = error_count.load(Ordering::Relaxed);
    let total_ops = total_success + total_errors;
    let rps = total_success as f64 / duration.as_secs_f64();

    println!("\n=== Results ===");
    println!("Duration: {:?}", duration);
    println!("Total operations: {}", total_ops);
    println!("Successful: {} ({:.2}%)", total_success, 
             100.0 * total_success as f64 / total_ops as f64);
    println!("Errors: {} ({:.2}%)", total_errors,
             100.0 * total_errors as f64 / total_ops as f64);
    println!("Throughput: {:.2} ops/sec", rps);

    Ok(())
}

use std::sync::Arc;


