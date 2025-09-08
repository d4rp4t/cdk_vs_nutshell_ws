use anyhow::Result;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use std::time::{Duration, Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use url::Url;

#[derive(Parser)]
#[command(name = "ws_benchmark")]
#[command(about = "A WebSocket benchmark tool")]
struct Args {
    /// Number of connection attempts per endpoint
    #[arg(short, long, default_value = "10")]
    iterations: usize,
    
    /// Timeout for each connection attempt in seconds
    #[arg(short, long, default_value = "10")]
    timeout: u64,
    
    /// Show detailed timing for each iteration
    #[arg(short, long)]
    verbose: bool,
}

#[derive(Debug, Clone)]
struct BenchmarkResult {
    endpoint: String,
    connect_time: Duration,
    close_time: Duration,
    total_time: Duration,
    success: bool,
    error: Option<String>,
}

#[derive(Debug)]
struct EndpointStats {
    endpoint: String,
    successful_connections: usize,
    failed_connections: usize,
    avg_connect_time: Duration,
    avg_close_time: Duration,
    avg_total_time: Duration,
    min_connect_time: Duration,
    max_connect_time: Duration,
    min_close_time: Duration,
    max_close_time: Duration,
}

async fn benchmark_endpoint(endpoint: &str, timeout: Duration) -> Result<BenchmarkResult> {
    let start_time = Instant::now();
    
    // Parse the URL
    let url = Url::parse(endpoint)?;
    
    // Connect to WebSocket
    let connect_start = Instant::now();
    let connection_result = tokio::time::timeout(timeout, connect_async(&url)).await;
    
    let (ws_stream, _) = match connection_result {
        Ok(Ok(result)) => result,
        Ok(Err(e)) => {
            return Ok(BenchmarkResult {
                endpoint: endpoint.to_string(),
                connect_time: Duration::ZERO,
                close_time: Duration::ZERO,
                total_time: start_time.elapsed(),
                success: false,
                error: Some(format!("Connection failed: {}", e)),
            });
        }
        Err(_) => {
            return Ok(BenchmarkResult {
                endpoint: endpoint.to_string(),
                connect_time: Duration::ZERO,
                close_time: Duration::ZERO,
                total_time: start_time.elapsed(),
                success: false,
                error: Some("Connection timeout".to_string()),
            });
        }
    };
    
    let connect_time = connect_start.elapsed();
    
    // Split the stream
    let (mut write, mut read) = ws_stream.split();
    
    // Close the connection
    let close_start = Instant::now();
    
    // Send close frame
    let close_result = write.close().await;
    if let Err(e) = close_result {
        return Ok(BenchmarkResult {
            endpoint: endpoint.to_string(),
            connect_time,
            close_time: Duration::ZERO,
            total_time: start_time.elapsed(),
            success: false,
            error: Some(format!("Close failed: {}", e)),
        });
    }
    
    // Wait for close confirmation or timeout
    let mut close_confirmed = false;
    while let Ok(Some(msg_result)) = tokio::time::timeout(Duration::from_secs(5), read.next()).await {
        match msg_result {
            Ok(Message::Close(_)) => {
                close_confirmed = true;
                break;
            }
            Ok(_) => continue,
            Err(_) => break,
        }
    }
    
    let close_time = close_start.elapsed();
    let total_time = start_time.elapsed();
    
    Ok(BenchmarkResult {
        endpoint: endpoint.to_string(),
        connect_time,
        close_time,
        total_time,
        success: true,
        error: None,
    })
}

fn calculate_stats(results: &[BenchmarkResult]) -> Option<EndpointStats> {
    if results.is_empty() {
        return None;
    }
    
    let endpoint = results[0].endpoint.clone();
    let successful: Vec<_> = results.iter().filter(|r| r.success).collect();
    let failed_count = results.len() - successful.len();
    
    if successful.is_empty() {
        return Some(EndpointStats {
            endpoint,
            successful_connections: 0,
            failed_connections: failed_count,
            avg_connect_time: Duration::ZERO,
            avg_close_time: Duration::ZERO,
            avg_total_time: Duration::ZERO,
            min_connect_time: Duration::ZERO,
            max_connect_time: Duration::ZERO,
            min_close_time: Duration::ZERO,
            max_close_time: Duration::ZERO,
        });
    }
    
    let connect_times: Vec<_> = successful.iter().map(|r| r.connect_time).collect();
    let close_times: Vec<_> = successful.iter().map(|r| r.close_time).collect();
    let total_times: Vec<_> = successful.iter().map(|r| r.total_time).collect();
    
    let avg_connect = Duration::from_nanos(
        connect_times.iter().map(|d| d.as_nanos() as u64).sum::<u64>() / successful.len() as u64
    );
    let avg_close = Duration::from_nanos(
        close_times.iter().map(|d| d.as_nanos() as u64).sum::<u64>() / successful.len() as u64
    );
    let avg_total = Duration::from_nanos(
        total_times.iter().map(|d| d.as_nanos() as u64).sum::<u64>() / successful.len() as u64
    );
    
    Some(EndpointStats {
        endpoint,
        successful_connections: successful.len(),
        failed_connections: failed_count,
        avg_connect_time: avg_connect,
        avg_close_time: avg_close,
        avg_total_time: avg_total,
        min_connect_time: *connect_times.iter().min().unwrap(),
        max_connect_time: *connect_times.iter().max().unwrap(),
        min_close_time: *close_times.iter().min().unwrap(),
        max_close_time: *close_times.iter().max().unwrap(),
    })
}

fn print_stats(stats: &EndpointStats) {
    println!("\n📊 Results for: {}", stats.endpoint);
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    
    println!("🔗 Connections: {} successful, {} failed", 
             stats.successful_connections, stats.failed_connections);
    
    if stats.successful_connections > 0 {
        println!("\n⏱️  Connection Times:");
        println!("   Average: {:>8.2}ms", stats.avg_connect_time.as_secs_f64() * 1000.0);
        println!("   Range:   {:>8.2}ms - {:.2}ms", 
                 stats.min_connect_time.as_secs_f64() * 1000.0,
                 stats.max_connect_time.as_secs_f64() * 1000.0);
        
        println!("\n🔚 Close Times:");
        println!("   Average: {:>8.2}ms", stats.avg_close_time.as_secs_f64() * 1000.0);
        println!("   Range:   {:>8.2}ms - {:.2}ms", 
                 stats.min_close_time.as_secs_f64() * 1000.0,
                 stats.max_close_time.as_secs_f64() * 1000.0);
        
        println!("\n🕒 Total Round-trip:");
        println!("   Average: {:>8.2}ms", stats.avg_total_time.as_secs_f64() * 1000.0);
    }
}

fn print_comparison(stats1: &EndpointStats, stats2: &EndpointStats) {
    println!("\n🏆 COMPARISON");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    
    if stats1.successful_connections > 0 && stats2.successful_connections > 0 {
        // Connection time comparison
        let faster_connect = if stats1.avg_connect_time < stats2.avg_connect_time {
            (&stats1.endpoint, stats1.avg_connect_time, stats2.avg_connect_time)
        } else {
            (&stats2.endpoint, stats2.avg_connect_time, stats1.avg_connect_time)
        };
        
        let connect_diff = faster_connect.2.as_secs_f64() - faster_connect.1.as_secs_f64();
        let connect_percent = (connect_diff / faster_connect.2.as_secs_f64()) * 100.0;
        
        println!("🚀 Faster Connection: {} ({:.2}ms faster, {:.1}% improvement)",
                 faster_connect.0, connect_diff * 1000.0, connect_percent);
        
        // Close time comparison
        let faster_close = if stats1.avg_close_time < stats2.avg_close_time {
            (&stats1.endpoint, stats1.avg_close_time, stats2.avg_close_time)
        } else {
            (&stats2.endpoint, stats2.avg_close_time, stats1.avg_close_time)
        };
        
        let close_diff = faster_close.2.as_secs_f64() - faster_close.1.as_secs_f64();
        let close_percent = (close_diff / faster_close.2.as_secs_f64()) * 100.0;
        
        println!("🏁 Faster Close: {} ({:.2}ms faster, {:.1}% improvement)",
                 faster_close.0, close_diff * 1000.0, close_percent);
        
        // Total time comparison
        let faster_total = if stats1.avg_total_time < stats2.avg_total_time {
            (&stats1.endpoint, stats1.avg_total_time, stats2.avg_total_time)
        } else {
            (&stats2.endpoint, stats2.avg_total_time, stats1.avg_total_time)
        };
        
        let total_diff = faster_total.2.as_secs_f64() - faster_total.1.as_secs_f64();
        let total_percent = (total_diff / faster_total.2.as_secs_f64()) * 100.0;
        
        println!("⚡ Faster Overall: {} ({:.2}ms faster, {:.1}% improvement)",
                 faster_total.0, total_diff * 1000.0, total_percent);
    }
    
    // Reliability comparison
    let reliability1 = stats1.successful_connections as f64 / (stats1.successful_connections + stats1.failed_connections) as f64 * 100.0;
    let reliability2 = stats2.successful_connections as f64 / (stats2.successful_connections + stats2.failed_connections) as f64 * 100.0;
    
    println!("\n📈 Reliability:");
    println!("   {}: {:.1}%", stats1.endpoint, reliability1);
    println!("   {}: {:.1}%", stats2.endpoint, reliability2);
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    
    let endpoints = [
        "wss://fake.thesimplekid.dev/v1/ws",
        "wss://testnut.cashu.space/v1/ws"
    ];
    
    let timeout = Duration::from_secs(args.timeout);
    
    println!("🔌 WebSocket Benchmark Tool");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("📋 Configuration:");
    println!("   Iterations: {}", args.iterations);
    println!("   Timeout: {}s", args.timeout);
    println!("   Endpoints: {}", endpoints.len());
    
    for endpoint in &endpoints {
        println!("   • {}", endpoint);
    }
    
    let mut all_stats = Vec::new();
    
    for endpoint in &endpoints {
        println!("\n🔄 Testing endpoint: {}", endpoint);
        let mut results = Vec::new();
        
        for i in 1..=args.iterations {
            print!("   Attempt {}/{} ", i, args.iterations);
            
            let result = benchmark_endpoint(endpoint, timeout).await?;
            
            if result.success {
                print!("✅ {:.2}ms", result.total_time.as_secs_f64() * 1000.0);
                if args.verbose {
                    print!(" (connect: {:.2}ms, close: {:.2}ms)", 
                           result.connect_time.as_secs_f64() * 1000.0,
                           result.close_time.as_secs_f64() * 1000.0);
                }
            } else {
                print!("❌ {}", result.error.as_ref().unwrap_or(&"Unknown error".to_string()));
            }
            println!();
            
            results.push(result);
            
            // Small delay between requests to be nice to the servers
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        
        if let Some(stats) = calculate_stats(&results) {
            print_stats(&stats);
            all_stats.push(stats);
        }
    }
    
    if all_stats.len() == 2 {
        print_comparison(&all_stats[0], &all_stats[1]);
    }
    
    println!("\n✨ Benchmark complete!");
    
    Ok(())
}
