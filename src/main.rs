use shared_memory::{ShmemConf, Shmem};
use serde::{Serialize, Deserialize};
use std::error::Error;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
     
const SHMEM_SIZE: usize = 4096;
const SHMEM_ID: &str = "proc_monitor_v1";
     
#[derive(Serialize, Deserialize, Debug, Clone)]
struct SystemSnapshot {
    timestamp: u64,
    total_processes: u32,
    active_threads: u32,
    memory_available: u64,
    cpu_load: f64,
}
     
impl SystemSnapshot {
    fn capture() -> Self {
        // Simulated metrics; real implementation would use sysinfo or similar
        SystemSnapshot {
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs(),
            total_processes: 142,
            active_threads: 876,
            memory_available: 4_294_967_296,
            cpu_load: 34.2,
        }
    }
}
     
fn run_producer() -> Result<(), Box<dyn Error>> {
    println!("Starting producer (press Ctrl+C to stop)...");
     
    let mut shmem = ShmemConf::new()
        .size(SHMEM_SIZE)
        .os_id(SHMEM_ID)
        .create()?;
     
    println!("Created shared memory segment: {}", SHMEM_ID);
     
    loop {
        let snapshot = SystemSnapshot::capture();
     
        // Serialize and write
        let encoded = bincode::serialize(&snapshot)?;
        let len = encoded.len();
     
        if len + 8 > SHMEM_SIZE {
            eprintln!("Error: Serialized data too large ({} bytes)", len);
            return Err("Serialized data too large".into());
        }
     
        unsafe {
            shmem.as_slice_mut()[0..8].copy_from_slice(&(len as u64).to_le_bytes());
            shmem.as_slice_mut()[8..8 + len].copy_from_slice(&encoded);
        }
     
        println!("Producer: Updated metrics (CPU: {:.1}%)", snapshot.cpu_load);
     
        std::thread::sleep(Duration::from_secs(2));
    }
     
    Ok(())
}
     
fn run_consumer() -> Result<(), Box<dyn Error>> {
    println!("Starting consumer...");
     
    let shmem = ShmemConf::new()
        .os_id(SHMEM_ID)
        .open()?;
     
    println!("Opened shared memory segment: {}", SHMEM_ID);
     
    let mut last_timestamp = 0u64;
     
    loop {
        // Read length prefix and deserialize
        let (len, snapshot) = unsafe {
            let len_bytes: [u8; 8] = shmem.as_slice()[0..8]
                .try_into()
                .map_err(|_| "Invalid length prefix")?;
            let len = u64::from_le_bytes(len_bytes) as usize;
     
            if len == 0 || len + 8 > SHMEM_SIZE {
                (0, None)
            } else {
                let snapshot: SystemSnapshot = bincode::deserialize(
                    &shmem.as_slice()[8..8 + len]
                )?;
                (len, Some(snapshot))
            }
        };
     
        if len == 0 {
            println!("Consumer: Waiting for valid data...");
            std::thread::sleep(Duration::from_millis(500));
            continue;
        }
     
        let snapshot = snapshot.unwrap();
     
        // Only print if data changed
        if snapshot.timestamp != last_timestamp {
            println!("\n=== System Snapshot ===");
            println!("Timestamp: {}", snapshot.timestamp);
            println!("Processes: {}", snapshot.total_processes);
            println!("Threads: {}", snapshot.active_threads);
            println!("Memory Available: {} MB", snapshot.memory_available / 1_048_576);
            println!("CPU Load: {:.1}%", snapshot.cpu_load);
     
            last_timestamp = snapshot.timestamp;
        }
     
        std::thread::sleep(Duration::from_millis(500));
    }
}
     
fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().collect();
     
    if args.len() < 2 {
        eprintln!("Usage: {} [producer|consumer]", args[0]);
        std::process::exit(1);
    }
     
    match args[1].as_str() {
        "producer" => run_producer(),
        "consumer" => run_consumer(),
        _ => {
            eprintln!("Invalid mode. Use 'producer' or 'consumer'");
            std::process::exit(1);
        }
    }
}
