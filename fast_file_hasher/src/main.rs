use anyhow::Result;
use rayon::ThreadPoolBuilder;
use rayon::prelude::*;
use rusqlite::{params, Connection};
use memmap2::MmapOptions;
use walkdir::WalkDir;
use crossbeam::channel::{unbounded, Sender, Receiver};
use std::fs::File;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use std::time::{Instant, Duration};

fn hash_file_parallel(path: &str) -> Option<(String, u64)> {
    let file = File::open(path).ok()?;
    let mmap = unsafe { MmapOptions::new().map(&file).ok()? };
    let size = mmap.len() as u64;

    if size == 0 {
        return Some(("0".to_string(), 0));
    }

    let chunk = 1024 * 1024 * 8;
    let total_chunks = (size as usize + chunk - 1) / chunk;

    let hashes: Vec<u64> = (0..total_chunks).into_par_iter().map(|i| {
        let start = i * chunk;
        let end = std::cmp::min(start + chunk, mmap.len());
        gxhash::gxhash64(&mmap[start..end], i as i64)
    }).collect();

    let mut combined: i64 = 1234;
    for h in hashes {
        combined = gxhash::gxhash64(&h.to_le_bytes(), combined) as i64;
    }

    Some((format!("{:016x}", combined as u64), size))
}

fn db_worker(rx: Receiver<(String, String)>) {
    let conn = Connection::open("hashes.db").unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY, hash TEXT)",
        [],
    ).unwrap();

    let tx = conn.unchecked_transaction().unwrap();
    while let Ok((p, h)) = rx.recv() {
        let _ = tx.execute(
            "INSERT OR IGNORE INTO files(path, hash) VALUES(?1,?2)",
            params![p, h],
        );
    }
    tx.commit().unwrap();
}

fn main() -> Result<()> {
    ThreadPoolBuilder::new()
        .num_threads(num_cpus::get() * 6)
        .stack_size(8 * 1024 * 1024)
        .build_global()
        .unwrap();

    let (tx_db, rx_db) = unbounded::<(String, String)>();

    let db_handle = std::thread::spawn(move || db_worker(rx_db));

    let folder = std::env::args().nth(1).expect("path required");

    let files: Vec<String> = WalkDir::new(folder)
        .into_iter().filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .map(|e| e.path().to_string_lossy().to_string())
        .collect();

    let processed_bytes = Arc::new(AtomicU64::new(0));
    let processed_files = Arc::new(AtomicU64::new(0));

    let b = processed_bytes.clone();
    let f = processed_files.clone();

    // reporting thread
    let stats_handle = std::thread::spawn(move || {
        let start = Instant::now();
        let mut last_bytes = 0;

        loop {
            std::thread::sleep(Duration::from_secs(1));

            let total_b = b.load(Ordering::Relaxed);
            let total_f = f.load(Ordering::Relaxed);

            let new_b = total_b - last_bytes;
            last_bytes = total_b;

            let mbps = new_b as f64 / 1024.0 / 1024.0;
            let elapsed = start.elapsed().as_secs();

            println!(
                "[{}s] {} files  {:.2} MB per second  total {:.2} MB",
                elapsed,
                total_f,
                mbps,
                total_b as f64 / 1024.0 / 1024.0
            );

            if std::thread::panicking() { break; }
        }
    });

    // hashing
    files.par_iter().for_each(|path| {
        if let Some((hash, size)) = hash_file_parallel(path) {
            processed_bytes.fetch_add(size, Ordering::Relaxed);
            processed_files.fetch_add(1, Ordering::Relaxed);
            let _ = tx_db.send((path.clone(), hash));
        }
    });

    drop(tx_db);                // end DB input channel
    db_handle.join().unwrap();  // wait for DB commit
    stats_handle.thread().unpark(); // stop stats
    println!("all committed");

    Ok(())
}
