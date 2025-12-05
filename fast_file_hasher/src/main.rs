use anyhow::Result;
use rayon::prelude::*;
use rusqlite::{params, Connection};
use std::fs::File;
use std::io::Read;
use walkdir::WalkDir;

fn hash_bytes(buf: &[u8]) -> u64 {
    gxhash::gxhash64(buf, 1234)
}

fn main() -> Result<()> {
    let folder = std::env::args().nth(1).expect("provide folder path");

    let conn = Connection::open("hashes.db")?;
    conn.execute(
        "CREATE TABLE IF NOT EXISTS files(
            path TEXT PRIMARY KEY,
            hash TEXT
        )",
        [],
    )?;

    let files: Vec<String> = WalkDir::new(&folder)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .map(|e| e.path().to_string_lossy().to_string())
        .collect();

    files.par_iter().for_each(|path| {
        if let Ok(mut f) = File::open(path) {
            let mut buf = Vec::new();
            if f.read_to_end(&mut buf).is_ok() {
                let h = hash_bytes(&buf);
                let hex = format!("{:016x}", h); // safe store as TEXT

                let conn = Connection::open("hashes.db").unwrap();
                let _ = conn.execute(
                    "INSERT OR IGNORE INTO files(path, hash) VALUES(?1,?2)",
                    params![path, hex],
                );

                println!("{}  {}", hex, path);
            }
        }
    });

    println!("Done");
    Ok(())
}
