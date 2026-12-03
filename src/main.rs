use std::io::Write;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;

use dropship::benchmark::{format_benchmark_report, run_benchmarks};
use dropship::cli::{Cli, Command};
use dropship::transfer::chunk::{build_file_info, DEFAULT_CHUNK_SIZE};
use dropship::transfer::manifest::default_state_dir;
use dropship::transfer::progress::{
    format_bytes, format_progress_summary, format_speed, ProgressSnapshot, TransferEvent,
};
use dropship::{TransferConfig, TransferManager};

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let default_level = if cli.verbose { "info" } else { "warn" };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_level));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let state_dir = cli.state_dir.unwrap_or_else(default_state_dir);

    match cli.command {
        Command::Listen {
            port,
            output_dir,
            workers,
            overwrite,
            no_discovery,
            share,
        } => {
            let config = TransferConfig {
                state_dir,
                output_dir: output_dir.clone(),
                workers,
                discovery_port: cli.discovery_port,
                enable_discovery: !no_discovery,
                overwrite,
                ..Default::default()
            };
            let manager = TransferManager::new(config, cli.name.as_deref()).await?;

            let listener = TcpListener::bind(("0.0.0.0", port)).await?;
            let bound_port = listener.local_addr()?.port();
            println!(
                "DropShip listening on 0.0.0.0:{bound_port} (peer: {}, ID: {})",
                manager.identity().peer_name,
                manager.identity().peer_id
            );
            println!("Saving incoming files to {}", output_dir.display());
            for path in &share {
                let info = build_file_info(path, DEFAULT_CHUNK_SIZE).await?;
                println!("Sharing {} -> transfer-id: {}", info.filename, info.transfer_id);
            }

            let mut rx = manager.subscribe();
            let printer = tokio::spawn(async move {
                while let Ok(ev) = rx.recv().await {
                    match ev {
                        TransferEvent::TransferStarted {
                            filename,
                            file_size,
                            transfer_id,
                            ..
                        } => {
                            println!(
                                "\nReceiving {filename} ({}, id={transfer_id})",
                                format_bytes(file_size)
                            );
                        }
                        TransferEvent::TransferResumed {
                            existing_chunks,
                            total_chunks,
                            transfer_id,
                        } => {
                            println!(
                                "\nResuming transfer {transfer_id} ({existing_chunks}/{total_chunks} chunks already verified)"
                            );
                        }
                        TransferEvent::TransferCompleted {
                            output_path,
                            elapsed_secs,
                            avg_speed_bytes_per_sec,
                            ..
                        } => {
                            if let Some(p) = output_path {
                                println!(
                                    "Completed -> {} in {:.2}s ({})",
                                    p.display(),
                                    elapsed_secs,
                                    format_speed(avg_speed_bytes_per_sec)
                                );
                            }
                        }
                        TransferEvent::TransferFailed { transfer_id, error } => {
                            eprintln!("Transfer {transfer_id} failed: {error}");
                        }
                        _ => {}
                    }
                }
            });

            let (tx_shut, rx_shut) = watch::channel(false);
            let ctrl_c = tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx_shut.send(true);
            });

            manager.listen_on(listener, share, rx_shut).await?;
            ctrl_c.abort();
            printer.abort();
        }

        Command::Send {
            path,
            peer,
            workers,
            chunk_size,
        } => {
            let config = TransferConfig {
                state_dir,
                chunk_size,
                workers,
                discovery_port: cli.discovery_port,
                ..Default::default()
            };
            let manager = TransferManager::new(config, cli.name.as_deref()).await?;
            let mut rx = manager.subscribe();

            let progress_task = tokio::spawn(async move {
                let mut last_draw = Instant::now() - Duration::from_secs(1);
                while let Ok(ev) = rx.recv().await {
                    match ev {
                        TransferEvent::TransferResumed {
                            existing_chunks,
                            total_chunks,
                            ..
                        } => {
                            println!(
                                "Resuming from {existing_chunks}/{total_chunks} chunks already on peer"
                            );
                        }
                        TransferEvent::TransferProgress {
                            transfer_id,
                            filename,
                            bytes_transferred,
                            total_bytes,
                            speed_bytes_per_sec,
                            eta_seconds,
                            completed_chunks,
                            total_chunks,
                            active_peers,
                        } => {
                            if last_draw.elapsed() >= Duration::from_millis(100)
                                || completed_chunks == total_chunks
                            {
                                last_draw = Instant::now();
                                let snap = ProgressSnapshot {
                                    transfer_id,
                                    filename,
                                    bytes_transferred,
                                    total_bytes,
                                    completed_chunks,
                                    total_chunks,
                                    speed_bytes_per_sec,
                                    eta_seconds,
                                    active_peers,
                                    percent: if total_bytes == 0 {
                                        100.0
                                    } else {
                                        (bytes_transferred as f64 / total_bytes as f64) * 100.0
                                    },
                                };
                                print!("\r{}", format_progress_summary("Sending", &snap));
                                println!();
                                let _ = std::io::stdout().flush();
                            }
                        }
                        _ => {}
                    }
                }
            });

            let summary = manager.send(&path, &peer).await?;
            progress_task.abort();
            println!(
                "Sent {} ({}, {} chunks, id={}) in {:.2}s ({})",
                summary.filename,
                format_bytes(summary.file_size),
                summary.total_chunks,
                summary.transfer_id,
                summary.elapsed_secs,
                format_speed(summary.avg_speed_bytes_per_sec)
            );
        }

        Command::Receive {
            transfer_id,
            peers,
            output_dir,
            workers,
            overwrite,
        } => {
            let config = TransferConfig {
                state_dir,
                output_dir,
                workers,
                discovery_port: cli.discovery_port,
                overwrite,
                ..Default::default()
            };
            let manager = TransferManager::new(config, cli.name.as_deref()).await?;
            let mut rx = manager.subscribe();

            let progress_task = tokio::spawn(async move {
                let mut last_draw = Instant::now() - Duration::from_secs(1);
                while let Ok(ev) = rx.recv().await {
                    if let TransferEvent::TransferProgress {
                        transfer_id,
                        filename,
                        bytes_transferred,
                        total_bytes,
                        speed_bytes_per_sec,
                        eta_seconds,
                        completed_chunks,
                        total_chunks,
                        active_peers,
                    } = ev
                    {
                        if last_draw.elapsed() >= Duration::from_millis(100)
                            || completed_chunks == total_chunks
                        {
                            last_draw = Instant::now();
                            let snap = ProgressSnapshot {
                                transfer_id,
                                filename,
                                bytes_transferred,
                                total_bytes,
                                completed_chunks,
                                total_chunks,
                                speed_bytes_per_sec,
                                eta_seconds,
                                active_peers,
                                percent: if total_bytes == 0 {
                                    100.0
                                } else {
                                    (bytes_transferred as f64 / total_bytes as f64) * 100.0
                                },
                            };
                            println!("\n{}", format_progress_summary("Receiving", &snap));
                        }
                    }
                }
            });

            let summary = manager.receive(&transfer_id, &peers).await?;
            progress_task.abort();
            println!(
                "Received {} -> {} ({}) in {:.2}s ({})",
                summary.filename,
                summary.output_path.display(),
                format_bytes(summary.file_size),
                summary.elapsed_secs,
                format_speed(summary.avg_speed_bytes_per_sec)
            );
        }

        Command::Discover { timeout } => {
            let config = TransferConfig {
                state_dir,
                discovery_port: cli.discovery_port,
                ..Default::default()
            };
            let manager = TransferManager::new(config, cli.name.as_deref()).await?;
            let peers = manager.discover_peers(Duration::from_secs(timeout)).await?;
            if peers.is_empty() {
                println!("No peers discovered on UDP port {}.", cli.discovery_port);
            } else {
                println!("Discovered peers:\n");
                for (i, peer) in peers.iter().enumerate() {
                    let short_id: String = peer.peer_id.chars().take(8).collect();
                    println!("{}. {}", i + 1, peer.peer_name);
                    println!("   ID: {short_id}...");
                    println!("   Address: {}\n", peer.address);
                }
            }
        }

        Command::Status { transfer_id } => {
            let config = TransferConfig {
                state_dir,
                ..Default::default()
            };
            let manager = TransferManager::new(config, cli.name.as_deref()).await?;
            if let Some(id) = transfer_id {
                match manager.status(&id).await? {
                    Some(m) => {
                        let pct = if m.total_chunks == 0 {
                            100.0
                        } else {
                            (m.completed_chunks.len() as f64 / m.total_chunks as f64) * 100.0
                        };
                        println!(
                            "Transfer: {}\nFile:     {}\nState:    {:?}\nSize:     {}\nChunks:   {} / {} ({:.1}%)",
                            m.transfer_id,
                            m.filename,
                            m.state,
                            format_bytes(m.file_size),
                            m.completed_chunks.len(),
                            m.total_chunks,
                            pct
                        );
                    }
                    None => println!("Transfer {id} not found."),
                }
            } else {
                let list = manager.list_transfers().await?;
                if list.is_empty() {
                    println!("No transfers recorded.");
                } else {
                    for m in list {
                        let pct = if m.total_chunks == 0 {
                            100.0
                        } else {
                            (m.completed_chunks.len() as f64 / m.total_chunks as f64) * 100.0
                        };
                        println!(
                            "{}  {:?}  {}  {}/{} ({:.0}%)  {}",
                            m.transfer_id,
                            m.state,
                            format_bytes(m.file_size),
                            m.completed_chunks.len(),
                            m.total_chunks,
                            pct,
                            m.filename
                        );
                    }
                }
            }
        }

        Command::Benchmark { size_mb, workers } => {
            let report = run_benchmarks(size_mb, &workers, DEFAULT_CHUNK_SIZE).await?;
            print!("{}", format_benchmark_report(&report));
        }
    }

    Ok(())
}
