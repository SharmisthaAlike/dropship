use dropship::benchmark::{
    default_worker_matrix, format_benchmark_report, run_benchmarks, DEFAULT_BENCH_CHUNK_SIZE,
};

#[tokio::main]
async fn main() {
    let workers = default_worker_matrix();
    match run_benchmarks(16, &workers, DEFAULT_BENCH_CHUNK_SIZE).await {
        Ok(report) => print!("{}", format_benchmark_report(&report)),
        Err(err) => {
            eprintln!("Benchmark failed: {err}");
            std::process::exit(1);
        }
    }
}
