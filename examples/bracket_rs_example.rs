use futures_util::stream::StreamExt;
use rs2_stream::rs2::*;
use rs2_stream::rs2_stream_ext::RS2StreamExt;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use tokio::runtime::Runtime;


/// Set by `release_resource` so the example can assert the finalizer ran —
/// that guarantee is the whole reason to use bracket.
static RELEASED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

// Acquire a resource - returns a path to the file
async fn acquire_resource() -> PathBuf {
    println!("Resource acquired: data.txt");
    PathBuf::from("data.txt")
}

// Release a resource
async fn release_resource(path: PathBuf) {
    println!("Resource released: {}", path.display());
    RELEASED.store(true, std::sync::atomic::Ordering::SeqCst);
}

// Use a resource
fn use_resource(path: PathBuf) -> RS2Stream<String> {
    // Open the file and create a reader
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(e) => {
            eprintln!("Error opening file: {}", e);
            return empty();
        }
    };

    let reader = BufReader::new(file);
    let lines = reader.lines().filter_map(Result::ok);
    from_iter(lines)
}

fn main() {
    // Create a sample data.txt file for the example
    std::fs::write("data.txt", "Line 1\nLine 2\nLine 3\n").expect("Failed to create data.txt");

    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        println!("=== bracket: the stream is built FROM the resource ===");
        // When the stream needs the resource (here: the file path) to exist at
        // all, use the free constructor — `use_fn` receives the resource.
        let result = bracket(
            acquire_resource(),
            |path| use_resource(path),
            release_resource,
        )
        .collect::<Vec<_>>()
        .await;

        println!("Lines: {:?}", result);
        assert_eq!(result.len(), 3, "all lines must be delivered");
        assert!(
            RELEASED.load(std::sync::atomic::Ordering::SeqCst),
            "bracket must release the resource"
        );

        println!("\n=== bracket_rs: attach a resource lifetime to THIS stream ===");
        // The method form: the receiver stream runs while the resource is
        // held, and release fires when the stream ends. (Its old form took a
        // `use_fn` and silently discarded the receiver.)
        RELEASED.store(false, std::sync::atomic::Ordering::SeqCst);
        let out = from_iter(vec![10, 20, 30])
            .bracket_rs(
                async {
                    println!("Lifecycle resource acquired");
                    "lease"
                },
                |lease| async move {
                    println!("Lifecycle resource released: {lease}");
                    RELEASED.store(true, std::sync::atomic::Ordering::SeqCst);
                },
            )
            .collect::<Vec<_>>()
            .await;

        assert_eq!(out, vec![10, 20, 30], "the RECEIVER's items must flow through");
        assert!(
            RELEASED.load(std::sync::atomic::Ordering::SeqCst),
            "release must run when the receiver completes"
        );
    });

    // Clean up the sample file
    std::fs::remove_file("data.txt").expect("Failed to remove data.txt");
}
