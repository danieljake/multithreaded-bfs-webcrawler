use bfs_webcrawler::{CrawlDepth, CrawlRequest, InMemoryURLRepository};
use std::sync::Arc;
use std::thread;

#[test]
fn repo_new_queue_is_empty() {
    let repo = InMemoryURLRepository::new();

    assert!(repo.get_next_request().is_none());
    assert!(repo.is_empty());
    assert_eq!(repo.get_active_workers(), 0);
}

#[test]
fn repo_mark_and_check_visited() {
    let repo = InMemoryURLRepository::new();

    let url = "https://example.com";
    assert!(!repo.is_visited(url));

    repo.mark_visited(url);
    assert!(repo.is_visited(url));
    assert!(!repo.add_to_queue(CrawlRequest::new(url, CrawlDepth::Depth0).unwrap()));
}

#[test]
fn repo_queue_add_and_dedup() {
    let repo = InMemoryURLRepository::new();
    assert!(
        repo.add_to_queue(CrawlRequest::new("https://example.com", CrawlDepth::Depth0).unwrap())
    );
    assert!(
        !repo.add_to_queue(CrawlRequest::new("https://example.com", CrawlDepth::Depth0).unwrap())
    );

    let request = repo.get_next_request();
    assert!(request.is_some());

    assert!(
        !repo.add_to_queue(CrawlRequest::new("https://example.com", CrawlDepth::Depth0).unwrap())
    );
    assert_eq!(repo.get_next_request(), None);
}

#[test]
fn repo_concurrent_additions_keep_single_entry() {
    let url = "https://example.com/shared";
    let repo = Arc::new(InMemoryURLRepository::new());
    let mut handles = Vec::new();

    for _ in 0..8 {
        let repo = Arc::clone(&repo);
        handles.push(thread::spawn(move || {
            for _ in 0..100 {
                let _ = repo.add_to_queue(CrawlRequest::new(url, CrawlDepth::Depth0).unwrap());
            }
        }));
    }

    for handle in handles {
        handle.join().unwrap();
    }

    let mut count = 0;
    while repo.get_next_request().is_some() {
        count += 1;
    }

    assert_eq!(count, 1);
}

#[test]
fn repo_active_workers_track_increment_and_decrement() {
    let repo = InMemoryURLRepository::new();
    assert_eq!(repo.get_active_workers(), 0);

    repo.increment_active_workers();
    assert_eq!(repo.get_active_workers(), 1);

    repo.decrement_active_workers();
    assert_eq!(repo.get_active_workers(), 0);
}
