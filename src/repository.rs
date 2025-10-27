use crate::model::CrawlRequest;
use crossbeam_channel::{unbounded, Receiver, Sender};
use crossbeam_utils::CachePadded;
use dashmap::DashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub struct InMemoryURLRepository {
    visited_urls: DashSet<String>,
    seen_urls: DashSet<String>,
    sender: Sender<CrawlRequest>,
    receiver: Receiver<CrawlRequest>,
    active_workers: CachePadded<AtomicUsize>,
}

pub struct WorkToken {
    repo: Arc<InMemoryURLRepository>,
}

impl Drop for WorkToken {
    fn drop(&mut self) {
        self.repo.decrement_active_workers();
    }
}

impl InMemoryURLRepository {
    pub fn new() -> Self {
        let (sender, receiver) = unbounded();

        Self {
            visited_urls: DashSet::new(),
            seen_urls: DashSet::new(),
            sender,
            receiver,
            active_workers: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    pub fn mark_visited(&self, url: &str) {
        self.visited_urls.insert(url.to_string());
        self.seen_urls.insert(url.to_string());
    }

    pub fn is_visited(&self, url: &str) -> bool {
        self.visited_urls.contains(url)
    }

    pub fn add_to_queue(&self, request: CrawlRequest) -> bool {
        if self.is_visited(&request.url) {
            return false;
        }

        if self.seen_urls.insert(request.url.clone()) {
            let _ = self.sender.send(request);
            true
        } else {
            false
        }
    }

    pub fn get_next_request(&self) -> Option<CrawlRequest> {
        self.receiver.try_recv().ok()
    }

    pub fn get_next_request_with_timeout(&self, timeout: Duration) -> Option<CrawlRequest> {
        self.receiver.recv_timeout(timeout).ok()
    }

    pub fn is_empty(&self) -> bool {
        self.receiver.is_empty()
    }

    pub fn get_active_workers(&self) -> usize {
        self.active_workers.load(Ordering::Acquire)
    }

    pub fn increment_active_workers(&self) {
        self.active_workers.fetch_add(1, Ordering::AcqRel);
    }

    pub fn decrement_active_workers(&self) {
        self.active_workers.fetch_sub(1, Ordering::AcqRel);
    }

    pub fn acquire_work_token(self: &Arc<Self>) -> WorkToken {
        self.increment_active_workers();
        WorkToken {
            repo: std::sync::Arc::clone(self),
        }
    }

    pub fn visited_urls_snapshot(&self) -> Vec<String> {
        self.visited_urls
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }

    pub fn seen_urls_size(&self) -> usize {
        self.seen_urls.len()
    }

    pub fn restore_visited<I, S>(&self, urls: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        urls.into_iter()
            .for_each(|url| self.mark_visited(url.as_ref()));
    }

    pub fn restore_seen<I, S>(&self, urls: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        urls.into_iter().for_each(|url| {
            self.seen_urls.insert(url.as_ref().to_string());
        });
    }

    pub fn seen_urls_snapshot(&self) -> Vec<String> {
        self.seen_urls
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }
}

impl Default for InMemoryURLRepository {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CrawlDepth;
    use std::mem;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn queue_with_timeout_finds_none_when_empty() {
        let repo = InMemoryURLRepository::new();
        assert!(repo
            .get_next_request_with_timeout(Duration::from_millis(1))
            .is_none());
    }

    #[test]
    fn timeout_is_returned_when_channel_is_disconnected() {
        let (sender, receiver) = unbounded();
        let mut repo = InMemoryURLRepository {
            visited_urls: DashSet::new(),
            seen_urls: DashSet::new(),
            sender,
            receiver,
            active_workers: CachePadded::new(AtomicUsize::new(0)),
        };

        let disconnected_sender = mem::replace(&mut repo.sender, crossbeam_channel::unbounded().0);
        drop(disconnected_sender);

        assert!(repo
            .get_next_request_with_timeout(Duration::from_millis(1))
            .is_none());
    }

    #[test]
    fn work_token_tracks_active_workers() {
        let repo = Arc::new(InMemoryURLRepository::new());
        assert_eq!(repo.get_active_workers(), 0);

        {
            let _token = repo.acquire_work_token();
            assert_eq!(repo.get_active_workers(), 1);
        }

        assert_eq!(repo.get_active_workers(), 0);
    }

    #[test]
    fn visited_and_seen_sizes_are_queryable() {
        let repo = InMemoryURLRepository::new();
        repo.mark_visited("https://example.com");

        let seen = repo.seen_urls_size();
        assert_eq!(seen, 1);
        let visited = repo.visited_urls_snapshot();
        assert_eq!(visited.len(), 1);
        assert_eq!(visited[0], "https://example.com");
    }

    #[test]
    fn default_repo_matches_constructor() {
        let default_repo = InMemoryURLRepository::default();
        assert!(default_repo.get_next_request().is_none());
        assert_eq!(default_repo.get_active_workers(), 0);
    }

    #[test]
    fn add_to_queue_respects_visited_and_duplicate_checks() {
        let repo = InMemoryURLRepository::new();
        let url = "https://example.com/visited";

        repo.mark_visited(url);
        assert!(!repo.add_to_queue(CrawlRequest::new(url, CrawlDepth::Depth0).unwrap()));

        assert!(repo.add_to_queue(
            CrawlRequest::new("https://example.com/fresh", CrawlDepth::Depth0).unwrap()
        ));
        assert!(!repo.add_to_queue(
            CrawlRequest::new("https://example.com/fresh", CrawlDepth::Depth0).unwrap()
        ));
    }

    #[test]
    fn next_request_with_timeout_picks_queued_items() {
        let repo = InMemoryURLRepository::new();
        repo.add_to_queue(
            CrawlRequest::new("https://example.com/root", CrawlDepth::Depth0).unwrap(),
        );

        let request = repo.get_next_request_with_timeout(Duration::from_millis(1));
        assert_eq!(
            request.map(|req| req.url),
            Some("https://example.com/root".to_string())
        );
    }
}
