use crate::model::CrawlRequest;
use crossbeam_channel::{unbounded, Receiver, RecvTimeoutError, Sender};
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
        match self.receiver.recv_timeout(timeout) {
            Ok(request) => Some(request),
            Err(RecvTimeoutError::Timeout) => None,
            Err(_) => None,
        }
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
        self.visited_urls.iter().map(|entry| entry.key().clone()).collect()
    }

    pub fn seen_urls_size(&self) -> usize {
        self.seen_urls.len()
    }
}
