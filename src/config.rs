use crate::model::CrawlDepth;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RateLimit {
    Unlimited,
    OnePerSecond,
    TwoPerSecond,
    FivePerSecond,
    TenPerSecond,
    Custom(i64),
}

impl RateLimit {
    pub const fn delay_millis(&self) -> i64 {
        match self {
            Self::Unlimited => -1,
            Self::OnePerSecond => 1_000,
            Self::TwoPerSecond => 500,
            Self::FivePerSecond => 200,
            Self::TenPerSecond => 100,
            Self::Custom(delay_ms) => *delay_ms,
        }
    }

    pub const fn from_delay_millis(delay_millis: i64) -> Self {
        match delay_millis {
            d if d <= 0 => Self::Unlimited,
            1_000 => Self::OnePerSecond,
            500 => Self::TwoPerSecond,
            200 => Self::FivePerSecond,
            100 => Self::TenPerSecond,
            d => Self::Custom(d),
        }
    }

    pub const fn is_unlimited(&self) -> bool {
        matches!(self, Self::Unlimited)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    max_retries: usize,
    base_delay_ms: u64,
    max_delay_ms: u64,
    jitter_percent: u64,
}

impl RetryPolicy {
    pub const fn new(
        max_retries: usize,
        base_delay_ms: u64,
        max_delay_ms: u64,
        jitter_percent: u64,
    ) -> Self {
        Self {
            max_retries,
            base_delay_ms,
            max_delay_ms,
            jitter_percent: if jitter_percent > 100 {
                100
            } else {
                jitter_percent
            },
        }
    }

    pub const fn max_retries(self) -> usize {
        self.max_retries
    }

    pub const fn base_delay_ms(self) -> u64 {
        self.base_delay_ms
    }

    pub const fn max_delay_ms(self) -> u64 {
        self.max_delay_ms
    }

    pub const fn jitter_percent(self) -> u64 {
        self.jitter_percent
    }

    pub const fn max_attempts(self) -> usize {
        self.max_retries + 1
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new(2, 250, 2_000, 20)
    }
}

#[derive(Clone, Debug)]
pub struct CrawlerConfig {
    start_url: String,
    max_depth: CrawlDepth,
    worker_count: usize,
    rate_limit: RateLimit,
    retry_policy: RetryPolicy,
    user_agent: String,
    from_header: Option<String>,
    robots_enabled: bool,
    domain_allowlist: Vec<String>,
    domain_denylist: Vec<String>,
    max_url_length: usize,
    max_path_depth: usize,
    checkpoint_path: Option<String>,
    resume_from_checkpoint: bool,
    checkpoint_every: usize,
    metrics_listen: Option<String>,
}

impl CrawlerConfig {
    pub fn builder() -> CrawlerConfigBuilder {
        CrawlerConfigBuilder::default()
    }

    pub fn start_url(&self) -> &str {
        &self.start_url
    }

    pub fn max_depth(&self) -> CrawlDepth {
        self.max_depth
    }

    pub fn max_depth_value(&self) -> i32 {
        self.max_depth.value()
    }

    pub fn worker_count(&self) -> usize {
        self.worker_count
    }

    pub fn rate_limit(&self) -> RateLimit {
        self.rate_limit
    }

    pub fn delay_between_requests(&self) -> i64 {
        self.rate_limit.delay_millis()
    }

    pub fn retry_policy(&self) -> RetryPolicy {
        self.retry_policy
    }

    pub fn user_agent(&self) -> &str {
        &self.user_agent
    }

    pub fn from_header(&self) -> Option<&str> {
        self.from_header.as_deref()
    }

    pub fn robots_enabled(&self) -> bool {
        self.robots_enabled
    }

    pub fn domain_allowlist(&self) -> &[String] {
        &self.domain_allowlist
    }

    pub fn domain_denylist(&self) -> &[String] {
        &self.domain_denylist
    }

    pub fn max_url_length(&self) -> usize {
        self.max_url_length
    }

    pub fn max_path_depth(&self) -> usize {
        self.max_path_depth
    }

    pub fn checkpoint_path(&self) -> Option<&str> {
        self.checkpoint_path.as_deref()
    }

    pub fn resume_from_checkpoint(&self) -> bool {
        self.resume_from_checkpoint
    }

    pub fn checkpoint_every(&self) -> usize {
        self.checkpoint_every
    }

    pub fn metrics_listen(&self) -> Option<&str> {
        self.metrics_listen.as_deref()
    }
}

pub struct CrawlerConfigBuilder {
    start_url: Option<String>,
    max_depth: CrawlDepth,
    worker_count: usize,
    rate_limit: RateLimit,
    retry_policy: RetryPolicy,
    user_agent: String,
    from_header: Option<String>,
    robots_enabled: bool,
    domain_allowlist: Vec<String>,
    domain_denylist: Vec<String>,
    max_url_length: usize,
    max_path_depth: usize,
    checkpoint_path: Option<String>,
    resume_from_checkpoint: bool,
    checkpoint_every: usize,
    metrics_listen: Option<String>,
}

impl CrawlerConfigBuilder {
    pub fn start_url(mut self, start_url: impl Into<String>) -> Self {
        self.start_url = Some(start_url.into());
        self
    }

    pub fn max_depth(mut self, max_depth: CrawlDepth) -> Self {
        self.max_depth = max_depth;
        self
    }

    pub fn worker_count(mut self, worker_count: usize) -> Self {
        self.worker_count = worker_count;
        self
    }

    pub fn rate_limit(mut self, rate_limit: RateLimit) -> Self {
        self.rate_limit = rate_limit;
        self
    }

    pub fn retry_policy(mut self, retry_policy: RetryPolicy) -> Self {
        self.retry_policy = retry_policy;
        self
    }

    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = user_agent.into();
        self
    }

    pub fn from_header(mut self, from_header: impl Into<String>) -> Self {
        self.from_header = Some(from_header.into());
        self
    }

    pub fn robots_enabled(mut self, robots_enabled: bool) -> Self {
        self.robots_enabled = robots_enabled;
        self
    }

    pub fn domain_allowlist(mut self, domain_allowlist: Vec<String>) -> Self {
        self.domain_allowlist = domain_allowlist;
        self
    }

    pub fn domain_denylist(mut self, domain_denylist: Vec<String>) -> Self {
        self.domain_denylist = domain_denylist;
        self
    }

    pub fn max_url_length(mut self, max_url_length: usize) -> Self {
        self.max_url_length = max_url_length;
        self
    }

    pub fn max_path_depth(mut self, max_path_depth: usize) -> Self {
        self.max_path_depth = max_path_depth;
        self
    }

    pub fn checkpoint_path(mut self, checkpoint_path: impl Into<String>) -> Self {
        self.checkpoint_path = Some(checkpoint_path.into());
        self
    }

    pub fn checkpoint_every(mut self, checkpoint_every: usize) -> Self {
        self.checkpoint_every = checkpoint_every;
        self
    }

    pub fn resume_from_checkpoint(mut self, resume_from_checkpoint: bool) -> Self {
        self.resume_from_checkpoint = resume_from_checkpoint;
        self
    }

    pub fn metrics_listen(mut self, metrics_listen: impl Into<String>) -> Self {
        self.metrics_listen = Some(metrics_listen.into());
        self
    }

    pub fn build(self) -> Result<CrawlerConfig, &'static str> {
        let start_url = self.start_url.ok_or("start_url must be provided")?;

        if start_url.is_empty() {
            return Err("start_url must be provided");
        }

        Ok(CrawlerConfig {
            start_url,
            max_depth: self.max_depth,
            worker_count: self.worker_count,
            rate_limit: self.rate_limit,
            retry_policy: self.retry_policy,
            user_agent: if self.user_agent.is_empty() {
                String::from("bfs-webcrawler-rs/0.1 (+https://github.com)")
            } else {
                self.user_agent
            },
            from_header: self.from_header,
            robots_enabled: self.robots_enabled,
            domain_allowlist: self.domain_allowlist,
            domain_denylist: self.domain_denylist,
            max_url_length: self.max_url_length,
            max_path_depth: self.max_path_depth,
            checkpoint_path: self.checkpoint_path,
            resume_from_checkpoint: self.resume_from_checkpoint,
            checkpoint_every: self.checkpoint_every.max(1),
            metrics_listen: self.metrics_listen,
        })
    }
}

impl Default for CrawlerConfigBuilder {
    fn default() -> Self {
        Self {
            start_url: None,
            max_depth: CrawlDepth::Depth3,
            worker_count: num_cpus::get(),
            rate_limit: RateLimit::OnePerSecond,
            retry_policy: RetryPolicy::default(),
            user_agent: String::new(),
            from_header: None,
            robots_enabled: true,
            domain_allowlist: Vec::new(),
            domain_denylist: Vec::new(),
            max_url_length: 2048,
            max_path_depth: 32,
            checkpoint_path: None,
            resume_from_checkpoint: false,
            checkpoint_every: 64,
            metrics_listen: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limit_duration_aliases() {
        assert_eq!(RateLimit::OnePerSecond.delay_millis(), 1_000);
        assert_eq!(RateLimit::TwoPerSecond.delay_millis(), 500);
        assert_eq!(RateLimit::FivePerSecond.delay_millis(), 200);
        assert_eq!(RateLimit::TenPerSecond.delay_millis(), 100);
        assert_eq!(RateLimit::Custom(123).delay_millis(), 123);
        assert_eq!(RateLimit::Unlimited.delay_millis(), -1);
    }

    #[test]
    fn rate_limit_from_delay_handles_custom_and_unlimited() {
        assert_eq!(RateLimit::from_delay_millis(0), RateLimit::Unlimited);
        assert_eq!(RateLimit::from_delay_millis(1_000), RateLimit::OnePerSecond);
        assert_eq!(RateLimit::from_delay_millis(500), RateLimit::TwoPerSecond);
        assert_eq!(RateLimit::from_delay_millis(200), RateLimit::FivePerSecond);
        assert_eq!(RateLimit::from_delay_millis(100), RateLimit::TenPerSecond);
        assert_eq!(RateLimit::from_delay_millis(333), RateLimit::Custom(333));
    }

    #[test]
    fn builder_configures_custom_values() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth5)
            .worker_count(8)
            .rate_limit(RateLimit::TenPerSecond)
            .build()
            .unwrap();

        assert_eq!(config.max_depth(), CrawlDepth::Depth5);
        assert_eq!(config.worker_count(), 8);
        assert_eq!(config.rate_limit(), RateLimit::TenPerSecond);
    }

    #[test]
    fn config_rejects_empty_start_url() {
        assert!(CrawlerConfig::builder().start_url("").build().is_err());
    }

    #[test]
    fn rate_limit_accessors_are_covered() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth2)
            .rate_limit(RateLimit::TwoPerSecond)
            .build()
            .unwrap();

        assert_eq!(config.delay_between_requests(), 500);
        assert_eq!(config.rate_limit(), RateLimit::TwoPerSecond);
        assert_eq!(config.max_depth(), CrawlDepth::Depth2);
        assert!(!RateLimit::TwoPerSecond.is_unlimited());
        assert!(RateLimit::Unlimited.is_unlimited());
    }

    #[test]
    fn retry_policy_defaults_are_set_in_builder() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .build()
            .unwrap();

        assert_eq!(config.retry_policy(), RetryPolicy::default());
        assert_eq!(config.retry_policy().max_retries(), 2);
        assert_eq!(config.retry_policy().base_delay_ms(), 250);
        assert_eq!(config.retry_policy().max_delay_ms(), 2_000);
        assert_eq!(config.retry_policy().jitter_percent(), 20);
    }

    #[test]
    fn builder_configures_custom_retry_policy() {
        let policy = RetryPolicy::new(4, 50, 1_000, 10);
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .retry_policy(policy)
            .build()
            .unwrap();

        assert_eq!(config.retry_policy(), policy);
        assert_eq!(config.retry_policy().max_retries(), 4);
        assert_eq!(config.retry_policy().base_delay_ms(), 50);
        assert_eq!(config.retry_policy().max_delay_ms(), 1_000);
        assert_eq!(config.retry_policy().jitter_percent(), 10);
    }

    #[test]
    fn retry_policy_constructor_caps_extreme_jitter() {
        let policy = RetryPolicy::new(0, 100, 1000, 500);
        assert_eq!(policy.jitter_percent(), 100);
    }
}
