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

#[derive(Clone, Debug)]
pub struct CrawlerConfig {
    start_url: String,
    max_depth: CrawlDepth,
    worker_count: usize,
    rate_limit: RateLimit,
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
}

pub struct CrawlerConfigBuilder {
    start_url: Option<String>,
    max_depth: CrawlDepth,
    worker_count: usize,
    rate_limit: RateLimit,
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
        }
    }
}
