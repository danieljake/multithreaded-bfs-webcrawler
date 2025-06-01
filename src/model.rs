#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum CrawlDepth {
    Unlimited,
    Depth0,
    Depth1,
    Depth2,
    Depth3,
    Depth4,
    Depth5,
}

impl CrawlDepth {
    pub const fn value(&self) -> i32 {
        match self {
            Self::Unlimited => -1,
            Self::Depth0 => 0,
            Self::Depth1 => 1,
            Self::Depth2 => 2,
            Self::Depth3 => 3,
            Self::Depth4 => 4,
            Self::Depth5 => 5,
        }
    }

    pub const fn is_unlimited(&self) -> bool {
        matches!(self, Self::Unlimited)
    }

    pub const fn from_value(value: i32) -> Result<Self, &'static str> {
        match value {
            d if d < 0 => Ok(Self::Unlimited),
            0 => Ok(Self::Depth0),
            1 => Ok(Self::Depth1),
            2 => Ok(Self::Depth2),
            3 => Ok(Self::Depth3),
            4 => Ok(Self::Depth4),
            5 => Ok(Self::Depth5),
            _ => Err("unsupported depth"),
        }
    }

    pub const fn next_depth(value: i32) -> Self {
        match value {
            v if v < 0 => Self::Unlimited,
            0 => Self::Depth0,
            1 => Self::Depth1,
            2 => Self::Depth2,
            3 => Self::Depth3,
            4 => Self::Depth4,
            _ => Self::Depth5,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CrawlRequest {
    pub url: String,
    pub depth: CrawlDepth,
}

impl CrawlRequest {
    pub fn new(url: impl Into<String>, depth: CrawlDepth) -> Result<Self, &'static str> {
        let url = url.into();
        if url.is_empty() {
            return Err("url cannot be empty");
        }
        Ok(Self { url, depth })
    }

    pub const fn depth_value(&self) -> i32 {
        self.depth.value()
    }
}
