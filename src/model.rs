use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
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
#[derive(Serialize, Deserialize)]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crawl_depth_is_unlimited_variants() {
        assert!(CrawlDepth::Unlimited.is_unlimited());
        assert!(!CrawlDepth::Depth1.is_unlimited());
    }

    #[test]
    fn crawl_depth_from_value_handles_negative() {
        assert_eq!(CrawlDepth::from_value(-42), Ok(CrawlDepth::Unlimited));
    }

    #[test]
    fn crawl_depth_values_cover_every_variant() {
        assert_eq!(CrawlDepth::Unlimited.value(), -1);
        assert_eq!(CrawlDepth::Depth0.value(), 0);
        assert_eq!(CrawlDepth::Depth1.value(), 1);
        assert_eq!(CrawlDepth::Depth2.value(), 2);
        assert_eq!(CrawlDepth::Depth3.value(), 3);
        assert_eq!(CrawlDepth::Depth4.value(), 4);
        assert_eq!(CrawlDepth::Depth5.value(), 5);
    }

    #[test]
    fn crawl_depth_next_depth_caps_at_depth5() {
        assert_eq!(CrawlDepth::next_depth(-10), CrawlDepth::Unlimited);
        assert_eq!(CrawlDepth::next_depth(0), CrawlDepth::Depth0);
        assert_eq!(CrawlDepth::next_depth(3), CrawlDepth::Depth3);
        assert_eq!(CrawlDepth::next_depth(4), CrawlDepth::Depth4);
        assert_eq!(CrawlDepth::next_depth(5), CrawlDepth::Depth5);
        assert_eq!(CrawlDepth::next_depth(99), CrawlDepth::Depth5);
    }

    #[test]
    fn crawl_depth_from_value_covers_limits_and_errors() {
        assert_eq!(CrawlDepth::from_value(-1), Ok(CrawlDepth::Unlimited));
        assert_eq!(CrawlDepth::from_value(0), Ok(CrawlDepth::Depth0));
        assert_eq!(CrawlDepth::from_value(1), Ok(CrawlDepth::Depth1));
        assert_eq!(CrawlDepth::from_value(2), Ok(CrawlDepth::Depth2));
        assert_eq!(CrawlDepth::from_value(3), Ok(CrawlDepth::Depth3));
        assert_eq!(CrawlDepth::from_value(4), Ok(CrawlDepth::Depth4));
        assert_eq!(CrawlDepth::from_value(5), Ok(CrawlDepth::Depth5));
    }

    #[test]
    fn crawl_request_depth_value_is_consistent() {
        let req = CrawlRequest::new("https://example.com", CrawlDepth::Depth2).unwrap();
        assert_eq!(req.depth_value(), 2);
    }

    #[test]
    fn crawl_request_rejects_empty_url() {
        assert!(CrawlRequest::new("", CrawlDepth::Depth0).is_err());
    }

    #[test]
    fn crawl_depth_from_value_rejects_overflow() {
        assert!(CrawlDepth::from_value(999).is_err());
    }
}
