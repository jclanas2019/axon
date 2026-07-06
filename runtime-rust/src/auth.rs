//! Extraction of the bearer token presented on a WebSocket upgrade.

use axum::http::HeaderMap;

/// Pull a bearer token from either the `Authorization: Bearer <t>` header or a
/// `?token=<t>` query parameter.
pub fn presented_token(headers: &HeaderMap, raw_query: Option<&str>) -> Option<String> {
    if let Some(value) = headers.get(axum::http::header::AUTHORIZATION) {
        if let Ok(s) = value.to_str() {
            if let Some(token) = s.strip_prefix("Bearer ") {
                return Some(token.trim().to_string());
            }
        }
    }
    if let Some(query) = raw_query {
        for pair in query.split('&') {
            if let Some(token) = pair.strip_prefix("token=") {
                return Some(token.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_bearer_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            "Bearer abc123".parse().unwrap(),
        );
        assert_eq!(presented_token(&headers, None).as_deref(), Some("abc123"));
    }

    #[test]
    fn reads_query_token() {
        let headers = HeaderMap::new();
        assert_eq!(
            presented_token(&headers, Some("foo=1&token=xyz")).as_deref(),
            Some("xyz")
        );
    }

    #[test]
    fn missing_token_is_none() {
        assert_eq!(presented_token(&HeaderMap::new(), None), None);
    }
}
