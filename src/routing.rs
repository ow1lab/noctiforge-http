use std::collections::{HashMap, HashSet};

use anyhow::{Context, ensure};
use http::Method;
use percent_encoding::percent_decode_str;
use serde::Deserialize;

use crate::forwarded_headers::HeaderPolicy;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvocationRoute {
    method: String,
    path: String,
    artifact: String,
    #[serde(default)]
    custom_allow_headers: Vec<String>,
}

pub struct InvocationRoutes(Vec<CompiledInvocationRoute>);

struct CompiledInvocationRoute {
    route_index: usize,
    method: Method,
    pattern: String,
    segments: Vec<Segment>,
    artifact: String,
    header_policy: HeaderPolicy,
}

enum Segment {
    Literal(String),
    Capture(String),
}

pub struct SelectedInvocation<'a> {
    pub route_index: usize,
    pub artifact: &'a str,
    pub header_policy: &'a HeaderPolicy,
    pub captures: HashMap<String, String>,
}

#[derive(Debug)]
pub enum RouteError {
    BadRequest,
    NotFound,
    MethodNotAllowed,
}

impl InvocationRoutes {
    pub fn new(definitions: Vec<InvocationRoute>) -> anyhow::Result<Self> {
        let mut routes = Vec::new();
        for (route_index, definition) in definitions.into_iter().enumerate() {
            let method = Method::from_bytes(definition.method.as_bytes())
                .context("invalid invocation route method")?;
            let segments = parse_pattern(&definition.path).with_context(|| {
                format!("invalid invocation route {} {}", method, definition.path)
            })?;
            let hex = definition
                .artifact
                .strip_prefix("sha256:")
                .context("artifact must use sha256:<64 hex digits>")?;
            ensure!(
                hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "artifact must use sha256:<64 hex digits>"
            );
            let compiled = CompiledInvocationRoute {
                route_index,
                method,
                pattern: definition.path,
                segments,
                // Upstream artifact_core::Digest displays and parses bare, lowercase hex.
                artifact: hex.to_ascii_lowercase(),
                header_policy: HeaderPolicy::new(definition.custom_allow_headers)?,
            };
            for previous in &routes {
                ensure!(
                    !compiled.ambiguous_with(previous),
                    "ambiguous or duplicate invocation routes for {}: {} and {}",
                    compiled.method,
                    previous.pattern,
                    compiled.pattern
                );
            }
            routes.push(compiled);
        }
        Ok(Self(routes))
    }

    pub fn select(
        &self,
        method: &Method,
        path: &str,
    ) -> Result<SelectedInvocation<'_>, RouteError> {
        if !valid_percent_encoding(path) {
            return Err(RouteError::BadRequest);
        }
        let segments: Vec<_> = path.split('/').skip(1).collect();
        let mut path_exists = false;
        let mut selected: Option<&CompiledInvocationRoute> = None;
        for route in &self.0 {
            if !route.matches(&segments) {
                continue;
            }
            path_exists = true;
            if route.method == method
                && selected.is_none_or(|current| route.specificity() > current.specificity())
            {
                selected = Some(route);
            }
        }
        let Some(route) = selected else {
            return Err(if path_exists {
                RouteError::MethodNotAllowed
            } else {
                RouteError::NotFound
            });
        };
        let mut captures = HashMap::new();
        for (segment, raw) in route.segments.iter().zip(segments) {
            if let Segment::Capture(name) = segment {
                let value = percent_decode_str(raw)
                    .decode_utf8()
                    .map_err(|_| RouteError::BadRequest)?;
                captures.insert(name.clone(), value.into_owned());
            }
        }
        Ok(SelectedInvocation {
            route_index: route.route_index,
            artifact: &route.artifact,
            header_policy: &route.header_policy,
            captures,
        })
    }
}

impl CompiledInvocationRoute {
    fn specificity(&self) -> usize {
        // Validation makes overlapping routes consistently comparable, so the
        // number of literal segments identifies the unique most-specific match.
        self.segments
            .iter()
            .filter(|segment| matches!(segment, Segment::Literal(_)))
            .count()
    }

    fn ambiguous_with(&self, other: &Self) -> bool {
        if self.method != other.method || self.segments.len() != other.segments.len() {
            return false;
        }
        let mut self_more_specific = false;
        let mut other_more_specific = false;
        for (left, right) in self.segments.iter().zip(&other.segments) {
            match (left, right) {
                (Segment::Literal(a), Segment::Literal(b)) if a != b => return false,
                (Segment::Literal(literal), Segment::Capture(_)) => {
                    if literal.is_empty() {
                        return false;
                    }
                    self_more_specific = true;
                }
                (Segment::Capture(_), Segment::Literal(literal)) => {
                    if literal.is_empty() {
                        return false;
                    }
                    other_more_specific = true;
                }
                _ => {}
            }
        }
        // Overlapping patterns need exactly one consistent literal-over-capture winner.
        // Equal shapes (including renamed captures) and crossing specificity are ambiguous.
        self_more_specific == other_more_specific
    }

    fn matches(&self, path: &[&str]) -> bool {
        self.segments.len() == path.len()
            && self
                .segments
                .iter()
                .zip(path)
                .all(|(segment, value)| match segment {
                    Segment::Literal(literal) => literal == value,
                    Segment::Capture(_) => !value.is_empty(),
                })
    }
}

fn parse_pattern(path: &str) -> anyhow::Result<Vec<Segment>> {
    let parsed: http::uri::PathAndQuery = path.parse().context("invalid path")?;
    ensure!(
        path.starts_with('/')
            && !path.contains(['?', '#'])
            && parsed.path() == path
            && valid_percent_encoding(path),
        "expected absolute path without query, fragment, or malformed percent encoding"
    );
    let mut names = HashSet::new();
    path.split('/')
        .skip(1)
        .map(|segment| {
            if let Some(name) = segment.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                let mut chars = name.chars();
                ensure!(
                    chars
                        .next()
                        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_'),
                    "invalid capture name"
                );
                ensure!(names.insert(name), "duplicate capture name");
                Ok(Segment::Capture(name.to_owned()))
            } else {
                ensure!(
                    !segment.contains(['{', '}']),
                    "captures must occupy a whole path segment"
                );
                Ok(Segment::Literal(segment.to_owned()))
            }
        })
        .collect()
}

fn valid_percent_encoding(path: &str) -> bool {
    let mut bytes = path.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%'
            && !(bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                && bytes.next().is_some_and(|b| b.is_ascii_hexdigit()))
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_invocation_route_retains_original_file_index() {
        let definition = |path: &str| InvocationRoute {
            method: "GET".into(),
            path: path.into(),
            artifact: format!("sha256:{}", "a".repeat(64)),
            custom_allow_headers: vec![],
        };
        let routes = InvocationRoutes::new(vec![
            definition("/users/{id}"),
            definition("/unrelated"),
            definition("/users/me"),
        ])
        .unwrap();
        assert_eq!(
            routes
                .select(&Method::GET, "/users/42")
                .unwrap()
                .route_index,
            0
        );
        assert_eq!(
            routes
                .select(&Method::GET, "/unrelated")
                .unwrap()
                .route_index,
            1
        );
        assert_eq!(
            routes
                .select(&Method::GET, "/users/me")
                .unwrap()
                .route_index,
            2
        );
    }
}
