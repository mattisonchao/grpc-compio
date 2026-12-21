//! Ported test tables. Each names the upstream test it came from; where our
//! result differs from upstream's, a comment says why.

use std::time::Duration;

use super::duration::{self, ProtoDuration};
use super::*;
use crate::Code;

/// What parsing a config should give.
enum Want {
    /// Success, and the given lookups find these method configs.
    Ok(Vec<(&'static str, Option<MethodConfig>)>),
    /// This exact error message.
    Err(&'static str),
    /// Success, and this check passes.
    Check(fn(&ServiceConfig)),
    /// An error message starting with this.
    ErrPrefix(&'static str),
}

struct Case {
    name: &'static str,
    json: &'static str,
    want: Want,
}

fn run(cases: Vec<Case>) {
    for case in cases {
        let got = case.json.parse::<ServiceConfig>();
        match (&case.want, got) {
            (Want::Ok(lookups), Ok(config)) => {
                for (path, want) in lookups {
                    assert_eq!(
                        config.method_config(path),
                        want.as_ref(),
                        "{}: lookup of {path}",
                        case.name
                    );
                }
            }
            (Want::Check(check), Ok(config)) => check(&config),
            (Want::Err(want), Err(err)) => assert_eq!(err.to_string(), *want, "{}", case.name),
            (Want::ErrPrefix(want), Err(err)) => {
                assert!(err.to_string().starts_with(want), "{}: {err}", case.name)
            }
            (_, got) => panic!("{}: unexpected result {got:?}", case.name),
        }
    }
}

fn timeout(secs: u64) -> MethodConfig {
    MethodConfig {
        timeout: Some(Duration::from_secs(secs)),
        ..MethodConfig::default()
    }
}

fn wait_for_ready(b: bool) -> MethodConfig {
    MethodConfig {
        wait_for_ready: Some(b),
        ..MethodConfig::default()
    }
}

mod parsing;
mod retry;
