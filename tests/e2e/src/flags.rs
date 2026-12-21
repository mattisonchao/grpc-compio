//! Command-line flags: `--name value`, `--name=value` and bare `--flag`s,
//! after an optional leading command.

use std::collections::BTreeMap;
use std::str::FromStr;

/// A flag that is missing or doesn't parse.
#[derive(Debug, thiserror::Error)]
pub enum FlagError {
    /// A required flag is missing.
    #[error("--{0} is required")]
    Missing(String),
    /// A flag's value doesn't parse.
    #[error("--{name}: {value:?} doesn't parse: {reason}")]
    Invalid {
        /// The flag.
        name: String,
        /// Its value.
        value: String,
        /// Why it doesn't parse.
        reason: String,
    },
}

/// The parsed command line.
#[derive(Debug, Default)]
pub struct Flags {
    command: Option<String>,
    values: BTreeMap<String, String>,
}

impl Flags {
    /// Parses this process's arguments.
    pub fn from_env() -> Self {
        Self::parse(std::env::args().skip(1))
    }

    /// Parses `args` (without the program name).
    pub fn parse(args: impl IntoIterator<Item = String>) -> Self {
        let mut flags = Flags::default();
        let mut args = args.into_iter().peekable();
        while let Some(arg) = args.next() {
            let Some(name) = arg.strip_prefix("--") else {
                if flags.command.is_none() {
                    flags.command = Some(arg);
                }
                continue;
            };
            if let Some((name, value)) = name.split_once('=') {
                flags.values.insert(name.to_owned(), value.to_owned());
            } else if args.peek().is_some_and(|next| !next.starts_with("--")) {
                let value = args.next().unwrap_or_default();
                flags.values.insert(name.to_owned(), value);
            } else {
                flags.values.insert(name.to_owned(), "true".to_owned());
            }
        }
        flags
    }

    /// The leading word that isn't a flag, if any.
    pub fn command(&self) -> Option<&str> {
        self.command.as_deref()
    }

    /// Whether `--name` was given.
    pub fn has(&self, name: &str) -> bool {
        self.values.get(name).is_some_and(|v| v != "false")
    }

    /// The value of `--name`, if given.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }

    /// The value of the required `--name`.
    pub fn need(&self, name: &str) -> Result<&str, FlagError> {
        self.get(name)
            .ok_or_else(|| FlagError::Missing(name.to_owned()))
    }

    /// `--name` parsed, or `default` when it isn't given.
    pub fn parse_or<T>(&self, name: &str, default: T) -> Result<T, FlagError>
    where
        T: FromStr,
        T::Err: std::fmt::Display,
    {
        match self.get(name) {
            None => Ok(default),
            Some(value) => value.parse().map_err(|e: T::Err| FlagError::Invalid {
                name: name.to_owned(),
                value: value.to_owned(),
                reason: e.to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests;
