//! A tiny flag parser: `--name value` pairs and bare `--switch`es.

use std::collections::BTreeMap;

pub(crate) struct Args {
    values: BTreeMap<String, Vec<String>>,
}

impl Args {
    /// Parse `args`. Names in `switches` take no value; every other `--name` takes one.
    pub(crate) fn parse(args: &[String], switches: &[&str]) -> Result<Args, String> {
        let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut it = args.iter();
        while let Some(a) = it.next() {
            let Some(name) = a.strip_prefix("--") else {
                return Err(format!("unexpected argument `{a}`"));
            };
            if switches.contains(&name) {
                values.entry(name.to_owned()).or_default();
            } else {
                let v = it
                    .next()
                    .ok_or_else(|| format!("`--{name}` needs a value"))?;
                values.entry(name.to_owned()).or_default().push(v.clone());
            }
        }
        Ok(Args { values })
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.values.contains_key(name)
    }

    pub(crate) fn one(&self, name: &str) -> Option<&str> {
        self.values
            .get(name)
            .and_then(|v| v.last())
            .map(String::as_str)
    }

    pub(crate) fn all(&self, name: &str) -> &[String] {
        self.values.get(name).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn number(&self, name: &str) -> Result<Option<u64>, String> {
        self.one(name)
            .map(|v| {
                v.parse()
                    .map_err(|_| format!("`--{name}` must be a number, got `{v}`"))
            })
            .transpose()
    }

    /// Reject flags that were given but not in `known`.
    pub(crate) fn only(&self, known: &[&str]) -> Result<(), String> {
        match self.values.keys().find(|k| !known.contains(&k.as_str())) {
            Some(k) => Err(format!("unknown flag `--{k}`")),
            None => Ok(()),
        }
    }
}
