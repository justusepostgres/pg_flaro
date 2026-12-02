//! Owner-thread library registry. Admission precedes publication, so persistence
//! backpressure cannot discard existing callbacks or their Lua upvalues.
use super::{error, loader, Load};
use crate::protocol::Reply;
use mlua::Lua;
use std::collections::BTreeMap;
#[cfg(test)]
mod cluster_tests;
#[cfg(test)]
mod control_tests;
mod execution;
mod help;
mod listing;
mod management;
mod request;
mod restore;
#[cfg(test)]
mod runtime_tests;
#[cfg(test)]
mod service_tests;
mod transaction;
pub(in crate::engine::scripting) use transaction::Snapshot;

#[derive(Clone)]
struct Library {
    source: Vec<u8>,
    staged: loader::Staged,
}

pub(in crate::engine::scripting) fn help_reply() -> Reply {
    Reply::Array(help::HELP.iter().map(|line| Reply::Simple(line)).collect())
}

/// Serializable library data only: Lua handles and mutable upvalues must never
/// cross the persistence worker boundary. Restore recompiles original sources.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::engine::scripting) struct StoredLibrary {
    pub name: Vec<u8>,
    pub source: Vec<u8>,
}

pub(in crate::engine::scripting) struct Registry {
    function_count: usize,
    lua: Lua,
    runtime: Option<super::super::runtime::Runtime>,
    libraries: BTreeMap<Vec<u8>, Library>,
    owners: BTreeMap<Vec<u8>, (Vec<u8>, Vec<u8>)>,
}

impl Registry {
    #[allow(dead_code)]
    pub(in crate::engine::scripting) fn function_flags(&self, name: &[u8]) -> Option<u8> {
        let (library, function) = self.owners.get(&name.to_ascii_lowercase())?;
        Some(self.libraries[library].staged.functions[function].flags)
    }
    pub fn call(
        &mut self,
        args: &[&[u8]],
        cluster: bool,
        limits: super::super::limits::Limits<'_>,
        dispatch: impl FnMut(&[&[u8]]) -> Reply,
    ) -> Result<Reply, super::super::limits::Error> {
        let prepared = match self.prepare(args, cluster) {
            Ok(prepared) => prepared,
            Err(error) => return Ok(error),
        };
        self.runtime
            .as_mut()
            .expect("published registry has a runtime")
            .run_function(
                (prepared.callback, prepared.name.into()),
                prepared.keys,
                prepared.args,
                limits,
                prepared.read_only,
                dispatch,
            )
    }

    pub fn dump(&self) -> Vec<u8> {
        super::dump::encode(
            self.libraries
                .values()
                .map(|library| library.source.as_slice()),
        )
    }

    pub fn sources(&self) -> Vec<StoredLibrary> {
        self.libraries
            .iter()
            .map(|(name, library)| StoredLibrary {
                name: name.clone(),
                source: library.source.clone(),
            })
            .collect()
    }

    /// Recover an entire stored catalog into a fresh VM. Keep the live catalog
    /// and its upvalues intact until every row has compiled and been validated.
    /// This internal storage operation is not the Redis FUNCTION RESTORE parser.
    pub fn recover(&mut self, stored: &[StoredLibrary]) -> mlua::Result<Result<(), Reply>> {
        let mut recovered = Self::new()?;
        for library in stored {
            let args = [b"FUNCTION".as_slice(), b"LOAD", library.source.as_slice()];
            let load = match Load::parse(&args) {
                Ok(load) => load,
                Err(error) => return Ok(Err(error)),
            };
            if load.name != library.name {
                return Ok(Err(error(
                    b"Stored library name does not match source metadata",
                )));
            }
            match recovered.load(&args, |_, _| Ok(()))? {
                Reply::Bulk(Some(_)) => {}
                failure => return Ok(Err(failure)),
            }
        }
        *self = recovered;
        Ok(Ok(()))
    }

    pub fn new() -> mlua::Result<Self> {
        let lua = super::super::sandbox::new()?;
        let runtime = super::super::runtime::Runtime::for_functions(lua.clone())?;
        Ok(Self {
            function_count: 0,
            lua,
            runtime: Some(runtime),
            libraries: BTreeMap::new(),
            owners: BTreeMap::new(),
        })
    }

    /// The caller admits the library source to its durable mutation stream.
    /// Nothing in the registry changes when compilation, collision validation,
    /// or admission fails. Admission is called exactly once on a valid load.
    pub fn load(
        &mut self,
        args: &[&[u8]],
        admit: impl FnOnce(&[u8], &[u8]) -> Result<(), Reply>,
    ) -> mlua::Result<Reply> {
        self.load_with_timeout(args, admit, Some(std::time::Duration::from_millis(500)))
    }

    fn load_with_timeout(
        &mut self,
        args: &[&[u8]],
        admit: impl FnOnce(&[u8], &[u8]) -> Result<(), Reply>,
        timeout: Option<std::time::Duration>,
    ) -> mlua::Result<Reply> {
        let load = match Load::parse(args) {
            Ok(load) => load,
            Err(error) => return Ok(error),
        };
        if self.libraries.contains_key(&load.name) && !load.replace {
            return Ok(error(
                format!(
                    "Library '{}' already exists",
                    String::from_utf8_lossy(&load.name)
                )
                .as_bytes(),
            ));
        }
        let staged = match loader::stage_with_timeout(&self.lua, &load, timeout)? {
            Ok(staged) => staged,
            Err(error) => return Ok(error),
        };
        for (name, function) in &staged.functions {
            if self
                .owners
                .get(&name.to_ascii_lowercase())
                .is_some_and(|(owner, _)| owner != &load.name)
            {
                return Ok(error(
                    format!(
                        "Function {} already exists",
                        String::from_utf8_lossy(&function.name)
                    )
                    .as_bytes(),
                ));
            }
        }
        // Allocate the retained source before admitting it. The Lua state is
        // still private and no previous library has been unlinked.
        let source = load.source.to_vec();
        staged.lookup.raw_set(1, self.lua.globals())?;
        if let Err(error) = admit(&load.name, &source) {
            return Ok(error);
        }
        self.unlink(&load.name);
        for name in staged.functions.keys() {
            // Redis retains both spellings within one library, but only one
            // occupies its case-insensitive dispatch index. Which spelling wins
            // in Redis depends on hash iteration order, not a public guarantee.
            self.owners
                .entry(name.to_ascii_lowercase())
                .or_insert_with(|| (load.name.clone(), name.clone()));
        }
        self.function_count += staged.functions.len();
        self.libraries
            .insert(load.name.clone(), Library { source, staged });
        Ok(Reply::Bulk(Some(load.name)))
    }

    fn unlink(&mut self, name: &[u8]) {
        if let Some(library) = self.libraries.remove(name) {
            self.function_count -= library.staged.functions.len();
            for name in library.staged.functions.keys() {
                self.owners.remove(&name.to_ascii_lowercase());
            }
        }
    }

    pub fn delete(&mut self, name: &[u8], admit: impl FnOnce(&[u8]) -> Result<(), Reply>) -> Reply {
        if !self.libraries.contains_key(name) {
            return error(b"Library not found");
        }
        if let Err(error) = admit(name) {
            return error;
        }
        self.unlink(name);
        Reply::Simple("OK")
    }

    pub fn clear(&mut self, admit: impl FnOnce() -> Result<(), Reply>) -> Reply {
        if let Err(error) = admit() {
            return error;
        }
        self.owners.clear();
        self.libraries.clear();
        self.function_count = 0;
        Reply::Simple("OK")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn recovery_restores_sources_and_resets_ephemeral_upvalues() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<StoredLibrary>();
        let mut original = Registry::new().unwrap();
        let source = b"#!lua name=lib\nlocal n=10; redis.register_function('f',function() n=n+1; return n end)";
        original
            .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
            .unwrap();
        assert_eq!(call(&original, b"f"), 11);
        assert_eq!(call(&original, b"f"), 12);
        let stored = original.sources();
        assert_eq!(
            super::super::dump::decode(&original.dump()).unwrap(),
            stored
                .iter()
                .map(|library| library.source.clone())
                .collect::<Vec<_>>()
        );
        drop(original);
        let mut recovered = Registry::new().unwrap();
        recovered.recover(&stored).unwrap().unwrap();
        assert_eq!(recovered.sources(), stored);
        assert_eq!(call(&recovered, b"F"), 11);
        recovered.recover(&[]).unwrap().unwrap();
        assert!(recovered.sources().is_empty());
        assert!(recovered.owners.is_empty());
    }

    #[test]
    fn corrupt_recovery_keeps_live_callbacks_and_source_catalog() {
        let mut registry = Registry::new().unwrap();
        let source = b"#!lua name=lib\nlocal n=0; redis.register_function('f',function() n=n+1; return n end)";
        registry
            .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
            .unwrap();
        let stored = registry.sources();
        let row = |name: &[u8], source: &[u8]| StoredLibrary {
            name: name.to_vec(),
            source: source.to_vec(),
        };
        let cases = [
            vec![stored[0].clone(), stored[0].clone()],
            vec![
                stored[0].clone(),
                row(b"bad", b"#!lua name=bad\ninvalid lua"),
            ],
            vec![row(b"wrong", source)],
            vec![
                stored[0].clone(),
                row(
                    b"other",
                    b"#!lua name=other\nredis.register_function('F',function() end)",
                ),
            ],
            vec![
                stored[0].clone(),
                row(b"empty", b"#!lua name=empty\nreturn 1"),
            ],
        ];
        for (index, rows) in cases.iter().enumerate() {
            assert!(registry.recover(rows).unwrap().is_err());
            assert_eq!(registry.sources(), stored);
            assert_eq!(call(&registry, b"f"), index as i64 + 1);
            snapshot(&registry);
        }
        registry.recover(&stored).unwrap().unwrap();
        assert_eq!(call(&registry, b"f"), 1);
    }

    fn call(registry: &Registry, name: &[u8]) -> i64 {
        let key = name.to_ascii_lowercase();
        let name = key.as_slice();
        let (owner, function) = &registry.owners[name];
        registry.libraries[owner].staged.functions[function]
            .callback
            .call(())
            .unwrap()
    }
    fn snapshot(registry: &Registry) -> serde_json::Value {
        assert_eq!(
            registry.function_count,
            registry
                .libraries
                .values()
                .map(|library| library.staged.functions.len())
                .sum::<usize>()
        );
        let mut expected = BTreeMap::new();
        for (owner, library) in &registry.libraries {
            for name in library.staged.functions.keys() {
                expected
                    .entry(name.to_ascii_lowercase())
                    .or_insert_with(|| (owner.clone(), name.clone()));
            }
        }
        assert_eq!(
            registry.owners, expected,
            "function index must exactly match live libraries"
        );
        serde_json::Value::Array(registry.libraries.iter().map(|(name, library)| serde_json::json!({
            "name": String::from_utf8_lossy(name), "source":String::from_utf8_lossy(&library.source),
            "functions":library.staged.functions.values().map(|function|String::from_utf8_lossy(&function.name)).collect::<Vec<_>>()
        })).collect())
    }
    #[test]
    fn replacement_and_deletion_match_native_preserving_upvalues() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../function-input-fixtures.json")).unwrap();
        let cases = fixture["registry"].as_array().unwrap();
        assert_eq!(cases.len(), 26);
        let mut registry = Registry::new().unwrap();
        for case in cases {
            let args: Vec<&[u8]> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().as_bytes())
                .collect();
            let reply = match args.as_slice() {
                [b"FCALL", name, b"0"] => Reply::Integer(call(&registry, name)),
                [b"FUNCTION", b"DELETE", name] => registry.delete(name, |_| Ok(())),
                [b"FUNCTION", b"FLUSH"] => registry.clear(|| Ok(())),
                _ => registry.load(&args, |_, _| Ok(())).unwrap(),
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
            assert_eq!(snapshot(&registry), case["state"], "{case}");
        }
    }

    #[test]
    fn case_variants_share_dispatch_without_losing_library_metadata() {
        let mut registry = Registry::new().unwrap();
        let source = b"#!lua name=variants\nredis.register_function('f',function() return 42 end); redis.register_function('F',function() return 42 end)";
        assert!(matches!(
            registry
                .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
                .unwrap(),
            Reply::Bulk(Some(_))
        ));
        assert_eq!(
            registry.libraries[b"variants".as_slice()]
                .staged
                .functions
                .len(),
            2
        );
        assert_eq!(registry.owners.len(), 1);
        assert_eq!(call(&registry, b"f"), 42);
        assert_eq!(call(&registry, b"F"), 42);
        snapshot(&registry);
        registry.delete(b"variants", |_| Ok(()));
        assert!(registry.owners.is_empty());
        assert!(registry.libraries.is_empty());
    }

    #[test]
    fn admission_failure_preserves_libraries_and_never_retries_loading() {
        let mut registry = Registry::new().unwrap();
        let original=b"#!lua name=lib\nlocal n=0; redis.register_function('f',function() n=n+1; return n end)";
        registry
            .load(&[b"FUNCTION", b"LOAD", original], |_, _| Ok(()))
            .unwrap();
        assert_eq!(call(&registry, b"f"), 1);
        let before = snapshot(&registry);
        let replacement = b"#!lua name=lib\nredis.register_function('g',function() return 99 end)";
        let mut admissions = 0;
        let reply = registry
            .load(
                &[b"FUNCTION", b"LOAD", b"REPLACE", replacement],
                |name, source| {
                    admissions += 1;
                    assert_eq!(name, b"lib");
                    assert_eq!(source, replacement);
                    Err(Reply::Error("MISCONF test admission failure"))
                },
            )
            .unwrap();
        assert!(matches!(
            reply,
            Reply::Error("MISCONF test admission failure")
        ));
        assert_eq!(admissions, 1);
        assert_eq!(snapshot(&registry), before);
        assert_eq!(call(&registry, b"f"), 2);
        registry.delete(b"lib", |_| Err(Reply::Error("MISCONF test")));
        registry.clear(|| Err(Reply::Error("MISCONF test")));
        assert_eq!(snapshot(&registry), before);
        assert_eq!(call(&registry, b"f"), 3);
        registry
            .load(&[b"FUNCTION", b"LOAD", original], |_, _| {
                panic!("duplicate must not reach admission")
            })
            .unwrap();
        registry
            .load(
                &[b"FUNCTION", b"LOAD", b"REPLACE", b"#!lua name=lib\ninvalid"],
                |_, _| panic!("compile failure must not reach admission"),
            )
            .unwrap();
        assert_eq!(snapshot(&registry), before);
    }
}
