//! VM-local compiled functions. Source-cache identities keep speculative entries
//! and flush generations separate without putting Lua handles in engine state.
use super::{request::Prepared, Cache as SourceCache};
use crate::engine::Bytes;
use mlua::{Function, Lua};
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
};
struct Entry {
    identity: Weak<()>,
    function: Function,
}
#[derive(Default)]
pub(super) struct Cache {
    generation: Weak<()>,
    functions: HashMap<Bytes, Entry>,
    #[cfg(test)]
    pub compilations: usize,
}
impl Cache {
    fn generation(&mut self, generation: &Arc<()>) {
        let generation = Arc::downgrade(generation);
        if !self.generation.ptr_eq(&generation) {
            self.functions.clear();
            self.generation = generation;
        }
    }
    pub fn synchronize(&mut self, source: &SourceCache) {
        self.generation(&source.generation);
    }
    pub fn get(&mut self, lua: &Lua, request: &Prepared<'_>) -> mlua::Result<Function> {
        self.generation(&request.generation);
        let identity = Arc::downgrade(&request.identity);
        if let Some(entry) = self.functions.get(&request.sha) {
            if entry.identity.ptr_eq(&identity) {
                return Ok(entry.function.clone());
            }
        }
        // A rolled-back transaction can leave compiled functions whose source
        // entries no longer exist. Prune on misses, keeping cache hits O(1).
        self.functions
            .retain(|_, entry| entry.identity.strong_count() != 0);
        let function = lua
            .load(request.source())
            .set_name("@user_script")
            .set_mode(mlua::chunk::ChunkMode::Text)
            .into_function()?;
        self.functions.insert(
            request.sha.clone(),
            Entry {
                identity,
                function: function.clone(),
            },
        );
        #[cfg(test)]
        {
            self.compilations += 1;
        }
        Ok(function)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        scripting::{request::prepare, sandbox},
        Engine,
    };
    #[test]
    fn functions_are_reused_and_flush_preserves_vm_random_state() {
        let lua = sandbox::new().unwrap();
        sandbox::seal(&lua).unwrap();
        let reference = sandbox::new().unwrap();
        sandbox::seal(&reference).unwrap();
        let mut engine = Engine::new(1024 * 1024);
        let mut compiled = Cache::default();
        let body: &[u8] = b"return math.random()";
        let args: &[&[u8]] = &[b"EVAL", body, b"0"];
        let request = prepare(&mut engine.scripts, args, false).unwrap();
        let first = compiled.get(&lua, &request).unwrap();
        let sha_args: &[&[u8]] = &[b"EVALSHA", &request.sha, b"0"];
        let by_sha = prepare(&mut engine.scripts, sha_args, false).unwrap();
        assert_eq!(
            first.to_pointer(),
            compiled.get(&lua, &by_sha).unwrap().to_pointer()
        );
        assert_eq!(compiled.compilations, 1);
        assert_eq!(
            first.call::<f64>(()).unwrap(),
            reference.load(body).eval::<f64>().unwrap()
        );
        engine.execute(&[b"SCRIPT", b"FLUSH"], 1000, |_| true);
        compiled.synchronize(&engine.scripts);
        assert!(compiled.functions.is_empty());
        let request = prepare(&mut engine.scripts, args, false).unwrap();
        let second = compiled.get(&lua, &request).unwrap();
        assert_ne!(first.to_pointer(), second.to_pointer());
        assert_eq!(compiled.compilations, 2);
        assert_eq!(
            second.call::<f64>(()).unwrap(),
            reference.load(body).eval::<f64>().unwrap()
        );
    }
    #[test]
    fn rollback_invalidates_speculative_functions_without_retaining_source_entries() {
        let lua = sandbox::new().unwrap();
        sandbox::seal(&lua).unwrap();
        let mut engine = Engine::new(1024 * 1024);
        let mut compiled = Cache::default();
        let rejected = engine.transact(
            |engine, admit| {
                let args: &[&[u8]] = &[b"EVAL", b"return 1", b"0"];
                let request = prepare(&mut engine.scripts, args, false).unwrap();
                compiled.get(&lua, &request).unwrap();
                vec![engine.execute(&[b"SET", b"key", b"value"], 1000, &mut *admit)]
            },
            |_| false,
        );
        assert!(rejected.is_err());
        assert!(engine.scripts.scripts.is_empty());
        let args: &[&[u8]] = &[b"EVAL", b"return 2", b"0"];
        let request = prepare(&mut engine.scripts, args, false).unwrap();
        compiled.get(&lua, &request).unwrap();
        assert_eq!(compiled.functions.len(), 1);
        assert_eq!(compiled.compilations, 2);
        // A speculative FLUSH changes generation, then rollback restores it.
        assert!(engine
            .transact(
                |engine, admit| {
                    engine.execute(&[b"SCRIPT", b"FLUSH"], 1000, &mut *admit);
                    compiled.synchronize(&engine.scripts);
                    assert!(compiled.functions.is_empty());
                    vec![engine.execute(&[b"SET", b"key", b"value"], 1000, &mut *admit)]
                },
                |_| false
            )
            .is_err());
        let restored = prepare(&mut engine.scripts, args, false).unwrap();
        assert_eq!(
            compiled
                .get(&lua, &restored)
                .unwrap()
                .call::<i64>(())
                .unwrap(),
            2
        );
        assert_eq!(compiled.compilations, 3);
    }
    #[test]
    fn failed_compilation_is_not_cached_and_existing_functions_remain_usable() {
        let lua = sandbox::new().unwrap();
        sandbox::seal(&lua).unwrap();
        let mut source = SourceCache::default();
        let mut compiled = Cache::default();
        let args: &[&[u8]] = &[b"EVAL", b"return 42", b"0"];
        let request = prepare(&mut source, args, false).unwrap();
        let first = compiled.get(&lua, &request).unwrap();
        let body = format!("return '{}'", "x".repeat(65536));
        let large_args: &[&[u8]] = &[b"EVAL", body.as_bytes(), b"0"];
        let large = prepare(&mut source, large_args, false).unwrap();
        lua.gc_collect().unwrap();
        lua.set_memory_limit(lua.used_memory() + 4096).unwrap();
        assert!(compiled.get(&lua, &large).is_err());
        assert_eq!(compiled.functions.len(), 1);
        assert_eq!(compiled.compilations, 1);
        lua.set_memory_limit(16 * 1024 * 1024).unwrap();
        assert_eq!(
            compiled.get(&lua, &request).unwrap().to_pointer(),
            first.to_pointer()
        );
        assert_eq!(first.call::<i64>(()).unwrap(), 42);
        assert_eq!(
            compiled
                .get(&lua, &large)
                .unwrap()
                .call::<String>(())
                .unwrap()
                .len(),
            65536
        );
        assert_eq!(compiled.compilations, 2);
    }
}
