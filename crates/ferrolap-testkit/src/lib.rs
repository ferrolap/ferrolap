//! In-process helpers for later sqllogictest and client tests.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §8.2 (G-15 / P4).
//! TPC-H, SSB, and ClickBench query text is not stored in this repository.
//! Generate it at runtime into the gitignored `tests/generated` directory.

#![deny(missing_docs)]

use std::path::{Path, PathBuf};

use ferrolap_session::Engine;

/// Construct an embedded engine for tests.
pub fn open_engine() -> Engine {
    Engine::open()
}

/// Open a process-local SQL session on an embedded engine.
pub fn open_session(engine: &Engine) -> ferrolap_session::EmbeddedSession<'_> {
    engine.open_embedded_session()
}

/// Return the path for test inputs generated at runtime.
pub fn runtime_generated_dir(workspace_root: impl AsRef<Path>) -> PathBuf {
    workspace_root.as_ref().join("tests").join("generated")
}

/// Create the runtime-generated test input directory and return its path.
pub fn prepare_runtime_generated_dir(workspace_root: impl AsRef<Path>) -> std::io::Result<PathBuf> {
    let dir = runtime_generated_dir(workspace_root);
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_query_dir_is_gitignored() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let ignore = std::fs::read_to_string(root.join(".gitignore")).unwrap();
        assert!(
            ignore
                .lines()
                .any(|line| line.trim() == "/tests/generated/")
        );
        let dir = runtime_generated_dir(&root);
        assert!(dir.ends_with("tests/generated"));
        assert_eq!(open_engine().executor_name(), "datafusion");
    }
    #[test]
    fn embedded_sessions_have_distinct_ids() {
        let engine = open_engine();
        let first = open_session(&engine);
        let second = open_session(&engine);
        assert_ne!(first.id(), second.id());
    }
}
