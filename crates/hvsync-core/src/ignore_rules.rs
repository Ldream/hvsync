use anyhow::Result;
use hvsync_protocol::IgnorePreset;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use std::path::Path;

/// Mandatory internal rules that must NEVER be synced across Host/VM.
const MANDATORY_IGNORES: &[&str] = &[
    ".git/*.lock",
    ".git/**/*.lock",
    "*.hvsync.tmp",
    ".*.hvsync.tmp",
    ".hvsync-state.bin",
];

/// High-performance ignore matcher supporting `.gitignore` syntax and `!whitelist` overrides.
pub struct IgnoreMatcher {
    gitignore: Gitignore,
    /// Directory names that can be fast-pruned in O(1) without running full glob matching
    /// (only populated when no `!` whitelist rule could re-include files inside them).
    fast_prune_dirs: Vec<String>,
    /// Whether any negation (`!`) rule is active.
    has_negations: bool,
}

impl IgnoreMatcher {
    pub fn build(presets: &[IgnorePreset], custom_ignores: &[String]) -> Result<Self> {
        let mut builder = GitignoreBuilder::new("");
        let mut raw_rules: Vec<String> = Vec::new();

        for rule in MANDATORY_IGNORES {
            builder.add_line(None, rule)?;
            raw_rules.push((*rule).to_string());
        }

        let has_firmware_allow = presets.contains(&IgnorePreset::EmbeddedFirmwareAllow);

        for preset in presets {
            if *preset == IgnorePreset::Embedded && has_firmware_allow {
                // When firmware whitelist is active, ignore everything inside build/ using `build/**`
                // so `!build/**/` + `!build/**/*.bin` can selectively re-include firmware artifacts.
                for pat in preset.patterns() {
                    let adjusted = if *pat == "build/" { "build/**" } else { *pat };
                    builder.add_line(None, adjusted)?;
                    raw_rules.push(adjusted.to_string());
                }
            } else {
                for pat in preset.patterns() {
                    builder.add_line(None, pat)?;
                    raw_rules.push((*pat).to_string());
                }
            }
        }

        for line in custom_ignores {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            builder.add_line(None, trimmed)?;
            raw_rules.push(trimmed.to_string());
        }

        let has_negations = raw_rules.iter().any(|r| r.starts_with('!'));

        // Identify simple directory-only rules (e.g. "target/", "node_modules/") that have no
        // negation pattern referencing them, enabling O(1) path component rejection during heavy builds.
        let negation_lines: Vec<String> = raw_rules
            .iter()
            .filter(|r| r.starts_with('!'))
            .map(|r| r.to_lowercase())
            .collect();

        let mut fast_prune_dirs = Vec::new();
        for rule in &raw_rules {
            if rule.starts_with('!') || rule.contains('*') || rule.contains('?') {
                continue;
            }
            if let Some(dir_name) = rule.strip_suffix('/') {
                if !dir_name.is_empty() && !dir_name.contains('/') {
                    let lower = dir_name.to_lowercase();
                    let referenced_by_neg = negation_lines.iter().any(|n| n.contains(&lower));
                    if !referenced_by_neg && !fast_prune_dirs.contains(&lower) {
                        fast_prune_dirs.push(lower);
                    }
                }
            }
        }

        let gitignore = builder.build()?;
        Ok(Self {
            gitignore,
            fast_prune_dirs,
            has_negations,
        })
    }

    /// Returns `true` if the forward-slash relative path should be ignored.
    pub fn is_ignored(&self, rel_path: &str, is_dir: bool) -> bool {
        if rel_path.is_empty() {
            return false;
        }

        // Fast-path: check mandatory temp/lock suffixes immediately.
        if rel_path.ends_with(".hvsync.tmp") {
            return true;
        }
        if rel_path.starts_with(".git/") && rel_path.ends_with(".lock") {
            return true;
        }

        if self.has_negations {
            // Explicit `!` whitelist always takes precedence over fast-prune rules.
            if matches!(
                self.gitignore.matched(Path::new(rel_path), is_dir),
                ignore::Match::Whitelist(_)
            ) {
                return false;
            }
        }

        // Ultra-fast O(1) component check for heavy build dirs (target, node_modules, .venv, ...).
        if !self.fast_prune_dirs.is_empty() {
            for comp in rel_path.split('/') {
                let lower = comp.to_lowercase();
                if self.fast_prune_dirs.iter().any(|d| d == &lower) {
                    return true;
                }
            }
        }

        let path = Path::new(rel_path);
        if self.has_negations {
            // When negations exist, check exact match first so `!build/**/*.bin` overrides `build/**`,
            // then fall back to parent directory match if exact match returned None.
            match self.gitignore.matched(path, is_dir) {
                ignore::Match::Ignore(_) => true,
                ignore::Match::Whitelist(_) => false,
                ignore::Match::None => self
                    .gitignore
                    .matched_path_or_any_parents(path, is_dir)
                    .is_ignore(),
            }
        } else {
            self.gitignore
                .matched_path_or_any_parents(path, is_dir)
                .is_ignore()
        }
    }

    /// Returns `true` if a directory can be completely skipped during recursive walk.
    pub fn can_prune_dir(&self, rel_dir: &str) -> bool {
        if rel_dir.is_empty() {
            return false;
        }
        if self.has_negations {
            match self.gitignore.matched(Path::new(rel_dir), true) {
                ignore::Match::Whitelist(_) => return false,
                ignore::Match::Ignore(_) => return true,
                ignore::Match::None => {}
            }
        }
        if !self.fast_prune_dirs.is_empty() {
            for comp in rel_dir.split('/') {
                let lower = comp.to_lowercase();
                if self.fast_prune_dirs.iter().any(|d| d == &lower) {
                    return true;
                }
            }
        }
        if self.has_negations {
            false
        } else {
            self.gitignore
                .matched_path_or_any_parents(Path::new(rel_dir), true)
                .is_ignore()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_prunes_rust_target_and_git_locks() {
        let m = IgnoreMatcher::build(&[IgnorePreset::Rust, IgnorePreset::Node], &[]).unwrap();
        assert!(m.is_ignored("target/debug/deps/foo.rlib", false));
        assert!(m.can_prune_dir("target"));
        assert!(m.is_ignored("web/node_modules/react/index.js", false));
        assert!(m.is_ignored(".git/index.lock", false));
        assert!(m.is_ignored(".git/refs/heads/main.lock", false));
        assert!(!m.is_ignored(".git/HEAD", false));
        assert!(!m.is_ignored("src/main.rs", false));
    }

    #[test]
    fn embedded_firmware_whitelist_works() {
        let m = IgnoreMatcher::build(
            &[IgnorePreset::Embedded, IgnorePreset::EmbeddedFirmwareAllow],
            &[],
        )
        .unwrap();
        assert!(!m.can_prune_dir("build"));
        assert!(!m.can_prune_dir("build/release"));
        assert!(m.is_ignored("build/release/main.o", false));
        assert!(m.is_ignored("build/release/main.d", false));
        assert!(!m.is_ignored("build/release/firmware.bin", false));
        assert!(!m.is_ignored("build/firmware.hex", false));
        assert!(!m.is_ignored("build/sub/app.elf", false));
    }
}
