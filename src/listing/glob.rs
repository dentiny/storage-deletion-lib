use globset::GlobBuilder;
use regex_automata::{
    Anchored, Input,
    dfa::{Automaton, dense},
    util::{primitives::StateID, syntax},
};

use crate::Result;

/// One anchored automaton for file matching and conservative directory pruning.
pub(super) struct SelectionGlob(dense::DFA<Vec<u32>>);

impl SelectionGlob {
    pub(super) fn new(pattern: &str) -> Result<Self> {
        let glob = GlobBuilder::new(pattern)
            .literal_separator(true)
            .backslash_escape(true)
            .build()?;
        let dfa = dense::Builder::new()
            .syntax(syntax::Config::new().utf8(false).dot_matches_new_line(true))
            .configure(dense::Config::new().dfa_size_limit(Some(10 * (1 << 20))))
            .build(glob.regex())?;
        Ok(Self(dfa))
    }

    fn state(&self, path: &str) -> StateID {
        let start = self
            .0
            .start_state_forward(&Input::new(path).anchored(Anchored::Yes))
            .expect("DFA supports anchored searches");
        path.bytes()
            .fold(start, |state, byte| self.0.next_state(state, byte))
    }

    pub(super) fn is_match(&self, path: &str) -> bool {
        self.0
            .is_match_state(self.0.next_eoi_state(self.state(path)))
    }

    /// `directory` is folder-relative and ends in `/`. Do not signal end of
    /// input: a descendant's path can still follow. Only a dead state proves
    /// no extension can match; keeping any other state cannot lose matches.
    pub(super) fn may_match_descendant(&self, directory: &str) -> bool {
        !self.0.is_dead_state(self.state(directory))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_prefixes_and_complete_files() -> Result<()> {
        for (pattern, directory, possible, file) in [
            ("a{1,2}*/**", "a10/run/", true, "a10/run/file"),
            ("a{1,2}*/**", "a3/", false, "a1/file"),
            ("logs/*/*.txt", "logs/a/", true, "logs/a/file.txt"),
            ("logs/*/*.txt", "logs/a/b/", false, "logs/a/file.txt"),
            ("**/*.txt", "any/deep/", true, "file.txt"),
            ("logs/*.txt", "logs/sub/", false, "logs/file.txt"),
            ("{x/**,y/[ab]/*.txt}", "y/c/", false, "y/a/x.txt"),
            (r"\[raw\]/*.txt", "[raw]/", true, "[raw]/x.txt"),
            ("模型/**/*.txt", "模型/子/", true, "模型/子/文.txt"),
            ("**", "line\nbreak/", true, "line\nbreak/a"),
        ] {
            let glob = SelectionGlob::new(pattern)?;
            assert_eq!(
                glob.may_match_descendant(directory),
                possible,
                "{pattern}: {directory}"
            );
            assert!(glob.is_match(file), "{pattern}: {file}");
            let reference = GlobBuilder::new(pattern)
                .literal_separator(true)
                .backslash_escape(true)
                .build()?
                .compile_matcher();
            for path in [
                file,
                directory,
                "unrelated.bin",
                "",
                "a/b.txt",
                "line\nbreak/a",
            ] {
                assert_eq!(
                    glob.is_match(path),
                    reference.is_match(path),
                    "{pattern}: {path}"
                );
            }
            for (index, _) in file.match_indices('/') {
                assert!(
                    glob.may_match_descendant(&file[..=index]),
                    "{pattern}: {file}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn generated_paths_agree_with_globset_and_keep_matching_ancestors() -> Result<()> {
        let components = [
            "a",
            "b",
            "x",
            "a.txt",
            "b.log",
            "模型",
            "line\nbreak",
            "[raw]",
            "a1",
        ];
        let mut paths = vec![String::new()];
        let mut level = vec![String::new()];
        for _ in 0..3 {
            level = level
                .iter()
                .flat_map(|parent| {
                    components.iter().map(move |name| {
                        if parent.is_empty() {
                            name.to_string()
                        } else {
                            format!("{parent}/{name}")
                        }
                    })
                })
                .collect();
            paths.extend(level.iter().cloned());
        }
        for pattern in [
            "",
            "*",
            "?",
            "**",
            "a",
            "a/**",
            "a/*",
            "a/*/*.txt",
            "a/**/x",
            "**/*.txt",
            "**/a/**",
            "{a,b}/**",
            "{a/**,b/*.log}",
            "{a,b/x}/**",
            "[ab]*/**",
            "[!a]*/**",
            "a[1-2]/**",
            r"\[raw\]/**",
            "模型/**",
            "**/模型/*",
            "line\nbreak/**",
            "**/{a.txt,b.log}",
            "**/a?",
            "a/**/b/**",
        ] {
            let glob = SelectionGlob::new(pattern)?;
            let reference = GlobBuilder::new(pattern)
                .literal_separator(true)
                .backslash_escape(true)
                .build()?
                .compile_matcher();
            for path in &paths {
                let matches = reference.is_match(path);
                assert_eq!(glob.is_match(path), matches, "{pattern:?}: {path:?}");
                if matches {
                    for (index, _) in path.match_indices('/') {
                        assert!(
                            glob.may_match_descendant(&path[..=index]),
                            "{pattern:?}: {path:?}"
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
