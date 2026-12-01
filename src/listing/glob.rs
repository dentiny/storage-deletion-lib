use std::collections::HashSet;

use globset::GlobBuilder;
use regex_automata::{
    Anchored, Input,
    dfa::{Automaton, dense},
    util::{primitives::StateID, syntax},
};

use crate::Result;

/// One anchored automaton for file matching and conservative directory pruning.
pub(super) struct SelectionGlob(dense::DFA<Vec<u32>>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DirectoryMatch {
    /// No descendant can match.
    None,
    /// Descendants still need individual matching.
    Possible,
    /// Every descendant matches; children inherit this state.
    All,
}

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

    /// Classify a folder-relative directory prefix, including its trailing `/`
    /// (or the empty prefix for the scan root). Do not consume end of input.
    pub(super) fn match_directory(&self, directory: &str) -> DirectoryMatch {
        let state = self.state(directory);
        if self.0.is_dead_state(state) {
            DirectoryMatch::None
        } else if self.matches_all_extensions(state) {
            DirectoryMatch::All
        } else {
            DirectoryMatch::Possible
        }
    }

    /// Every state reachable through bytes must accept end of input. This
    /// proves that every suffix matches, including arbitrary deeper paths.
    /// Requiring even empty/invalid-path suffixes is conservative: uncertainty
    /// keeps normal matching instead of selecting extra files.
    fn matches_all_extensions(&self, state: StateID) -> bool {
        if !self.0.is_match_state(self.0.next_eoi_state(state)) {
            return false;
        }
        let mut seen = HashSet::from([state]);
        let mut pending = vec![state];
        while let Some(state) = pending.pop() {
            for byte in u8::MIN..=u8::MAX {
                let next = self.0.next_state(state, byte);
                if seen.insert(next) {
                    if !self.0.is_match_state(self.0.next_eoi_state(next)) {
                        return false;
                    }
                    pending.push(next);
                }
            }
        }
        true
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
                glob.match_directory(directory) != DirectoryMatch::None,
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
                    glob.match_directory(&file[..=index]) != DirectoryMatch::None,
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
                for (index, _) in path.match_indices('/') {
                    match glob.match_directory(&path[..=index]) {
                        DirectoryMatch::None => assert!(!matches, "{pattern:?}: {path:?}"),
                        DirectoryMatch::All => assert!(matches, "{pattern:?}: {path:?}"),
                        DirectoryMatch::Possible => {}
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn universal_subtrees_require_every_suffix_to_match() -> Result<()> {
        use DirectoryMatch::{All, None, Possible};
        for (pattern, directory, expected) in [
            ("*w3*/**", "3w3w/", All),
            ("*w3*", "3w3w/", None),
            ("*w3*/**/*.txt", "3w3w/", Possible),
            ("{a/**,b/*.txt}", "a/deep/", All),
            ("{a/**,b/*.txt}", "b/", Possible),
            ("{a/**,b/*.txt}", "b/deep/", None),
            ("logs/*", "logs/", Possible),
            ("**", "", All),
            ("模型/**", "模型/", All),
        ] {
            assert_eq!(
                SelectionGlob::new(pattern)?.match_directory(directory),
                expected,
                "{pattern:?}: {directory:?}"
            );
        }
        Ok(())
    }
}
