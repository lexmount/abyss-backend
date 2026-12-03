//! Literal targets from built-in tool schemas. Never interpret tool output as an outcome.

use super::{FileRequest, Operation};
use crate::usage::conversation::Entry;
use serde_json::Value;
use typed_path::Utf8WindowsPath;

pub(super) fn file_requests(agent: &str, platform: &str, entry: Entry) -> Vec<FileRequest> {
    if agent == "codex" && entry.name.as_deref() == Some("exec") {
        return match super::codex_exec::parse(&entry.text) {
            Some(super::codex_exec::Call::Command(args)) => {
                request_with_args(agent, platform, "exec_command".into(), &args)
                    .into_iter()
                    .collect()
            }
            Some(super::codex_exec::Call::Patch(patch)) => {
                patch_requests(&patch, platform).unwrap_or_default()
            }
            None => Vec::new(),
        };
    }
    if agent == "codex" && entry.name.as_deref() == Some("apply_patch") {
        return patch_requests(&entry.text, platform).unwrap_or_default();
    }
    file_request(agent, platform, entry).into_iter().collect()
}

/// Patch content lines carry a diff prefix. Only top-level file headers identify targets.
fn patch_requests(input: &str, platform: &str) -> Option<Vec<FileRequest>> {
    let mut lines = input.trim().lines();
    if lines.next().map(str::trim) != Some("*** Begin Patch")
        || lines.next_back().map(str::trim) != Some("*** End Patch")
    {
        return None;
    }
    let mut lines = lines.peekable();
    if let Some(environment) = lines
        .peek()
        .and_then(|line| line.trim().strip_prefix("*** Environment ID:"))
    {
        if environment.trim().is_empty() {
            return None;
        }
        lines.next();
    }
    let mut requests = Vec::new();
    while let Some(line) = lines.next() {
        let header = line.trim();
        if let Some(path) = header.strip_prefix("*** Add File: ") {
            requests.extend(patch_target(path, platform));
            while lines.next_if(|line| line.starts_with('+')).is_some() {}
        } else if let Some(path) = header.strip_prefix("*** Delete File: ") {
            requests.extend(patch_target(path, platform));
        } else {
            requests.extend(patch_target(
                header.strip_prefix("*** Update File: ")?,
                platform,
            ));
            if let Some(moved) = lines.next_if(|line| line.starts_with("*** Move to: ")) {
                requests.extend(patch_target(
                    moved.trim_end().strip_prefix("*** Move to: ")?,
                    platform,
                ));
            }
            // A blank line or a space-prefixed header inside a hunk is context.
            while lines
                .next_if(|line| {
                    line.is_empty()
                        || line.starts_with([' ', '+', '-'])
                        || line.starts_with("@@")
                        || line.trim_end() == "*** End of File"
                })
                .is_some()
            {}
        }
    }
    Some(requests)
}

fn patch_target(path: &str, platform: &str) -> Option<FileRequest> {
    platform_file_path(path, platform).then(|| FileRequest {
        operation: Operation::Write,
        path: path.to_owned(),
        tool: "apply_patch".to_owned(),
    })
}

fn file_request(agent: &str, platform: &str, entry: Entry) -> Option<FileRequest> {
    let tool = entry.name?;
    let args: Value = serde_json::from_str(&entry.text).ok()?;
    request_with_args(agent, platform, tool, &args)
}

fn request_with_args(
    agent: &str,
    platform: &str,
    tool: String,
    args: &Value,
) -> Option<FileRequest> {
    let path = |key: &str| {
        args.get(key)?
            .as_str()
            .filter(|p| platform_file_path(p, platform))
            .map(str::to_owned)
    };
    let (operation, path) = match (agent, tool.as_str()) {
        ("claude-code" | "claude-cli", "Read") | ("deepseek-harness", "read" | "read_image") => {
            (Operation::Read, path("file_path")?)
        }
        ("claude-code" | "claude-cli", "Write" | "Edit")
        | ("deepseek-harness", "write" | "edit") => (Operation::Write, path("file_path")?),
        ("hermes", "read_file") => (Operation::Read, path("path")?),
        ("hermes", "write_file") => (Operation::Write, path("path")?),
        ("codex", "exec_command")
            if posix_platform(platform)
                && args.get("shell").is_none_or(|shell| {
                    shell.as_str().is_some_and(|s| {
                        matches!(s.rsplit('/').next(), Some("sh" | "bash" | "zsh"))
                    })
                }) =>
        {
            let workdir = args
                .get("workdir")
                .and_then(Value::as_str)
                .filter(|dir| dir.starts_with('/') && !dir.chars().any(char::is_control));
            shell_request(args.get("cmd")?.as_str()?, workdir)?
        }
        ("claude-code" | "claude-cli", "Bash") if posix_platform(platform) => {
            shell_request(args.get("command")?.as_str()?, None)?
        }
        _ => return None,
    };
    Some(FileRequest {
        tool,
        operation,
        path,
    })
}

/// Validate the last component using the observed platform's path syntax.
/// Preserve the supplied spelling, including literal backslashes on POSIX.
fn platform_file_path(path: &str, platform: &str) -> bool {
    if path.trim().is_empty() || path.chars().any(char::is_control) {
        return false;
    }
    let windows = platform.eq_ignore_ascii_case("windows");
    let last = path.rsplit(|c| c == '/' || (windows && c == '\\')).next();
    !matches!(last, Some("" | "." | ".."))
        && (!windows || Utf8WindowsPath::new(path).file_name().is_some())
}

fn posix_platform(platform: &str) -> bool {
    matches!(platform, "linux" | "macos" | "darwin")
}

/// Recognize only simple literal commands. Quoting may group spaces, while expansion,
/// redirection, command composition and shell control characters are outside this grammar.
fn shell_request(command: &str, workdir: Option<&str>) -> Option<(Operation, String)> {
    if !command
        .chars()
        .all(|c| c.is_alphanumeric() || " /._-'\"".contains(c))
    {
        return None;
    }
    let words = shlex::split(command)?;
    let (program, args) = words.split_first()?;
    let name = program
        .strip_prefix("/usr/bin/")
        .or_else(|| program.strip_prefix("/bin/"))
        .unwrap_or(program);
    let operand = || {
        args.first()
            .filter(|s| platform_file_path(s, "posix") && !s.starts_with('-'))
            .cloned()
    };
    let (operation, target) = match name {
        "cat" => {
            let target = operand()?;
            (args.len() == 1).then_some((Operation::Read, target))
        }
        "sh" | "bash" | "python" | "python3" => Some((Operation::Execute, operand()?)),
        "node" => {
            let target = operand()?;
            [".js", ".mjs", ".cjs"]
                .iter()
                .any(|ext| target.ends_with(ext))
                .then_some((Operation::Execute, target))
        }
        _ if program.contains('/') && platform_file_path(program, "posix") => {
            Some((Operation::Execute, program.clone()))
        }
        _ => None,
    }?;
    // sh and bash may find a bare script name on PATH outside the supplied workdir.
    let search_path = matches!(name, "sh" | "bash") && !target.contains('/');
    let path = match workdir {
        Some(dir) if !target.starts_with('/') && !search_path => {
            format!("{}/{target}", dir.trim_end_matches('/'))
        }
        _ => target,
    };
    Some((operation, path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn codex_cli_code_mode_requires_an_entire_literal_call() {
        let rows = |agent, source| {
            let entry =
                serde_json::from_value(json!({"role":"tool_call","name":"exec","text":source}))
                    .unwrap();
            serde_json::to_value(file_requests(agent, "macos", entry)).unwrap()
        };
        for (code, tool, op, path) in [
            (
                r#"text(await tools.exec_command({cmd:"cat input.txt"}))"#,
                "exec_command",
                "read",
                "input.txt",
            ),
            (
                r#"text(await tools.apply_patch("*** Begin Patch\n*** Add File: output.txt\n+example\n*** End Patch"))"#,
                "apply_patch",
                "write",
                "output.txt",
            ),
            (
                r#"text(await tools.exec_command({cmd:"python3 check.py"}))"#,
                "exec_command",
                "execute",
                "check.py",
            ),
            (
                "await tools.exec_command( { 'cmd': 'cat hello', workdir: '/tmp', max_output_tokens: 75, } );",
                "exec_command",
                "read",
                "/tmp/hello",
            ),
            (
                "text(await tools.apply_patch(`*** Begin Patch\n*** Delete File: old.txt\n*** End Patch`))",
                "apply_patch",
                "write",
                "old.txt",
            ),
        ] {
            assert_eq!(
                rows("codex", code),
                json!([{"tool":tool,"operation":op,"path":path}])
            );
            assert_eq!(rows("claude-code", code), json!([]));
        }
        for code in [
            r#"if (false) text(await tools.exec_command({cmd:"cat hidden"}))"#,
            r#"text("await tools.exec_command({cmd:'cat hidden'})")"#,
            r#"text(awaittools.exec_command({cmd:"cat hidden"}))"#,
            "text(await tools.exec_command({cmd:`cat ${name}`}))",
            r#"text(await tools.exec_command({cmd:"cat hidden",...overrides}))"#,
            r#"text(await tools.exec_command({cmd:"cat hidden",cmd:other}))"#,
            r#"text(await tools.exec_command({cmd:"cat " + target}))"#,
            r#"text(await tools.exec_command({cmd:"cat hidden"})); other()"#,
            r#"text(await tools.exec_command({cmd:"cat a | cat"}))"#,
        ] {
            assert_eq!(rows("codex", code), json!([]), "{code}");
        }
    }

    fn extract(agent: &str, name: &str, args: &Value) -> Option<Value> {
        let entry =
            serde_json::from_value(json!({"role":"tool_call","name":name,"text":args.to_string()}))
                .unwrap();
        file_request(agent, "linux", entry).map(|request| serde_json::to_value(request).unwrap())
    }

    #[test]
    fn relative_script_targets_keep_the_explicit_working_directory() {
        for (dir, script, expected) in [
            ("/first", "job.py", "/first/job.py"),
            ("/second/", "job.py", "/second/job.py"),
            ("/", "job.py", "/job.py"),
            ("/first", "/other/job.py", "/other/job.py"),
            ("relative", "job.py", "job.py"),
        ] {
            let request = extract(
                "codex",
                "exec_command",
                &json!({"cmd":format!("python3 {script}"),"workdir":dir}),
            )
            .unwrap();
            assert_eq!(request["path"], expected);
        }
    }

    #[test]
    fn shell_script_search_preserves_ambiguous_bare_names() {
        for shell in [
            "sh",
            "bash",
            "/bin/sh",
            "/bin/bash",
            "/usr/bin/sh",
            "/usr/bin/bash",
        ] {
            assert_eq!(
                shell_request(&format!("{shell} job.sh"), Some("/project"))
                    .unwrap()
                    .1,
                "job.sh"
            );
            assert_eq!(
                shell_request(&format!("{shell} ./job.sh"), Some("/project"))
                    .unwrap()
                    .1,
                "/project/./job.sh"
            );
        }
    }

    #[test]
    fn patch_headers_locate_writes_without_treating_file_content_as_targets() {
        let patch = "*** Begin Patch\n*** Environment ID: local\n*** Add File: src/one.rs   \n+*** Add File: not-a-target\n*** Update File: old.txt\n*** Move to: next  file.txt   \n@@\n-a\n\n *** Add File: context-only\n+b\n*** End Patch";
        let requests = patch_requests(patch, "linux").unwrap();
        assert_eq!(
            requests.iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
            ["src/one.rs", "old.txt", "next  file.txt"]
        );
        assert!(patch_requests("*** Begin Patch\n*** Add File: unfinished", "linux").is_none());
    }

    #[test]
    fn directories_do_not_discard_sibling_file_requests() {
        let patch = "*** Begin Patch\n*** Add File: known.txt\n+data\n*** Delete File: cache/\n*** End Patch";
        let requests = patch_requests(patch, "linux").unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].path, "known.txt");
        for root in ["C:", r"\\nas\team", "//nas/team", r"\\?\UNC\nas\team"] {
            assert!(!platform_file_path(root, "windows"), "{root}");
        }
        for file in ["C:notes.txt", r"\\nas\team\notes.txt"] {
            assert!(platform_file_path(file, "windows"), "{file}");
        }
        for path in [r"/tmp/name\", r"/tmp/name\.", r"/tmp/name\.."] {
            assert!(platform_file_path(path, "linux"));
            assert!(!platform_file_path(path, "windows"));
        }
    }

    #[test]
    fn harness_and_tool_define_the_argument_schema() {
        for (agent, tool, args, op, path) in [
            (
                "claude-code",
                "Read",
                json!({"file_path":"C:\\Program Files\\a.txt"}),
                "read",
                "C:\\Program Files\\a.txt",
            ),
            (
                "deepseek-harness",
                "edit",
                json!({"file_path":"src/main.rs"}),
                "write",
                "src/main.rs",
            ),
            (
                "hermes",
                "write_file",
                json!({"path":"notes/a.txt","content":"hello"}),
                "write",
                "notes/a.txt",
            ),
            (
                "codex",
                "exec_command",
                json!({"cmd":"python3 'tools/check one.py' --verbose"}),
                "execute",
                "tools/check one.py",
            ),
            (
                "claude-code",
                "Bash",
                json!({"command":"./script.sh sample.txt"}),
                "execute",
                "./script.sh",
            ),
            (
                "codex",
                "exec_command",
                json!({"cmd":"scripts/check.sh input.txt","workdir":"/project"}),
                "execute",
                "/project/scripts/check.sh",
            ),
            (
                "claude-code",
                "Bash",
                json!({"command":"/usr/bin/node scripts/check.js"}),
                "execute",
                "scripts/check.js",
            ),
        ] {
            assert_eq!(
                extract(agent, tool, &args),
                Some(json!({"operation":op,"tool":tool,"path":path}))
            );
        }
        assert!(extract("other", "Read", &json!({"file_path":"/x"})).is_none());
        assert!(extract("claude-code", "Read", &json!({"path":"/x"})).is_none());
        assert!(
            extract(
                "codex",
                "exec_command",
                &json!({"cmd":"cat a","shell":"/usr/bin/pwsh"})
            )
            .is_none()
        );
        for cmd in [
            "echo ./script.sh",
            "python3 -c 'print(1)'",
            "cat $HOME/a",
            "cat a | head",
            "cat a\ncat b",
            "cat '",
            "python3 -",
            "/usr/bin/bash -c true",
            "/usr/bin/node --version",
            "python3 .",
            "python3 pkg/",
            "bash ../..",
            "cat src/.",
            "./scripts/..",
        ] {
            assert!(shell_request(cmd, None).is_none(), "{cmd}");
        }
    }
}
