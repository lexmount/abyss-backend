//! Literal targets from built-in tool schemas. Never interpret tool output as an outcome.

use super::{FileRequest, Operation};
use crate::usage::conversation::Entry;
use serde_json::Value;

pub(super) fn file_requests(agent: &str, platform: &str, entry: Entry) -> Vec<FileRequest> {
    if agent == "codex" && entry.name.as_deref() == Some("apply_patch") {
        return patch_requests(&entry.text).unwrap_or_default();
    }
    file_request(agent, platform, entry).into_iter().collect()
}

/// Patch content lines carry a diff prefix. Only top-level file headers identify targets.
fn patch_requests(input: &str) -> Option<Vec<FileRequest>> {
    let mut lines = input.lines();
    if lines.next() != Some("*** Begin Patch") || lines.next_back() != Some("*** End Patch") {
        return None;
    }
    let mut requests = Vec::new();
    let mut may_move = false;
    for line in lines {
        let update = line.strip_prefix("*** Update File: ");
        let target = update
            .or_else(|| line.strip_prefix("*** Add File: "))
            .or_else(|| line.strip_prefix("*** Delete File: "))
            .or_else(|| {
                may_move
                    .then(|| line.strip_prefix("*** Move to: "))
                    .flatten()
            });
        may_move = update.is_some();
        if let Some(path) = target {
            if !file_path(path) {
                return None;
            }
            requests.push(FileRequest {
                operation: Operation::Write,
                path: path.to_owned(),
                tool: "apply_patch".to_owned(),
            });
        } else if requests.is_empty()
            || !(line.starts_with(['+', '-', ' '])
                || line.starts_with("@@")
                || line == "*** End of File")
        {
            return None;
        }
    }
    Some(requests)
}

fn file_request(agent: &str, platform: &str, entry: Entry) -> Option<FileRequest> {
    let tool = entry.name?;
    let args: Value = serde_json::from_str(&entry.text).ok()?;
    let path = |key: &str| {
        args.get(key)?
            .as_str()
            .filter(|p| file_path(p))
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
            let (operation, target) = shell_request(args.get("cmd")?.as_str()?)?;
            // Only the explicit POSIX working directory can qualify a relative operand.
            let workdir = args
                .get("workdir")
                .and_then(Value::as_str)
                .filter(|dir| dir.starts_with('/') && !dir.chars().any(char::is_control));
            let path = match workdir {
                Some(dir) if !target.starts_with('/') => {
                    format!("{}/{target}", dir.trim_end_matches('/'))
                }
                _ => target,
            };
            (operation, path)
        }
        ("claude-code" | "claude-cli", "Bash") if posix_platform(platform) => {
            shell_request(args.get("command")?.as_str()?)?
        }
        _ => return None,
    };
    Some(FileRequest {
        tool,
        operation,
        path,
    })
}

/// Preserve the supplied spelling. A trailing separator or dot component names a directory.
fn file_path(path: &str) -> bool {
    !path.trim().is_empty()
        && !path.chars().any(char::is_control)
        && !matches!(path.rsplit(['/', '\\']).next(), Some("" | "." | ".."))
}

fn posix_platform(platform: &str) -> bool {
    matches!(platform, "linux" | "macos" | "darwin")
}

/// Recognize only simple literal commands. Quoting may group spaces, while expansion,
/// redirection, command composition and shell control characters are outside this grammar.
fn shell_request(command: &str) -> Option<(Operation, String)> {
    if !command
        .chars()
        .all(|c| c.is_alphanumeric() || " /._-'\"".contains(c))
    {
        return None;
    }
    let words = shlex::split(command)?;
    let (program, args) = words.split_first()?;
    let operand = || {
        args.first()
            .filter(|s| file_path(s) && !s.starts_with('-'))
            .cloned()
    };
    match program.as_str() {
        "cat" | "/bin/cat" | "/usr/bin/cat" if args.len() == 1 => {
            Some((Operation::Read, operand()?))
        }
        "sh" | "bash" | "python" | "python3" | "/bin/sh" | "/bin/bash" | "/usr/bin/python3" => {
            Some((Operation::Execute, operand()?))
        }
        "node"
            if args.first().is_some_and(|arg| {
                [".js", ".mjs", ".cjs"].iter().any(|ext| arg.ends_with(ext))
            }) =>
        {
            Some((Operation::Execute, operand()?))
        }
        _ if args.is_empty()
            && (program.starts_with("./")
                || program.starts_with("../")
                || program.starts_with('/'))
            && file_path(program) =>
        {
            Some((Operation::Execute, program.clone()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
    fn patch_headers_locate_writes_without_treating_file_content_as_targets() {
        let patch = "*** Begin Patch\n*** Add File: src/one.rs\n+*** Add File: not-a-target\n*** Update File: old.txt\n*** Move to: next.txt\n@@\n-a\n+b\n*** End Patch";
        let requests = patch_requests(patch).unwrap();
        assert_eq!(
            requests.iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
            ["src/one.rs", "old.txt", "next.txt"]
        );
        assert!(patch_requests("*** Begin Patch\n*** Add File: unfinished").is_none());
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
                json!({"command":"./script.sh"}),
                "execute",
                "./script.sh",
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
            "python3 .",
            "python3 pkg/",
            "bash ../..",
            "cat src/.",
            "./scripts/..",
        ] {
            assert!(shell_request(cmd).is_none(), "{cmd}");
        }
    }
}
