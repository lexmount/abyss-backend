# Agent file access on the comparison page

This service extracts requested file operations at query time from immutable, collector-normalized tool calls.

The owner-only GET `/v1/agent-usage/file-accesses` feed scans a bounded page of response conversations in reverse observation order, with event primary key breaking ties. The product gateway adds its usual `/api` prefix. Each page carries a continuation across unmatched events. Only compact path, operation, tool and attribution fields leave the service. No schema migration or historical backfill is needed. Turn numbers use the same owner-scoped structure as the session viewer.

The file table pages by matching requests (25 by default) and renders only the current page. Users can combine agent, platform, operation, observation window and case-insensitive literal substring searches across paths, tool names and session IDs. Each API request reads at most 32 response observations plus one lookahead within the owner and selected metadata. The server applies the operation and text predicates before locating turns. A cursor can resume inside a multi-file response. The browser follows scan continuations to fill a page and confirm that a further match exists, and cancels pending work when the selection changes. Sparse searches can traverse the full selected history. No total count is required.

Provider envelopes normalize tool calls to role, name, text and call ID. The call arguments remain tool-defined. [MCP](https://modelcontextprotocol.io/specification/2025-11-25/server/tools) defines tool-specific input schemas without universal file operation semantics. [ACP tool calls](https://agentclientprotocol.com/protocol/v1/tool-calls) can carry kind, locations and execution status. The stored provider-derived entries lack those ACP fields. Results are captured as text and can include refusals and arbitrary file content. Every row is evidence of a requested operation. Replayed request histories, tool results, ordinary messages, incomplete conversations and unknown tools produce no rows.

| Harness | Accepted evidence |
| --- | --- |
| Claude Code (including the historical claude-cli ID) | Built-in Read, Write and Edit take file_path. Bash supplies command. See the [tool reference](https://code.claude.com/docs/en/tools-reference). |
| DeepSeek Harness | Installed @deepseek-ai/dsh-tool-fs 0.2.0-rc.2 declares read, read_image, write and edit with file_path. See the [upstream package](https://github.com/deepseek-ai/deepseek-harness/tree/main/packages/fs/tool-fs). |
| Hermes | read_file and write_file take path. See [file tool implementation](https://github.com/NousResearch/hermes-agent/blob/main/tools/file_tools.py) and the collector's Hermes matrix fixture. |
| Codex | exec_command takes cmd, as in the collector's streamed Responses tests. A small literal command grammar recognizes cat and script invocation. The free-form apply_patch tool names write targets in file headers. Diff content keeps its prefix, including lines that resemble headers. |

Shell recognition is restricted to literal POSIX commands. Interpreters identify the script operand, direct invocation requires an explicit executable path. Variable expansion, options, pipelines and compound commands are omitted. Paths preserve spaces. Explicit absolute POSIX workdir arguments qualify relative Codex shell targets. Without that evidence the target remains relative. Directory operands ending in a separator, dot or dot-dot are excluded. The collector also identifies ChatGPT, Claude Desktop, WorkBuddy, Cursor and OpenCode. WorkBuddy fixtures include read_file without a path argument. Their custom tools and directory-capable reads lack an unambiguous verified mapping in this implementation. Provider-only fixtures such as GLM read_file do not establish harness identity.

Regression fixtures cover read/write/execute, unsupported syntax, request-history replay, failed results, session links and the two application routes. The UI and API changes can land independently with the service deployed first.

Review evidence is available in the [local test report](http://127.0.0.1:49329/report.html) on the review host.

Companion PRs are [abyss-dashboard #39](https://github.com/lexmount/abyss-dashboard/pull/39), [abyss-services #53](https://github.com/lexmount/abyss-services/pull/53), [abyss-frontend #113](https://github.com/lexmount/abyss-frontend/pull/113).

Companion designs: [abyss-dashboard](https://github.com/lexmount/abyss-dashboard/blob/feat/agent-file-access/docs/agent-file-access.md), [abyss-services](https://github.com/lexmount/abyss-services/blob/feat/agent-file-access/docs/agent-file-access.md), [abyss-frontend](https://github.com/lexmount/abyss-frontend/blob/feat/agent-file-access/docs/agent-file-access.md).
