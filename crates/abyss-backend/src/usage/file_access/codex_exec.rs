//! Recognize an entire literal Codex code-mode invocation. Never evaluate JavaScript.

use serde_json::{Map, Value};

pub(super) enum Call {
    Command(Value),
    Patch(String),
}

pub(super) fn parse(source: &str) -> Option<Call> {
    let mut p = Parser(source);
    let wrapped = p.take("text");
    if wrapped {
        p.require("(")?;
    }
    p.require("await")?;
    // "awaittools" is one identifier.
    p.0.starts_with(space).then_some(())?;
    p.require("tools")?;
    p.require(".")?;
    let call = if p.take("exec_command") {
        p.require("(")?;
        Call::Command(p.object()?)
    } else {
        p.require("apply_patch")?;
        p.require("(")?;
        Call::Patch(p.string()?)
    };
    p.require(")")?;
    if wrapped {
        p.require(")")?;
    }
    p.take(";");
    p.rest().is_empty().then_some(call)
}

const fn space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

struct Parser<'a>(&'a str);
impl<'a> Parser<'a> {
    fn rest(&self) -> &'a str {
        self.0.trim_start_matches(space)
    }
    fn take(&mut self, token: &str) -> bool {
        if let Some(rest) = self.rest().strip_prefix(token) {
            self.0 = rest;
            true
        } else {
            false
        }
    }
    fn require(&mut self, token: &str) -> Option<()> {
        self.take(token).then_some(())
    }
    fn object(&mut self) -> Option<Value> {
        self.require("{")?;
        let mut args = Map::new();
        while !self.take("}") {
            let s = self.rest();
            let key = if s.starts_with(['"', '\'']) {
                self.string()?
            } else {
                let len = s
                    .bytes()
                    .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
                    .count();
                let key = s.get(..len)?;
                if !key.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
                    return None;
                }
                self.0 = &s[len..];
                key.to_owned()
            };
            self.require(":")?;
            let value = if self.rest().starts_with(['"', '\'', '`']) {
                Value::String(self.string()?)
            } else {
                let mut stream =
                    serde_json::Deserializer::from_str(self.rest()).into_iter::<Value>();
                let v = stream.next()?.ok()?;
                if !matches!(v, Value::Number(_) | Value::Bool(_) | Value::Null) {
                    return None;
                }
                self.0 = &self.rest()[stream.byte_offset()..];
                v
            };
            if key == "__proto__" || args.insert(key, value).is_some() {
                return None;
            }
            if !self.take(",") {
                self.require("}")?;
                break;
            }
        }
        Some(Value::Object(args))
    }

    fn string(&mut self) -> Option<String> {
        let s = self.rest();
        if s.starts_with('"') {
            let mut stream = serde_json::Deserializer::from_str(s).into_iter::<String>();
            let value = stream.next()?.ok()?;
            self.0 = &s[stream.byte_offset()..];
            return Some(value);
        }
        let mut chars = s.char_indices().peekable();
        let (_, quote @ ('\'' | '`')) = chars.next()? else {
            return None;
        };
        let mut value = String::new();
        while let Some((i, c)) = chars.next() {
            match c {
                c if c == quote => {
                    self.0 = s[i..].strip_prefix(quote)?;
                    return Some(value);
                }
                '$' if quote == '`' && chars.peek().is_some_and(|(_, c)| *c == '{') => return None,
                '\r' | '\n' if quote == '\'' => return None,
                '\r' => {
                    chars.next_if(|(_, c)| *c == '\n');
                    value.push('\n');
                }
                '\\' => value.push(match chars.next()?.1 {
                    c @ ('\\' | '\'' | '"' | '`' | '$' | '/') => c,
                    'n' => '\n',
                    't' => '\t',
                    'r' => '\r',
                    _ => return None,
                }),
                c => value.push(c),
            }
        }
        None
    }
}
