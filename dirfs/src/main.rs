//! Write MCP servers out as an ordinary directory and serve tool calls for it.
//!
//! The FUSE and virtio-fs adapters need Linux. This adapter needs no filesystem driver: it writes
//! every catalog entry as a real file, then stays running and answers tool invocations over a
//! localhost socket. The generated tool and search scripts are the same Bash scripts the other
//! adapters expose, so they run from Git Bash. A `.cmd` file beside each one runs the same tool
//! from PowerShell or cmd without Bash: on Windows `bash` on PATH is usually the WSL launcher,
//! which cannot open a Windows path, so the launcher calls this program's `run` command, which
//! reads the option table out of the script and parses the arguments itself.

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use mcpfs_vfs::{FileKind, ROOT, ToolStatus, Vfs, parse_mount};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const USAGE: &str = "\
mcpfs-dirfs serve SERVER_URI DIRECTORY [--resource URI]... [-- PROGRAM ARG...]
mcpfs-dirfs serve DIRECTORY --server NAME URI [--resource URI]... [--bearer-token-env VAR] [--command PROGRAM ARG...] [--server NAME URI ...]...

Writes the catalog into DIRECTORY (empty, or written by an earlier run) and serves tool calls until Ctrl-C.";

/// Directory inside the output that marks it as ours and holds the endpoint file.
const STATE_DIR: &str = ".mcpfs";
const ENDPOINT: &str = "endpoint.json";
/// One request line: the tool input limit plus room for the path, the token and JSON escaping.
const MAX_REQUEST: u64 = 2 * mcpfs_vfs::MAX_TOOL_INPUT as u64 + 64 * 1024;

/// Make one catalog name usable as a Windows file name.
///
/// Windows rejects `< > : " / \ | ? *`, control characters and a trailing dot or space; those
/// bytes become uppercase percent escapes, as the catalog already does for unsafe URI bytes.
fn file_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let last = name.len().saturating_sub(1);
    for (index, ch) in name.char_indices() {
        let trailing = index == last && (ch == '.' || ch == ' ');
        if ch.is_control() || "<>:\"/\\|?*".contains(ch) || trailing {
            out.push_str(&format!("%{:02X}", ch as u32));
        } else {
            out.push(ch);
        }
    }
    out
}

/// Empty a directory written by an earlier run, or accept an empty one.
///
/// Refuses any other non-empty directory, so a mistyped path is never cleared.
fn prepare_root(root: &Path) -> Result<()> {
    ensure!(root.is_dir(), "directory must exist");
    let entries: Vec<_> = std::fs::read_dir(root)?.collect::<io::Result<_>>()?;
    if entries.is_empty() {
        return Ok(());
    }
    ensure!(
        root.join(STATE_DIR).is_dir(),
        "directory is not empty and was not written by mcpfs-dirfs"
    );
    for entry in entries {
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    Ok(())
}

/// Write every catalog entry below `root` and return the executable entries by relative path.
///
/// Resources and skill files are fetched once, here. Executable entries (tools and the search
/// script) keep their generated Bash text and get a `.cmd` launcher beside them.
async fn materialize(vfs: &Vfs, root: &Path, helper: &Path) -> Result<HashMap<String, u64>> {
    let mut tools = HashMap::new();
    let mut seen = HashSet::new();
    let mut pending = vec![(ROOT, String::new())];
    while let Some((dir, prefix)) = pending.pop() {
        let children: Vec<(String, u64, FileKind)> = vfs
            .readdir(dir, 0)
            .map_err(|error| anyhow::anyhow!("listing {prefix:?}: {error:?}"))?
            .filter(|entry| entry.name != "." && entry.name != "..")
            .map(|entry| (entry.name.to_owned(), entry.ino, entry.kind))
            .collect();
        for (name, ino, kind) in children {
            let mut relative = format!("{prefix}{}", file_name(&name));
            // NTFS names are case-insensitive by default; keep both entries apart.
            if !seen.insert(relative.to_lowercase()) {
                relative.push_str(&format!("~{ino}"));
                seen.insert(relative.to_lowercase());
            }
            let path = root.join(&relative);
            if kind == FileKind::Directory {
                std::fs::create_dir_all(&path)?;
                pending.push((ino, format!("{relative}/")));
                continue;
            }
            let bytes = match read_all(vfs, ino).await {
                Ok(bytes) => bytes,
                Err(error) => {
                    eprintln!("mcpfs-dirfs: skipping {relative}: {error:#}");
                    continue;
                }
            };
            let executable = vfs.attr(ino, None).is_ok_and(|attr| attr.perm & 0o100 != 0);
            // A checkout with core.autocrlf compiles vfs/src/tool.sh in with CRLF. Git Bash accepts
            // that; Linux bash on the same directory (WSL) does not. Resources stay byte-exact.
            let bytes = if executable {
                unix_newlines(bytes)
            } else {
                bytes
            };
            std::fs::write(&path, &bytes).with_context(|| format!("writing {relative}"))?;
            if executable {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
                }
                // cmd and PowerShell cannot start a Bash script; elsewhere the script is enough.
                if cfg!(windows) {
                    let mut launcher = path.clone().into_os_string();
                    launcher.push(".cmd");
                    let command = if relative == "search" {
                        "search"
                    } else {
                        "run"
                    };
                    let text = format!("@\"{}\" {command} \"%~dpn0\" %*\r\n", helper.display());
                    std::fs::write(launcher, text)?;
                }
                tools.insert(relative, ino);
            }
        }
    }
    Ok(tools)
}

/// Replace every CRLF with LF.
fn unix_newlines(mut bytes: Vec<u8>) -> Vec<u8> {
    let mut kept = 0;
    for at in 0..bytes.len() {
        if bytes[at] == b'\r' && bytes.get(at + 1) == Some(&b'\n') {
            continue;
        }
        bytes[kept] = bytes[at];
        kept += 1;
    }
    bytes.truncate(kept);
    bytes
}

/// Read one catalog file in full through the same open, read and release calls a mount uses.
async fn read_all(vfs: &Vfs, ino: u64) -> Result<Vec<u8>> {
    let opened = vfs
        .open(ino)
        .await
        .map_err(|error| anyhow::anyhow!("open failed: {error:?}"))?;
    let mut bytes = Vec::new();
    loop {
        let chunk = vfs
            .read(ino, opened.fh, bytes.len() as u64, 1 << 20)
            .map_err(|error| anyhow::anyhow!("read failed: {error:?}"))?;
        if chunk.as_ref().is_empty() {
            break;
        }
        bytes.extend_from_slice(chunk.as_ref());
    }
    vfs.release(ino, opened.fh);
    Ok(bytes)
}

/// Run one tool for a request line and return the reply line.
async fn answer(vfs: &Vfs, tools: &HashMap<String, u64>, token: &str, line: &[u8]) -> Value {
    let Ok(request) = serde_json::from_slice::<Value>(line) else {
        return json!({"fail": "request is not JSON"});
    };
    if request["token"].as_str() != Some(token) {
        return json!({"fail": "wrong token"});
    }
    let Some(&ino) = request["path"].as_str().and_then(|path| tools.get(path)) else {
        return json!({"fail": "not a tool in this directory"});
    };
    let Some(arguments) = request["input"]
        .as_str()
        .and_then(|input| serde_json::from_str::<Map<String, Value>>(input).ok())
    else {
        return json!({"fail": "input is not a JSON object"});
    };
    let opened = match vfs.open(ino).await {
        Ok(opened) => opened,
        Err(error) => return json!({"fail": format!("open failed: {error:?}")}),
    };
    let result = vfs.invoke(ino, opened.fh, arguments).await;
    vfs.release(ino, opened.fh);
    match result {
        Ok(output) => {
            let status = match output.status {
                ToolStatus::Json => "json",
                ToolStatus::Error => "error",
                ToolStatus::Text => "text",
            };
            json!({"status": status, "bytes": String::from_utf8_lossy(&output.bytes)})
        }
        Err(error) => json!({"fail": format!("invoke failed: {error:?}")}),
    }
}

/// Write the endpoint file. It holds the token, so on Unix only the owner may read it.
fn write_endpoint(path: &Path, text: &str) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(text.as_bytes())
}

/// Connect to the servers, write the directory and answer tool calls until Ctrl-C.
fn serve(args: &[OsString]) -> Result<bool> {
    let (root, servers) = parse_mount(args)?;
    let root = root.to_path_buf();
    prepare_root(&root)?;
    let runtime = tokio::runtime::Runtime::new()?;
    let helper = std::env::current_exe()?;
    let (vfs, sessions) = runtime.block_on(Vfs::connect(servers, &helper, None))?;
    let served = runtime.block_on(async {
        let state = root.join(STATE_DIR);
        std::fs::create_dir_all(&state)?;
        let tools = Arc::new(materialize(&vfs, &root, &helper).await?);
        let mut random = [0u8; 24];
        getrandom::fill(&mut random)
            .map_err(|error| anyhow::anyhow!("no random bytes: {error}"))?;
        let token: Arc<str> = random
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
            .into();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        // Written last: a tool script that finds this file can already be served.
        write_endpoint(
            &state.join(ENDPOINT),
            &json!({"port": port, "token": &*token}).to_string(),
        )?;
        eprintln!(
            "mcpfs-dirfs: {} executable entries in {}; serving on 127.0.0.1:{port}; Ctrl-C to stop",
            tools.len(),
            root.display()
        );
        loop {
            let (stream, _) = tokio::select! {
                accepted = listener.accept() => accepted?,
                _ = tokio::signal::ctrl_c() => break,
            };
            let (vfs, tools, token) = (vfs.clone(), tools.clone(), token.clone());
            tokio::spawn(async move {
                let (reader, mut writer) = stream.into_split();
                let mut line = Vec::new();
                let mut reader = tokio::io::BufReader::new(reader.take(MAX_REQUEST));
                if reader.read_until(b'\n', &mut line).await.is_err() {
                    return;
                }
                let mut reply = answer(&vfs, &tools, &token, &line).await.to_string();
                reply.push('\n');
                let _ = writer.write_all(reply.as_bytes()).await;
            });
        }
        let _ = std::fs::remove_file(state.join(ENDPOINT));
        anyhow::Ok(())
    });
    let stopped = runtime.block_on(sessions.shutdown());
    served?;
    stopped?;
    Ok(true)
}

/// Find the output root above a tool file and return it with the tool's relative path.
fn locate(tool: &Path) -> Result<(PathBuf, String)> {
    let tool = std::path::absolute(tool)?;
    let mut parts = Vec::new();
    let mut dir = tool.as_path();
    loop {
        let name = dir
            .file_name()
            .context("tool is not inside an mcpfs-dirfs directory")?;
        parts.push(name.to_str().context("tool path must be UTF-8")?.to_owned());
        dir = dir
            .parent()
            .context("tool is not inside an mcpfs-dirfs directory")?;
        if dir.join(STATE_DIR).is_dir() {
            parts.reverse();
            return Ok((dir.to_path_buf(), parts.join("/")));
        }
    }
}

/// Send one tool call to the serving process and print its result as the other adapters do.
fn invoke(file: &Path, args: &[OsString]) -> Result<bool> {
    let (pretty, args) = match args {
        [flag, args @ ..] if flag == "--pretty" => (true, args),
        _ => (false, args),
    };
    let input =
        String::from_utf8(mcpfs_vfs::tool_input(args)?).context("tool input must be UTF-8")?;
    let (root, relative) = locate(file)?;
    let endpoint = std::fs::read(root.join(STATE_DIR).join(ENDPOINT))
        .context("no endpoint file: is mcpfs-dirfs serve still running for this directory?")?;
    let endpoint: Value = serde_json::from_slice(&endpoint)?;
    let port = u16::try_from(endpoint["port"].as_u64().context("invalid endpoint file")?)?;
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .context("cannot reach mcpfs-dirfs serve: is it still running?")?;
    let request = json!({"token": endpoint["token"], "path": relative, "input": input});
    stream.write_all(format!("{request}\n").as_bytes())?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    let reply: Value =
        serde_json::from_str(&line).context("invalid reply from mcpfs-dirfs serve")?;
    if let Some(message) = reply["fail"].as_str() {
        bail!("{message}");
    }
    let bytes = reply["bytes"].as_str().context("reply has no result")?;
    let mut out = io::stdout().lock();
    match (reply["status"].as_str(), pretty) {
        (Some("text"), _) => {
            let text: String = serde_json::from_str(bytes).context("invalid text tool result")?;
            out.write_all(text.as_bytes())?;
            Ok(true)
        }
        (status, false) => {
            out.write_all(bytes.as_bytes())?;
            out.write_all(b"\n")?;
            Ok(status == Some("json"))
        }
        (status, true) => {
            let result: Value = serde_json::from_str(bytes).context("invalid tool result")?;
            serde_json::to_writer_pretty(&mut out, &result)?;
            out.write_all(b"\n")?;
            Ok(status == Some("json"))
        }
    }
}

/// Read one single-quoted shell word as the generator writes it (a quote inside is `'\''`).
fn shell_word(text: &str) -> Option<(String, &str)> {
    let mut rest = text.strip_prefix('\'')?;
    let mut word = String::new();
    loop {
        let end = rest.find('\'')?;
        word.push_str(&rest[..end]);
        rest = &rest[end + 1..];
        match rest.strip_prefix("\\''") {
            Some(more) => {
                word.push('\'');
                rest = more;
            }
            None => return Some((word, rest)),
        }
    }
}

/// What a generated tool script tells a caller: its help text, option types and stdin default.
struct ToolScript {
    help: String,
    types: HashMap<String, String>,
    fallback: String,
    default_stdin: String,
}

/// Read the help header and the `set_value_type` table out of a generated tool script.
fn read_script(file: &Path) -> Result<ToolScript> {
    let text = std::fs::read_to_string(file).context("opening tool script")?;
    let mut script = ToolScript {
        help: String::new(),
        types: HashMap::new(),
        fallback: "json-only".into(),
        default_stdin: "-".into(),
    };
    let mut lines = text.lines().skip(1);
    for line in lines.by_ref() {
        match line.strip_prefix("# ") {
            Some(shown) => script.help.push_str(shown),
            None if line == "#" => {}
            None => break,
        }
        script.help.push('\n');
    }
    for line in lines {
        let line = line.trim_start();
        if let Some(value) = line.strip_prefix("default_stdin=") {
            script.default_stdin = value.to_owned();
        } else if let Some(rest) = line.strip_prefix("*) value_type=") {
            script.fallback = shell_word(rest).context("invalid option table")?.0;
        } else if let Some((name, rest)) = shell_word(line)
            && let Some(rest) = rest.strip_prefix(") value_type=")
        {
            let hint = shell_word(rest).context("invalid option table")?.0;
            script.types.insert(name, hint);
        } else if line == "esac" {
            break;
        }
    }
    Ok(script)
}

/// Report a usage mistake the way the Bash script does and exit with status 2.
fn usage_error(message: &str) -> ! {
    eprintln!("{message}\nRun this tool with --help for usage.");
    std::process::exit(2)
}

/// Run a tool from its `.cmd` launcher: the argument handling of `tool.sh`, without Bash.
fn run_tool(file: &Path, args: &[OsString]) -> Result<bool> {
    let script = read_script(file)?;
    let args: Vec<&str> = args
        .iter()
        .map(|arg| arg.to_str().context("arguments must be UTF-8"))
        .collect::<Result<_>>()?;
    let mut fields: Vec<OsString> = Vec::new();
    let mut raw: Option<&str> = None;
    let mut pretty: Option<bool> = None;
    let mut local_options = true;
    let mut index = 0;
    while index < args.len() {
        let arg = args[index];
        index += 1;
        if local_options {
            match arg {
                "--help" => {
                    print!("{}", script.help);
                    return Ok(true);
                }
                "--" => {
                    local_options = false;
                    continue;
                }
                _ if arg.starts_with("--help=") => usage_error("--help takes no value."),
                _ => {}
            }
        }
        let Some(option) = arg.strip_prefix("--") else {
            if !fields.is_empty() {
                usage_error("Expected an option of the form --name VALUE or --name=VALUE.");
            }
            if raw.replace(arg).is_some() {
                usage_error("Pass one JSON object, or use --name VALUE options.");
            }
            continue;
        };
        let (name, inline) = match option.split_once('=') {
            Some((name, value)) => (name, Some(value)),
            None => (option, None),
        };
        if name.is_empty() {
            usage_error("Expected a name after --.");
        }
        let next = args.get(index).copied();
        if local_options && name == "pretty" {
            if pretty.is_some() {
                usage_error("Duplicate option --pretty.");
            }
            let value = match (inline, next) {
                (Some(value), _) => value,
                (None, Some(value @ ("true" | "false"))) => {
                    index += 1;
                    value
                }
                (None, _) => "true",
            };
            pretty = match value {
                "true" => Some(true),
                "false" => Some(false),
                _ => usage_error("--pretty expects true or false."),
            };
            continue;
        }
        if raw.is_some() {
            usage_error("Pass one JSON object, or use --name VALUE options.");
        }
        let hint = script.types.get(name).unwrap_or(&script.fallback);
        if hint == "json-only" {
            usage_error(&format!(
                "Cannot infer the type of --{name}. Pass a JSON object on stdin or as a positional argument."
            ));
        }
        let flag = hint.split('|').any(|kind| kind == "boolean");
        let value = match (inline, next) {
            (Some(value), _) => value,
            (None, None) if flag => "true",
            (None, Some(value)) if flag && value.starts_with("--") => "true",
            (None, Some(value)) if !value.starts_with("--") => {
                index += 1;
                value
            }
            _ => usage_error(&format!(
                "--{name} needs a value. Use --{name}=VALUE for a value starting with --."
            )),
        };
        fields.extend([name.into(), hint.into(), value.into()]);
    }
    let mut call: Vec<OsString> = Vec::new();
    if pretty == Some(true) {
        call.push("--pretty".into());
    }
    if !fields.is_empty() {
        call.push("--fields".into());
        call.extend(fields);
    } else if let Some(raw) = raw {
        call.push(raw.into());
    } else if !io::IsTerminal::is_terminal(&io::stdin()) {
        call.push(script.default_stdin.into());
    } else if script.default_stdin == "-" {
        eprintln!(
            "Expected a JSON object on stdin. Enter it and press Ctrl-Z then Enter, or use {{}} for a call with no arguments."
        );
        call.push("-".into());
    } else {
        call.push("{}".into());
    }
    invoke(file, &call)
}

fn run() -> Result<bool> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [op, rest @ ..] if op == "serve" => serve(rest),
        [op, file, rest @ ..] if op == "invoke" => invoke(Path::new(file), rest),
        [op, file, rest @ ..] if op == "run" => run_tool(Path::new(file), rest),
        [op, file, rest @ ..] if op == "search" => mcpfs_vfs::search_script(Path::new(file), rest),
        [flag] if flag == "--help" || flag == "-h" => {
            println!("{USAGE}");
            Ok(true)
        }
        _ => bail!("{USAGE}"),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("mcpfs-dirfs: {error:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_escape_what_windows_rejects() {
        assert_eq!(file_name("docs:search"), "docs%3Asearch");
        assert_eq!(file_name("a?b*c"), "a%3Fb%2Ac");
        assert_eq!(file_name("plain_name"), "plain_name");
        assert_eq!(file_name("ends."), "ends%2E");
        assert_eq!(file_name("SKILL.md"), "SKILL.md");
    }

    #[test]
    fn only_an_empty_or_earlier_directory_is_cleared() -> Result<()> {
        let dir = tempfile::tempdir()?;
        prepare_root(dir.path())?;
        std::fs::write(dir.path().join("notes.txt"), "keep")?;
        assert!(prepare_root(dir.path()).is_err());
        assert!(dir.path().join("notes.txt").exists());
        std::fs::create_dir(dir.path().join(STATE_DIR))?;
        prepare_root(dir.path())?;
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn scripts_get_unix_newlines() {
        assert_eq!(unix_newlines(b"a\r\nb\rc\n\r\n".to_vec()), b"a\nb\rc\n\n");
    }

    #[test]
    fn shell_words_round_trip_quotes() {
        assert_eq!(
            shell_word("'plain') rest"),
            Some(("plain".into(), ") rest"))
        );
        assert_eq!(shell_word("'it'\\''s' ;;"), Some(("it's".into(), " ;;")));
        assert_eq!(shell_word("no quote"), None);
    }
}
