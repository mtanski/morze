//! The documentation gate. The design docs and the code cite each
//! other by file and by section; a citation of a file or a section
//! that does not exist is a lie waiting for the next reader. This test
//! walks every document and every Rust source and checks that each
//! citation resolves, and that every document is ASCII with LF line
//! endings (the mount is CRLF-sensitive and the docs are ASCII-only).
//!
//! What counts as a citation:
//! - any token naming a markdown file, with an optional directory
//!   prefix (relative, parent-relative, or project-root-relative):
//!   the file must exist, resolved from the citing file's directory
//!   when the path is relative, from the project root when it starts
//!   with a directory of the project, and by basename alone when the
//!   name is bare. A path whose first directory is not a directory of
//!   this project (another project's documentation) is external and
//!   is not checked.
//! - a section number that follows a citation on the same line: a
//!   "section 8.5" style reference, several ids joined by "and", a
//!   bare "N16" right after the cited file, or a reading-order table
//!   cell of section ids and ranges. The cited file must carry a
//!   heading with that number.
//!
//! Documents checked: everything under `docs/`, the model READMEs, and
//! the crate README. Sources
//! scanned for citations: those documents and every `.rs` file of the
//! crate's sources, tests and examples.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// The project root: the crate's parent.
fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

/// One document: its path and its lines.
#[derive(Clone)]
struct Doc {
    path: PathBuf,
    lines: Vec<String>,
}

fn read(path: &Path) -> Option<Doc> {
    let bytes = fs::read(path).ok()?;
    if bytes.contains(&0) {
        return None; // not text
    }
    let text = String::from_utf8(bytes).ok()?;
    Some(Doc {
        path: path.to_path_buf(),
        lines: text.split('\n').map(str::to_owned).collect(),
    })
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// Every file under `dir` whose name ends with `suffix`.
fn under(dir: &Path, suffix: &str) -> Vec<PathBuf> {
    let mut all = Vec::new();
    walk(dir, &mut all);
    all.retain(|p| p.to_string_lossy().ends_with(suffix));
    all.sort();
    all
}

/// The document set: everything a citation may resolve to, and
/// everything whose encoding is checked.
fn documents(root: &Path) -> BTreeMap<PathBuf, Doc> {
    let mut paths = under(&root.join("docs"), ".md");
    for extra in [
        "README.md",
        "TODO.md",
        "models/README.md",
        "models/blocks/README.md",
        "models/cnode/README.md",
        "models/lfs_multilane/README.md",
        "models/lfsnode/README.md",
        "models/rdma_rendezvous/README.md",
        "models/reactor/README.md",
        "models/rnode/README.md",
        "models/shinkansen/README.md",
        "models/snode/README.md",
        "db/models/README.md",
        "shinkansen/README.md",
    ] {
        paths.push(root.join(extra));
    }
    paths
        .into_iter()
        .filter_map(|p| read(&p).map(|d| (p.clone(), d)))
        .collect()
}

/// The sources scanned for citations besides the documents.
fn sources(root: &Path) -> Vec<PathBuf> {
    let crate_dir = root.join("shinkansen");
    let mut rs = under(&crate_dir.join("src"), ".rs");
    rs.extend(under(&crate_dir.join("tests"), ".rs"));
    rs.extend(under(&crate_dir.join("examples"), ".rs"));
    rs
}

/// Strip the punctuation a sentence may leave on a citation and the
/// anchor a link may carry.
fn clean(token: &str) -> String {
    let mut t = token.trim_matches(|c| c == '(' || c == '[').to_owned();
    while t.ends_with('.') || t.ends_with(',') || t.ends_with(';') || t.ends_with(':') {
        t.pop();
    }
    if let Some(hash) = t.find('#') {
        t.truncate(hash);
    }
    t
}

/// Whether `dir` is a directory of the project (so a path under it is
/// ours) rather than another project's documentation.
fn first_component_is_ours(root: &Path, token: &str) -> bool {
    match token.split('/').next() {
        Some(first) if !first.is_empty() => root.join(first).is_dir(),
        _ => true,
    }
}

/// Resolve one citation to a document of the set. `from` is the
/// citing file (for relative paths); `by_name` maps basenames to
/// documents. Returns `Err(reason)` when it cannot, `Ok(None)` when
/// the citation is not checked (a bare README, an external project).
fn resolve<'a>(
    token: &str,
    from: &Path,
    root: &Path,
    docs: &'a BTreeMap<PathBuf, Doc>,
    by_name: &'a BTreeMap<String, Vec<&'a Path>>,
) -> Result<Option<&'a Doc>, String> {
    let t = clean(token);
    if t.is_empty() {
        return Ok(None);
    }
    let has_dir = t.contains('/');
    let base = t.rsplit('/').next().unwrap_or("").to_owned();
    if !has_dir && base == "README.md" {
        return Ok(None); // ambiguous by design: many directories have one
    }
    if base == "REVIEW.md" {
        return Ok(None); // local-only work queue, not tracked in the repo
    }
    if has_dir && !first_component_is_ours(root, &t) {
        return Ok(None); // another project's documentation
    }
    // A path: relative to the citing file, or to the project root,
    // with `..` resolved in place (a citation two directories up is
    // the document above, not a basename in this directory).
    let from_dir = from.parent().unwrap_or(root);
    let candidate = normalize(from_dir, &t);
    if let Some(doc) = docs.get(&candidate) {
        return Ok(Some(doc));
    }
    if let Some(doc) = docs.get(&normalize(root, &t)) {
        return Ok(Some(doc));
    }
    if let Some(doc) = docs.get(&normalize(root, &t).join("README.md")) {
        return Ok(Some(doc));
    }
    // A bare name, or a path whose directory part was lost: by basename.
    if let Some(hits) = by_name.get(&base) {
        if hits.len() == 1 {
            return Ok(docs.get(hits[0]));
        }
        if has_dir {
            // Several of one basename: a citation with a directory is
            // then ambiguous on its own.
            return Err(format!("ambiguous: {} files named {base}", hits.len()));
        }
        return Err(format!("ambiguous: {} files named {base}", hits.len()));
    }
    Err("no such file".to_owned())
}

/// Join `base` and `rel` with `..` and `.` resolved in place: every
/// component other than `..` or `.` appends; `..` pops the last
/// component (the root, when there is nothing left to pop, stays).
fn normalize(base: &Path, rel: &str) -> PathBuf {
    let mut out = base.to_path_buf();
    for part in rel.split('/') {
        match part {
            ".." => {
                out.pop();
            }
            "." | "" => {}
            other => out.push(other),
        }
    }
    out
}

/// The heading text of a markdown heading line: the part after the hashes,
/// or `None` when the line is not an ATX heading.
fn heading_of(line: &str) -> Option<&str> {
    let t = line.trim_start();
    let hashes = t.len() - t.trim_start_matches('#').len();
    if hashes > 0 && t[hashes..].starts_with(' ') {
        Some(t[hashes..].trim_start())
    } else {
        None
    }
}

/// Whether a document carries a heading numbered `id` ("8.5", "8",
/// "N16", "R1").
fn has_heading(doc: &Doc, id: &str) -> bool {
    doc.lines.iter().any(|line| {
        let Some(heading) = heading_of(line) else {
            return false;
        };
        let words: Vec<&str> = heading.splitn(2, |c: char| c.is_whitespace()).collect();
        match words.first() {
            Some(first) => {
                let first = first.trim_end_matches('.');
                if first == id {
                    return true;
                }
                // "## 8.5 Reports" also answers "8.5"; "### 8.5" answers it.
                heading.starts_with(&format!("{id}.")) || heading.starts_with(&format!("{id} "))
            }
            None => false,
        }
    })
}

/// The section ids cited on one line after `column` (where the
/// citation ended): "section 8.5", "sections 2 and 5", "N16",
/// "4.1-4.7, 4.9".
fn cited_ids(rest: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let is_id = |t: &str| {
        !t.is_empty()
            && (t.chars().all(|c| c.is_ascii_digit() || c == '.')
                || (t.len() >= 2
                    && t.as_bytes()[0].is_ascii_uppercase()
                    && t[1..].chars().all(|c| c.is_ascii_digit())))
    };
    // "section" / "sections" followed by ids joined by and, comma, to, a dash.
    for (i, part) in rest.split("section").enumerate() {
        if i == 0 {
            continue;
        }
        let mut tail = part;
        if let Some(rest) = tail.strip_prefix('s') {
            tail = rest;
        }
        for word in tail.split_whitespace() {
            let w = word.trim_matches(|c: char| c == ',' || c == ';' || c == ')' || c == '.');
            let pieces: Vec<&str> = w.split('-').collect();
            for &piece in &pieces {
                if is_id(piece) {
                    ids.push(piece.to_owned());
                }
            }
            if !is_id(w) && pieces.iter().all(|p| !is_id(p)) && !w.eq_ignore_ascii_case("and") && !w.eq_ignore_ascii_case("to") {
                break;
            }
        }
    }
    // The id right after the citation: the design doc followed by an
    // N-number, or the client doc followed by a subsection number.
    let after = rest.trim_start().trim_start_matches(',').trim_start();
    let first = after
        .split(|c: char| c.is_whitespace() || c == ',' || c == ')' || c == ';')
        .next()
        .unwrap_or("");
    let first = first.trim_end_matches('.');
    if is_id(first) && !ids.iter().any(|i| *i == first) {
        ids.push(first.to_owned());
    }
    // A reading-order table cell of ids at the end of the line.
    let line = rest.trim_end();
    if line.ends_with('|') {
        if let Some(cell) = line.trim_end_matches('|').rsplit('|').next() {
            if cell
                .chars()
                .all(|c| c.is_ascii_digit() || c.is_ascii_uppercase() || ",.- \t".contains(c))
                && cell.chars().any(|c| c.is_ascii_digit())
            {
                for w in cell.split([',', ';']) {
                    for piece in w.trim().split('-') {
                        let piece = piece.trim();
                        if is_id(piece) && !ids.iter().any(|i| *i == piece) {
                            ids.push(piece.to_owned());
                        }
                    }
                }
            }
        }
    }
    ids
}

#[test]
fn every_citation_resolves_and_the_docs_are_ascii() {
    let root = root();
    let docs = documents(&root);
    assert!(!docs.is_empty(), "no documents found under {}", root.display());
    let mut by_name: BTreeMap<String, Vec<&Path>> = BTreeMap::new();
    for path in docs.keys() {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        by_name.entry(name).or_default().push(path);
    }

    let mut problems: Vec<String> = Vec::new();

    // 1. Encoding: ASCII, LF.
    for (path, doc) in &docs {
        let bytes = fs::read(path).unwrap();
        if bytes.contains(&b'\r') {
            problems.push(format!("{}: contains CR (must be LF)", path.display()));
        }
        if let Some(byte) = bytes.iter().position(|&b| b > 0x7F) {
            problems.push(format!(
                "{}: non-ASCII byte at offset {byte} (docs are ASCII-only)",
                path.display()
            ));
        }
        let _ = doc;
    }

    // 2. Citations.
    let mut scanned: Vec<(PathBuf, Vec<String>)> = docs
        .iter()
        // Skip frozen archive records and agent rule files (which may name
        // files planned for later commits). Encoding is still checked above.
        .filter(|(p, _)| {
            !p.to_string_lossy().contains("/docs/archive/")
                && p.file_name().and_then(|n| n.to_str()) != Some("AGENTS.md")
        })
        .map(|(p, d)| (p.clone(), d.lines.clone()))
        .collect();
    for path in sources(&root) {
        if let Some(doc) = read(&path) {
            scanned.push((path, doc.lines));
        }
    }
    let mut citations = 0usize;
    let mut sections = 0usize;
    for (path, lines) in &scanned {
        for (n, line) in lines.iter().enumerate() {
            let mut cursor = 0usize;
            while let Some(at) = line[cursor..].find(".md") {
                let end = cursor + at + 3;
                let start = line[..end - 3]
                    .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '/' || c == '-'))
                    .map(|i| i + line[i..].chars().next().map(|c| c.len_utf8()).unwrap_or(1))
                    .unwrap_or(0);
                let token = &line[start..end];
                if token != ".md" {
                    citations += 1;
                    match resolve(token, path, &root, &docs, &by_name) {
                        Ok(Some(doc)) => {
                            let rest = &line[end..];
                            for id in cited_ids(rest) {
                                sections += 1;
                                if !has_heading(doc, &id) {
                                    problems.push(format!(
                                        "{}:{}: cites {} for section {}, which has no such heading",
                                        path.display(),
                                        n + 1,
                                        doc.path.strip_prefix(&root).unwrap().display(),
                                        id
                                    ));
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(why) => problems.push(format!(
                            "{}:{}: cites {} but {why}",
                            path.display(),
                            n + 1,
                            clean(token)
                        )),
                    }
                }
                cursor = end;
            }
            // Check path citations ending in .rs or .qnt when they contain `/`
            // and their first path component is a directory of this repository.
            for ext in [".rs", ".qnt"] {
                let mut cursor = 0usize;
                while let Some(at) = line[cursor..].find(ext) {
                    let end = cursor + at + ext.len();
                    let next_ok = line[end..]
                        .chars()
                        .next()
                        .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
                    let start = line[..end - ext.len()]
                        .rfind(|c: char| {
                            !(c.is_ascii_alphanumeric()
                                || c == '_'
                                || c == '.'
                                || c == '/'
                                || c == '-')
                        })
                        .map(|i| {
                            i + line[i..].chars().next().map(|c| c.len_utf8()).unwrap_or(1)
                        })
                        .unwrap_or(0);
                    let token = clean(&line[start..end]);
                    if next_ok && token != ext && token.contains('/') {
                        let from_dir = path.parent().unwrap_or(&root);
                        if first_component_is_ours(&root, &token) {
                            citations += 1;
                            let rel_candidate = normalize(from_dir, &token);
                            let root_candidate = normalize(&root, &token);
                            let in_shinkansen = path.starts_with(root.join("shinkansen"));
                            let src_candidate =
                                normalize(&root.join("shinkansen/src"), &token);
                            let session_candidate =
                                normalize(&root.join("shinkansen/src/client/session"), &token);
                            let exists = root_candidate.is_file()
                                || rel_candidate.is_file()
                                || (in_shinkansen
                                    && (src_candidate.is_file() || session_candidate.is_file()));
                            if !exists {
                                problems.push(format!(
                                    "{}:{}: cites {} but no such file",
                                    path.display(),
                                    n + 1,
                                    token
                                ));
                            }
                        }
                    }
                    cursor = end;
                }
            }
        }
    }

    assert!(
        problems.is_empty(),
        "{} documentation problems ({} citations, {} section citations checked):\n  {}",
        problems.len(),
        citations,
        sections,
        problems.join("\n  ")
    );
    // The gate must see the documentation: a silent pass is a broken walk.
    assert!(
        citations >= 80,
        "only {citations} citations found: is the walk broken?"
    );
}
