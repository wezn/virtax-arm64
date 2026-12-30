use quick_xml::Reader;
use quick_xml::events::Event;

/// An S3 error reply's code, as far as the client acts on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Code {
    NoSuchKey,
    NoSuchBucket,
    PreconditionFailed,
    ConditionalRequestConflict,
    SlowDown,
    InternalError,
    ServiceUnavailable,
    NotImplemented,
    MethodNotAllowed,
    InvalidWriteOffset,
    TooManyParts,
    ExpiredToken,
    RequestTimeout,
    Other(String),
}

impl Code {
    fn parse(text: &str) -> Self {
        match text {
            "NoSuchKey" => Self::NoSuchKey,
            "NoSuchBucket" => Self::NoSuchBucket,
            "PreconditionFailed" => Self::PreconditionFailed,
            "ConditionalRequestConflict" => Self::ConditionalRequestConflict,
            "SlowDown" => Self::SlowDown,
            "InternalError" => Self::InternalError,
            "ServiceUnavailable" => Self::ServiceUnavailable,
            "NotImplemented" => Self::NotImplemented,
            "MethodNotAllowed" => Self::MethodNotAllowed,
            "InvalidWriteOffset" => Self::InvalidWriteOffset,
            "TooManyParts" => Self::TooManyParts,
            "ExpiredToken" => Self::ExpiredToken,
            "RequestTimeout" => Self::RequestTimeout,
            other => Self::Other(other.to_owned()),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Problem {
    pub code: Option<Code>,
    pub message: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub key: String,
    pub size: u64,
    pub etag: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Listing {
    pub objects: Vec<Listed>,
    pub next: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotDeleted {
    pub key: String,
    pub code: Option<Code>,
    pub message: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Session {
    pub access_key: String,
    pub secret: String,
    pub token: String,
    pub expiration: String,
}

#[derive(Debug, thiserror::Error)]
pub enum XmlError {
    #[error("the reply is not XML: {0}")]
    Read(#[from] quick_xml::Error),
    #[error("the reply's text is not UTF-8")]
    Text,
    #[error("the reply lacks {0}")]
    Missing(&'static str),
    #[error("the reply's {0} is not a number")]
    Number(&'static str),
}

/// An element's text, with the path of the elements it is in and which
/// element each of them is (the count of elements opened before it).
struct Text {
    path: Vec<String>,
    opened: Vec<u64>,
    text: String,
}

impl Text {
    /// Which element holds this one `up` elements above it.
    fn within(&self, up: usize) -> Option<u64> {
        self.opened
            .len()
            .checked_sub(up + 1)
            .map(|at| self.opened[at])
    }
}

/// Every element's text with the path of the elements it is in, in order; the
/// replies S3 sends are flat enough that this is all their reading needs.
fn texts(body: &[u8]) -> Result<Vec<Text>, XmlError> {
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    let mut path: Vec<String> = Vec::new();
    let mut opened: Vec<u64> = Vec::new();
    let mut count = 0u64;
    let mut out: Vec<Text> = Vec::new();
    let mut joining = false;
    let push =
        |out: &mut Vec<Text>, joining: &mut bool, path: &[String], opened: &[u64], text: &str| {
            match out.last_mut() {
                Some(last) if *joining && last.path == path && last.opened == opened => {
                    last.text.push_str(text);
                }
                _ => out.push(Text {
                    path: path.to_vec(),
                    opened: opened.to_vec(),
                    text: text.to_owned(),
                }),
            }
            *joining = true;
        };
    loop {
        let event = reader.read_event()?;
        if !matches!(event, Event::Text(_) | Event::GeneralRef(_)) {
            joining = false;
        }
        match event {
            Event::Start(start) => {
                path.push(start.local_name().as_ref().to_owned());
                opened.push(count);
                count += 1;
            }
            Event::End(_) => {
                path.pop();
                opened.pop();
            }
            Event::Empty(empty) => {
                let mut at = path.clone();
                at.push(empty.local_name().as_ref().to_owned());
                let mut which = opened.clone();
                which.push(count);
                count += 1;
                out.push(Text {
                    path: at,
                    opened: which,
                    text: String::new(),
                });
            }
            Event::Text(text) => {
                push(
                    &mut out,
                    &mut joining,
                    &path,
                    &opened,
                    &text.xml10_content(),
                );
            }
            Event::GeneralRef(reference) => {
                let mut char = [0; 4];
                let text = match reference.resolve_char_ref().map_err(|_| XmlError::Text)? {
                    Some(found) => &*found.encode_utf8(&mut char),
                    None => match reference.as_ref() {
                        "amp" => "&",
                        "lt" => "<",
                        "gt" => ">",
                        "quot" => "\"",
                        "apos" => "'",
                        _ => "",
                    },
                };
                push(&mut out, &mut joining, &path, &opened, text);
            }
            Event::Eof => return Ok(out),
            _ => {}
        }
    }
}

fn ends(path: &[String], tail: &[&str]) -> bool {
    path.len() >= tail.len()
        && path[path.len() - tail.len()..]
            .iter()
            .zip(tail)
            .all(|(have, want)| have == want)
}

/// # Errors
///
/// When the body is not XML; a body with no `Code` gives an empty problem.
pub fn problem(body: &[u8]) -> Result<Problem, XmlError> {
    let mut problem = Problem::default();
    for Text { path, text, .. } in texts(body)? {
        if ends(&path, &["Error", "Code"]) {
            problem.code = Some(Code::parse(&text));
        } else if ends(&path, &["Error", "Message"]) {
            problem.message = Some(text);
        }
    }
    Ok(problem)
}

/// # Errors
///
/// When the body is not a ListObjectsV2 reply.
pub fn listing(body: &[u8]) -> Result<Listing, XmlError> {
    #[derive(Default)]
    struct Entry {
        key: Option<String>,
        size: Option<u64>,
        etag: Option<String>,
    }
    let mut listing = Listing::default();
    let mut truncated = false;
    // Each `Contents` is one object, its children in any order.
    let mut entries: Vec<(u64, Entry)> = Vec::new();
    for text in texts(body)? {
        let field = ["Key", "Size", "ETag"]
            .into_iter()
            .find(|field| ends(&text.path, &["Contents", field]));
        if let (Some(field), Some(contents)) = (field, text.within(1)) {
            if entries.last().is_none_or(|(at, _)| *at != contents) {
                entries.push((contents, Entry::default()));
            }
            let Some((_, entry)) = entries.last_mut() else {
                continue;
            };
            match field {
                "Key" => entry.key = Some(text.text),
                "Size" => {
                    entry.size = Some(text.text.parse().map_err(|_| XmlError::Number("Size"))?)
                }
                _ => entry.etag = Some(text.text),
            }
        } else if ends(&text.path, &["ListBucketResult", "IsTruncated"]) {
            truncated = text.text == "true";
        } else if ends(&text.path, &["ListBucketResult", "NextContinuationToken"]) {
            listing.next = Some(text.text);
        }
    }
    listing.objects = entries
        .into_iter()
        .filter_map(|(_, entry)| {
            Some(Listed {
                key: entry.key?,
                size: entry.size.unwrap_or(0),
                etag: entry.etag,
            })
        })
        .collect();
    if !truncated {
        listing.next = None;
    }
    Ok(listing)
}

/// The keys a DeleteObjects reply says were not deleted.
///
/// # Errors
///
/// When the body is not XML.
pub fn not_deleted(body: &[u8]) -> Result<Vec<NotDeleted>, XmlError> {
    #[derive(Default)]
    struct Entry {
        key: Option<String>,
        code: Option<Code>,
        message: Option<String>,
    }
    // Each `Error` is one key's, its children in any order.
    let mut entries: Vec<(u64, Entry)> = Vec::new();
    for text in texts(body)? {
        let field = ["Key", "Code", "Message"]
            .into_iter()
            .find(|field| ends(&text.path, &["DeleteResult", "Error", field]));
        let (Some(field), Some(error)) = (field, text.within(1)) else {
            continue;
        };
        if entries.last().is_none_or(|(at, _)| *at != error) {
            entries.push((error, Entry::default()));
        }
        let Some((_, entry)) = entries.last_mut() else {
            continue;
        };
        match field {
            "Key" => entry.key = Some(text.text),
            "Code" => entry.code = Some(Code::parse(&text.text)),
            _ => entry.message = Some(text.text),
        }
    }
    Ok(entries
        .into_iter()
        .filter_map(|(_, entry)| {
            Some(NotDeleted {
                key: entry.key?,
                code: entry.code,
                message: entry.message,
            })
        })
        .collect())
}

/// # Errors
///
/// When the body is not a CreateSession reply with its credentials.
pub fn session(body: &[u8]) -> Result<Session, XmlError> {
    let (mut access, mut secret, mut token, mut expiration) = (None, None, None, None);
    for Text { path, text, .. } in texts(body)? {
        if ends(&path, &["Credentials", "AccessKeyId"]) {
            access = Some(text);
        } else if ends(&path, &["Credentials", "SecretAccessKey"]) {
            secret = Some(text);
        } else if ends(&path, &["Credentials", "SessionToken"]) {
            token = Some(text);
        } else if ends(&path, &["Credentials", "Expiration"]) {
            expiration = Some(text);
        }
    }
    Ok(Session {
        access_key: access.ok_or(XmlError::Missing("AccessKeyId"))?,
        secret: secret.ok_or(XmlError::Missing("SecretAccessKey"))?,
        token: token.ok_or(XmlError::Missing("SessionToken"))?,
        expiration: expiration.ok_or(XmlError::Missing("Expiration"))?,
    })
}

/// The body of a DeleteObjects request, quiet so that only failures come back.
#[must_use]
pub fn delete_request(keys: &[&str]) -> Vec<u8> {
    let mut out = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Quiet>true</Quiet>"#,
    );
    for key in keys {
        out.push_str("<Object><Key>");
        out.push_str(&quick_xml::escape::escape(*key));
        out.push_str("</Key></Object>");
    }
    out.push_str("</Delete>");
    out.into_bytes()
}

#[cfg(test)]
#[path = "xml_tests.rs"]
mod tests;
