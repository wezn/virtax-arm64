use std::time::UNIX_EPOCH;

use bytes::Bytes;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use super::inside::{Entry, EntryType, FileFailed, FilePath, Files, Listed, MOST_PAGE, Settings};

const PIECE: u64 = 1 << 20;
const RECEIVED_AT_ONCE: usize = 64 * 1024;
const LONGEST_RECORD: u64 = 64 * 1024;
const PERMISSION_BITS: u32 = 0o7777;
/// A directory's owner's bits: read, write and enter.
const OWNER: u32 = 0o700;
const READY: u8 = 0;
const WARNING: u8 = 1;
const FATAL: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recursive {
    No,
    Yes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Times {
    Dropped,
    Kept,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Any,
    Directory,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scp {
    To {
        target: FilePath,
        recursive: Recursive,
        must_be: Target,
    },
    From {
        paths: Vec<FilePath>,
        recursive: Recursive,
        times: Times,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    To,
    From,
}

/// The scp a command line asks for, its words read as the shell would read
/// them, each a word of bytes: a path is the client's bytes, UTF-8 or not;
/// only `scp` and its flags are words of ASCII.
pub fn parse(command: impl AsRef<[u8]>) -> Option<Scp> {
    let words = shell_words(command.as_ref())?;
    let (program, rest) = words.split_first()?;
    let name = program.rsplit(|byte| *byte == b'/').next()?;
    if name != b"scp" {
        return None;
    }
    let mut direction = None;
    let mut recursive = Recursive::No;
    let mut times = Times::Dropped;
    let mut must_be = Target::Any;
    let mut paths = Vec::new();
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        match word.strip_prefix(b"-") {
            Some(b"-") => {
                paths.extend(words.by_ref().map(|path| in_machine(path)));
            }
            Some(flags) if !flags.is_empty() => {
                for flag in flags {
                    match flag {
                        b't' => direction = Some(Direction::To),
                        b'f' => direction = Some(Direction::From),
                        b'r' => recursive = Recursive::Yes,
                        b'p' => times = Times::Kept,
                        b'd' => must_be = Target::Directory,
                        b'v' => {}
                        _ => return None,
                    }
                }
            }
            _ => paths.push(in_machine(word)),
        }
    }
    match direction? {
        Direction::To => {
            let [target] = <[FilePath; 1]>::try_from(paths).ok()?;
            Some(Scp::To {
                target,
                recursive,
                must_be,
            })
        }
        Direction::From if paths.is_empty() => None,
        Direction::From => Some(Scp::From {
            paths,
            recursive,
            times,
        }),
    }
}

fn in_machine(word: &[u8]) -> FilePath {
    match word {
        b"~" => b".".to_vec(),
        _ => word.strip_prefix(b"~/").unwrap_or(word).to_vec(),
    }
}

/// `command`'s words as a shell reads them, quotes and escapes taken away;
/// none when it asks the shell for more than words (a pipe, a substitution,
/// a glob). What is no ASCII is a byte of its word as it came.
fn shell_words(command: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut words = Vec::new();
    let mut word: Option<Vec<u8>> = None;
    let mut bytes = command.iter().copied();
    while let Some(next) = bytes.next() {
        match next {
            b' ' | b'\t' | b'\n' => words.extend(word.take()),
            b'\'' => {
                let quoted = word.get_or_insert_with(Vec::new);
                loop {
                    match bytes.next()? {
                        b'\'' => break,
                        other => quoted.push(other),
                    }
                }
            }
            b'"' => {
                let quoted = word.get_or_insert_with(Vec::new);
                loop {
                    match bytes.next()? {
                        b'"' => break,
                        b'\\' => match bytes.next()? {
                            escaped @ (b'"' | b'\\' | b'$' | b'`') => quoted.push(escaped),
                            b'\n' => {}
                            other => {
                                quoted.push(b'\\');
                                quoted.push(other);
                            }
                        },
                        b'$' | b'`' => return None,
                        other => quoted.push(other),
                    }
                }
            }
            b'\\' => match bytes.next()? {
                b'\n' => {}
                escaped => word.get_or_insert_with(Vec::new).push(escaped),
            },
            b';' | b'|' | b'&' | b'<' | b'>' | b'(' | b')' | b'$' | b'`' | b'*' | b'?' | b'['
            | b'{' => {
                return None;
            }
            other => word.get_or_insert_with(Vec::new).push(other),
        }
    }
    words.extend(word);
    Some(words)
}

enum Record {
    /// The times of the file or directory that follows (scp -p): when it was
    /// modified and when accessed, in seconds.
    Time {
        modified: u64,
        accessed: u64,
    },
    File {
        mode: u32,
        size: u64,
        name: Vec<u8>,
    },
    Directory {
        mode: u32,
        name: Vec<u8>,
    },
    End,
    Warning,
    Fatal,
}

impl Record {
    fn parse(line: &[u8]) -> Option<Self> {
        let (&kind, rest) = line.split_first()?;
        match kind {
            b'T' => {
                let mut parts = rest.split(|byte| *byte == b' ');
                let mut number =
                    || -> Option<u64> { std::str::from_utf8(parts.next()?).ok()?.parse().ok() };
                let modified = number()?;
                let _ = number()?;
                let accessed = number()?;
                let _ = number()?;
                Some(Self::Time { modified, accessed })
            }
            b'E' => Some(Self::End),
            WARNING => Some(Self::Warning),
            FATAL => Some(Self::Fatal),
            b'C' | b'D' => {
                let mut parts = rest.splitn(3, |byte| *byte == b' ');
                let mode = u32::from_str_radix(std::str::from_utf8(parts.next()?).ok()?, 8).ok()?;
                let size: u64 = std::str::from_utf8(parts.next()?).ok()?.parse().ok()?;
                let name = parts.next()?.to_vec();
                let fine =
                    !name.is_empty() && !name.contains(&b'/') && name != b"." && name != b"..";
                if !fine {
                    return None;
                }
                let mode = mode & PERMISSION_BITS;
                match kind {
                    b'C' => Some(Self::File { mode, size, name }),
                    _ => Some(Self::Directory { mode, name }),
                }
            }
            _ => None,
        }
    }
}

enum Ack {
    Ready,
    Warning,
    Fatal,
}

#[derive(Debug)]
struct Broken;

impl From<std::io::Error> for Broken {
    fn from(_: std::io::Error) -> Self {
        Self
    }
}

struct Run<'a, R, W> {
    init: &'a Files,
    from: BufReader<R>,
    to: W,
    failed: u32,
}

/// How many directories below a path the client named are sent, at most:
/// one listing is held at each.
const MOST_DEPTH: usize = 64;

/// A directory being sent: its listing, and what is left of its page to send
/// (last first).
struct Level {
    path: FilePath,
    listed: Listed,
    waiting: Vec<FilePath>,
}

fn join(directory: &[u8], name: &[u8]) -> FilePath {
    let mut path = directory.to_vec();
    if path.last() != Some(&b'/') {
        path.push(b'/');
    }
    path.extend_from_slice(name);
    path
}

/// A path as a line of scp's says it: a control character in it, such as a
/// newline, written as a backslash and three octal digits, as OpenSSH's own
/// scp writes it, so that it stays within its line.
fn shown(path: &[u8]) -> String {
    String::from_utf8_lossy(path)
        .chars()
        .map(|char| match u32::from(char) {
            code if code < 0x20 || code == 0x7f => format!("\\{code:03o}"),
            _ => char.to_string(),
        })
        .collect()
}

/// Where a name to be sent comes from: the last part of a path the client
/// named, as given (`.`, `..` or `/` among them), or init's listing of a
/// directory.
#[derive(Clone, Copy)]
enum Named {
    Asked,
    Child,
}

/// Why a name cannot be sent as the name of one record, as a client takes
/// it: none when it can. One with a newline is skipped as OpenSSH's own scp
/// skips it, and for a path the client named that is all. A directory's
/// child that is empty, `.`, `..`, or has a slash or a zero byte is no name
/// of one file a directory can hold, and is skipped too.
fn unsendable(name: &[u8], named: Named) -> Option<&'static str> {
    if name.contains(&b'\n') {
        return Some("skipping, filename contains a newline");
    }
    if let Named::Asked = named {
        return None;
    }
    let whole = !name.is_empty()
        && name != b"."
        && name != b".."
        && !name.contains(&b'/')
        && !name.contains(&0);
    (!whole).then_some("skipping, not a name a directory can hold")
}

fn seconds(entry: &Entry) -> u64 {
    entry
        .modified
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

pub async fn serve<R, W>(init: &Files, scp: Scp, from_client: R, to_client: W) -> u32
where
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
{
    let mut run = Run {
        init,
        from: BufReader::new(from_client),
        to: to_client,
        failed: 0,
    };
    let ended = match scp {
        Scp::To {
            target,
            recursive,
            must_be,
        } => run.sink(target, recursive, must_be).await,
        Scp::From {
            paths,
            recursive,
            times,
        } => run.source(paths, recursive, times).await,
    };
    let _ = run.to.flush().await;
    match (ended, run.failed) {
        (Ok(()), 0) => 0,
        _ => 1,
    }
}

impl<R, W> Run<'_, R, W>
where
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
{
    async fn say(&mut self, bytes: &[u8]) -> Result<(), Broken> {
        self.to.write_all(bytes).await?;
        self.to.flush().await?;
        Ok(())
    }

    async fn ready(&mut self) -> Result<(), Broken> {
        self.say(&[READY]).await
    }

    async fn complain(&mut self, path: &[u8], why: &str) -> Result<(), Broken> {
        self.failed = self.failed.saturating_add(1);
        let line = format!("\u{1}scp: {}: {why}\n", shown(path));
        self.say(line.as_bytes()).await
    }

    async fn give_up(&mut self, why: &str) -> Broken {
        let line = format!("\u{2}scp: {why}\n");
        let _ = self.say(line.as_bytes()).await;
        Broken
    }

    async fn line(&mut self) -> Result<Option<Vec<u8>>, Broken> {
        let mut line = Vec::new();
        (&mut self.from)
            .take(LONGEST_RECORD)
            .read_until(b'\n', &mut line)
            .await?;
        if line.is_empty() {
            return Ok(None);
        }
        if line.pop() != Some(b'\n') {
            return Err(Broken);
        }
        Ok(Some(line))
    }

    async fn ack(&mut self) -> Result<Ack, Broken> {
        let mut byte = [0u8; 1];
        self.from.read_exact(&mut byte).await?;
        match byte {
            [READY] => Ok(Ack::Ready),
            [WARNING] => {
                self.line().await?;
                self.failed = self.failed.saturating_add(1);
                Ok(Ack::Warning)
            }
            _ => {
                self.line().await?;
                self.failed = self.failed.saturating_add(1);
                Ok(Ack::Fatal)
            }
        }
    }

    async fn proceed(&mut self) -> Result<bool, Broken> {
        match self.ack().await? {
            Ack::Ready => Ok(true),
            Ack::Warning => Ok(false),
            Ack::Fatal => Err(Broken),
        }
    }

    async fn sink(
        &mut self,
        target: FilePath,
        recursive: Recursive,
        must_be: Target,
    ) -> Result<(), Broken> {
        let target_is_directory = matches!(
            self.init.stat(target.clone()).await,
            Ok(Entry {
                target: Some(EntryType::Directory),
                ..
            })
        );
        if must_be == Target::Directory && !target_is_directory {
            self.complain(&target, "not a directory").await?;
            return Err(Broken);
        }
        // Each directory being received, with the times it is to have once
        // all in it is (scp -p); and the times of what comes next.
        let mut within: Vec<(FilePath, Option<Settings>)> = Vec::new();
        let mut times: Option<Settings> = None;
        self.ready().await?;
        while let Some(line) = self.line().await? {
            let Some(record) = Record::parse(&line) else {
                return Err(self.give_up("protocol error: unexpected record").await);
            };
            match record {
                Record::Time { modified, accessed } => {
                    let at =
                        |seconds| UNIX_EPOCH.checked_add(std::time::Duration::from_secs(seconds));
                    let (Some(modified), Some(accessed)) = (at(modified), at(accessed)) else {
                        return Err(self.give_up("protocol error: bad time").await);
                    };
                    times = Some(Settings {
                        modified: Some(modified),
                        accessed: Some(accessed),
                        ..Settings::default()
                    });
                    self.ready().await?;
                }
                Record::Warning => self.failed = self.failed.saturating_add(1),
                Record::Fatal => {
                    self.failed = self.failed.saturating_add(1);
                    return Ok(());
                }
                Record::End => {
                    let Some((directory, timed)) = within.pop() else {
                        return Err(self.give_up("protocol error: unexpected end").await);
                    };
                    match self.timed(&directory, timed).await {
                        Ok(()) => self.ready().await?,
                        Err(failed) => self.complain(&directory, &failed.to_string()).await?,
                    }
                }
                Record::Directory { mode, name } => {
                    if recursive == Recursive::No {
                        return Err(self.give_up("received a directory without -r").await);
                    }
                    let path = match (within.last(), target_is_directory) {
                        (Some((directory, _)), _) => join(directory, &name),
                        (None, true) => join(&target, &name),
                        (None, false) => target.clone(),
                    };
                    let made = match self.made_directory(&path, mode).await {
                        Ok(made) => made,
                        Err(failed) => {
                            self.complain(&path, &failed.to_string()).await?;
                            return Err(Broken);
                        }
                    };
                    // One made with its owner's bits added is given the mode
                    // sent once all in it is received, with its times.
                    let mut settings = times.take();
                    if made && mode & OWNER != OWNER {
                        settings.get_or_insert_with(Settings::default).mode = Some(mode);
                    }
                    within.push((path, settings));
                    self.ready().await?;
                }
                Record::File { mode, size, name } => {
                    let path = match (within.last(), target_is_directory) {
                        (Some((directory, _)), _) => join(directory, &name),
                        (None, true) => join(&target, &name),
                        (None, false) => target.clone(),
                    };
                    self.ready().await?;
                    let written = self.receive(path.clone(), mode, size).await?;
                    let sent = self.ack().await?;
                    let timed = times.take();
                    let written = match written {
                        Ok(()) => self.timed(&path, timed).await,
                        failed => failed,
                    };
                    // A client that could not read its file whole says so
                    // with a warning in place of the zero byte, and waits for
                    // the answer as after one: what became of the file.
                    match (written, sent) {
                        (Ok(()), Ack::Ready | Ack::Warning) => self.ready().await?,
                        (Err(failed), Ack::Ready | Ack::Warning) => {
                            self.complain(&path, &failed.to_string()).await?;
                        }
                        (_, Ack::Fatal) => return Err(Broken),
                    }
                }
            }
        }
        Ok(())
    }

    /// Gives what was received at `path` the times its T record said, if it
    /// came with one: done in the machine or refused, never let fall.
    async fn timed(&self, path: &FilePath, times: Option<Settings>) -> Result<(), FileFailed> {
        match times {
            Some(times) => self.init.set(path.clone(), times).await.map(|_| ()),
            None => Ok(()),
        }
    }

    /// The directory at `path`, made if it is not there: whether it was
    /// made. One made is made so that its owner may read, write and enter
    /// it while what is in it arrives, as OpenSSH's sink makes it, whatever
    /// mode was sent: the session's user may write in a directory sent
    /// without its owner's write bit.
    async fn made_directory(&self, path: &FilePath, mode: u32) -> Result<bool, FileFailed> {
        match self.init.stat(path.clone()).await {
            Ok(Entry {
                target: Some(EntryType::Directory),
                ..
            }) => Ok(false),
            Ok(_) => Err(FileFailed::Exists(path.clone())),
            Err(FileFailed::NotFound(_)) => self
                .init
                .mkdir(path.clone(), Some(mode | OWNER))
                .await
                .map(|_| true),
            Err(failed) => Err(failed),
        }
    }

    async fn receive(
        &mut self,
        path: FilePath,
        mode: u32,
        size: u64,
    ) -> Result<Result<(), FileFailed>, Broken> {
        let (send, arrive) = mpsc::channel::<Bytes>(4);
        let from = &mut self.from;
        let reading = async move {
            let mut send = Some(send);
            let mut left = size;
            let mut buffer = vec![0u8; RECEIVED_AT_ONCE];
            while left > 0 {
                let most =
                    usize::try_from(left.min(RECEIVED_AT_ONCE as u64)).unwrap_or(RECEIVED_AT_ONCE);
                let window = buffer.get_mut(..most).ok_or(Broken)?;
                let read = from.read(window).await?;
                if read == 0 {
                    return Err(Broken);
                }
                let chunk = Bytes::copy_from_slice(window.get(..read).ok_or(Broken)?);
                if let Some(sending) = &send
                    && sending.send(chunk).await.is_err()
                {
                    send = None;
                }
                left -= read as u64;
            }
            Ok::<(), Broken>(())
        };
        let (written, read) = tokio::join!(
            self.init.write(path, Some(mode), Some(size), false, arrive),
            reading
        );
        read?;
        Ok(written.map(|_| ()))
    }

    async fn source(
        &mut self,
        paths: Vec<FilePath>,
        recursive: Recursive,
        times: Times,
    ) -> Result<(), Broken> {
        if !self.proceed().await? {
            return Err(Broken);
        }
        for path in paths {
            self.send_path(path, recursive, times).await?;
        }
        Ok(())
    }

    async fn send_path(
        &mut self,
        path: FilePath,
        recursive: Recursive,
        times: Times,
    ) -> Result<(), Broken> {
        let entry = match self.init.stat(path.clone()).await {
            Ok(entry) => entry,
            Err(failed) => return self.complain(&path, &failed.to_string()).await,
        };
        match (entry.target, recursive) {
            (Some(EntryType::File), _) => self.send_file(&path, &entry, Named::Asked, times).await,
            (Some(EntryType::Directory), Recursive::Yes) => {
                self.send_directory(path, &entry, times).await
            }
            (Some(EntryType::Directory), Recursive::No)
            | (Some(EntryType::Symlink | EntryType::Other) | None, _) => {
                self.complain(&path, "not a regular file").await
            }
        }
    }

    async fn send_times(&mut self, entry: &Entry, times: Times) -> Result<bool, Broken> {
        match times {
            Times::Dropped => Ok(true),
            Times::Kept => {
                let at = seconds(entry);
                self.say(format!("T{at} 0 {at} 0\n").as_bytes()).await?;
                self.proceed().await
            }
        }
    }

    /// Sends the directory at `path` and all below it, each taken from as it
    /// is sent, a page at a time. What is held is a listing and the rest of
    /// its page at each depth being sent, and at most MOST_DEPTH below the
    /// one named: one deeper is refused, whatever paths init gives as a
    /// directory's children (its own, or ever deeper ones). The depths are
    /// kept here, not on the stack, so that no depth can exhaust it.
    async fn send_directory(
        &mut self,
        path: FilePath,
        entry: &Entry,
        times: Times,
    ) -> Result<(), Broken> {
        let mut levels = Vec::new();
        levels.extend(
            self.opened_directory(path, entry, Named::Asked, times)
                .await?,
        );
        loop {
            let depth = levels.len();
            let Some(level) = levels.last_mut() else {
                break;
            };
            if let Some(child) = level.waiting.pop() {
                let entry = match self.init.stat(child.clone()).await {
                    Ok(entry) => entry,
                    Err(failed) => {
                        self.complain(&child, &failed.to_string()).await?;
                        continue;
                    }
                };
                match entry.target {
                    Some(EntryType::File) => {
                        self.send_file(&child, &entry, Named::Child, times).await?;
                    }
                    Some(EntryType::Directory) if depth > MOST_DEPTH => {
                        self.complain(&child, "too many levels of directories")
                            .await?;
                    }
                    Some(EntryType::Directory) => {
                        levels.extend(
                            self.opened_directory(child, &entry, Named::Child, times)
                                .await?,
                        );
                    }
                    Some(EntryType::Symlink | EntryType::Other) | None => {
                        self.complain(&child, "not a regular file").await?;
                    }
                }
                continue;
            }
            match level.listed.page(MOST_PAGE).await {
                Ok(page) if !page.is_empty() => {
                    level.waiting = page.into_iter().rev().map(|child| child.path).collect();
                    continue;
                }
                Ok(_) => {}
                // Told as a failure, never as the directory's end.
                Err(failed) => {
                    let path = level.path.clone();
                    self.complain(&path, &failed.to_string()).await?;
                }
            }
            levels.pop();
            self.say(b"E\n").await?;
            self.proceed().await?;
        }
        Ok(())
    }

    /// The directory at `path` listed and its record sent; None where it is
    /// refused, by init or by the client.
    async fn opened_directory(
        &mut self,
        path: FilePath,
        entry: &Entry,
        named: Named,
        times: Times,
    ) -> Result<Option<Level>, Broken> {
        if let Some(why) = unsendable(&entry.name, named) {
            self.complain(&path, why).await?;
            return Ok(None);
        }
        let listed = match self.init.listing(path.clone()).await {
            Ok(listed) => listed,
            Err(failed) => {
                self.complain(&path, &failed.to_string()).await?;
                return Ok(None);
            }
        };
        if !self.send_times(entry, times).await? {
            return Ok(None);
        }
        let mut record = format!("D{:04o} 0 ", entry.mode & PERMISSION_BITS).into_bytes();
        record.extend_from_slice(&entry.name);
        record.push(b'\n');
        self.say(&record).await?;
        if !self.proceed().await? {
            return Ok(None);
        }
        Ok(Some(Level {
            path,
            listed,
            waiting: Vec::new(),
        }))
    }

    /// Sends the file at `path`, read once from its start to its end: every
    /// byte is of the file that was there when it was opened, whatever is
    /// renamed over the path or removed from it meanwhile.
    async fn send_file(
        &mut self,
        path: &FilePath,
        named: &Entry,
        from: Named,
        times: Times,
    ) -> Result<(), Broken> {
        if let Some(why) = unsendable(&named.name, from) {
            return self.complain(path, why).await;
        }
        let mut streamed = match self.init.stream(path.clone()).await {
            Ok(streamed) => streamed,
            Err(failed) => return self.complain(path, &failed.to_string()).await,
        };
        let entry = Entry {
            name: named.name.clone(),
            ..streamed.entry.clone()
        };
        if !self.send_times(&entry, times).await? {
            return Ok(());
        }
        let size = entry.size;
        let mut record = format!("C{:04o} {size} ", entry.mode & PERMISSION_BITS).into_bytes();
        record.extend_from_slice(&entry.name);
        record.push(b'\n');
        self.say(&record).await?;
        if !self.proceed().await? {
            return Ok(());
        }
        let mut sent = 0u64;
        let mut trouble = None;
        while sent < size {
            let piece = match &trouble {
                Some(_) => None,
                None => match streamed.bytes.recv().await {
                    Some(Ok(piece)) => Some(piece),
                    Some(Err(failed)) => {
                        trouble = Some(failed.to_string());
                        None
                    }
                    None => {
                        trouble = Some("the file shrank while it was read".to_owned());
                        None
                    }
                },
            };
            let left = size - sent;
            let piece = match piece {
                Some(piece) => piece.slice(
                    ..usize::try_from(left)
                        .unwrap_or(piece.len())
                        .min(piece.len()),
                ),
                None => Bytes::from(vec![0u8; usize::try_from(left.min(PIECE)).unwrap_or(0)]),
            };
            self.to.write_all(&piece).await?;
            sent += piece.len() as u64;
        }
        drop(streamed);
        match trouble {
            None => self.ready().await?,
            Some(why) => self.complain(path, &why).await?,
        }
        self.proceed().await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use virtax_machine::MachineId;

    use super::*;
    use crate::gateway::inside::Backend;

    fn init(root: &std::path::Path) -> Files {
        Backend::fake(root.to_path_buf())
            .init(&MachineId::from("m"))
            .files(None)
    }

    #[test]
    fn the_commands_of_legacy_scp_are_read() {
        assert_eq!(
            parse("scp -v -t -- /home/a"),
            Some(Scp::To {
                target: b"/home/a".to_vec(),
                recursive: Recursive::No,
                must_be: Target::Any,
            })
        );
        assert_eq!(
            parse("scp -r -p -f 'a b' ~/c"),
            Some(Scp::From {
                paths: vec![b"a b".to_vec(), b"c".to_vec()],
                recursive: Recursive::Yes,
                times: Times::Kept,
            })
        );
        assert_eq!(parse("scp -f a; rm -rf /"), None);
        assert_eq!(parse("scp -t"), None);
        assert_eq!(parse("ls -t a"), None);
        assert_eq!(parse("scp -x -t a"), None);
    }

    #[tokio::test]
    async fn paths_that_are_not_utf8_are_taken_as_their_bytes_both_ways() {
        use std::os::unix::ffi::OsStrExt;
        let named = |bytes: &[u8]| std::ffi::OsStr::from_bytes(bytes).to_owned();
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(named(b"caf\xe8"))).unwrap();
        std::fs::create_dir(root.path().join(named(b"caf\xe9"))).unwrap();
        std::fs::write(root.path().join(named(b"caf\xe9/f\xff")), b"theirs").unwrap();

        let files = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse(b"scp -t /caf\xe8").unwrap();
        let serving =
            tokio::spawn(async move { serve(&files, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        let mut byte = [0u8; 1];
        for sent in [&b""[..], b"C0644 4 a.txt\n", b"mine\0"] {
            writes.write_all(sent).await.unwrap();
            reads.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte, [0], "after {sent:?}");
        }
        writes.shutdown().await.unwrap();
        assert_eq!(serving.await.unwrap(), 0);
        assert_eq!(
            std::fs::read(root.path().join(named(b"caf\xe8/a.txt"))).unwrap(),
            b"mine",
            "written into its own directory"
        );

        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse(b"scp -f '/caf\xe9/f\xff'").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        writes.write_all(&[0]).await.unwrap();
        let mut reads = BufReader::new(&mut reads);
        let mut line = Vec::new();
        reads.read_until(b'\n', &mut line).await.unwrap();
        assert!(line.ends_with(b" 6 f\xff\n"), "the record: {line:?}");
        writes.write_all(&[0]).await.unwrap();
        let mut sent = [0u8; 7];
        reads.read_exact(&mut sent).await.unwrap();
        assert_eq!(&sent, b"theirs\0");
        writes.write_all(&[0]).await.unwrap();
        writes.shutdown().await.unwrap();
        assert_eq!(serving.await.unwrap(), 0);
    }

    #[tokio::test]
    async fn files_sent_to_the_machine_are_written_into_the_directory() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("in")).unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -r -t /in").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });

        let (mut reads, mut writes) = tokio::io::split(client);
        let mut byte = [0u8; 1];
        let mut expect_ready = async |reads: &mut tokio::io::ReadHalf<tokio::io::DuplexStream>| {
            reads.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte, [0]);
        };
        expect_ready(&mut reads).await;
        writes.write_all(b"C0600 5 a.txt\n").await.unwrap();
        expect_ready(&mut reads).await;
        writes.write_all(b"hello\0").await.unwrap();
        expect_ready(&mut reads).await;
        writes.write_all(b"D0755 0 sub\n").await.unwrap();
        expect_ready(&mut reads).await;
        writes.write_all(b"T1 0 1 0\n").await.unwrap();
        expect_ready(&mut reads).await;
        writes.write_all(b"C0644 3 b\n").await.unwrap();
        expect_ready(&mut reads).await;
        writes.write_all(b"xyz\0").await.unwrap();
        expect_ready(&mut reads).await;
        writes.write_all(b"E\n").await.unwrap();
        expect_ready(&mut reads).await;
        writes.shutdown().await.unwrap();

        assert_eq!(serving.await.unwrap(), 0);
        assert_eq!(
            std::fs::read(root.path().join("in/a.txt")).unwrap(),
            b"hello"
        );
        assert_eq!(std::fs::read(root.path().join("in/sub/b")).unwrap(), b"xyz");
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(root.path().join("in/a.txt"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    /// A client that could not read a file whole (a file cut while it was
    /// read, or one of sysfs that says more than it gives) sends a warning in
    /// place of the zero byte after its bytes, and waits for the answer as
    /// after one: it is answered, and the copy goes on with what follows.
    #[tokio::test]
    async fn a_file_its_client_could_not_read_whole_is_answered_and_the_copy_goes_on() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("in")).unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -t /in").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        let mut byte = [0u8; 1];
        reads.read_exact(&mut byte).await.unwrap();
        for sent in [
            &b"C0644 4 address\n"[..],
            b"00:0\x01scp: address: Broken pipe\n",
            b"C0644 4 next.txt\n",
            b"next\0",
        ] {
            writes.write_all(sent).await.unwrap();
            let answered = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                reads.read_exact(&mut byte),
            )
            .await;
            assert!(
                answered.is_ok(),
                "no answer after {}",
                String::from_utf8_lossy(sent)
            );
            assert_eq!(byte, [0], "after {}", String::from_utf8_lossy(sent));
        }
        writes.shutdown().await.unwrap();
        assert_eq!(
            serving.await.unwrap(),
            1,
            "a copy with a warning ends as one that failed"
        );
        assert_eq!(
            std::fs::read(root.path().join("in/next.txt")).unwrap(),
            b"next"
        );
        assert_eq!(
            std::fs::read(root.path().join("in/address")).unwrap(),
            b"00:0"
        );
    }

    /// The times a client sends with -p (T records) are given in the machine
    /// to the file and the directory they come before: a directory's once
    /// all in it is received.
    #[tokio::test]
    async fn the_times_sent_with_p_are_given_to_what_is_received() {
        use std::os::unix::fs::MetadataExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("in")).unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -r -p -t /in").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        let mut byte = [0u8; 1];
        reads.read_exact(&mut byte).await.unwrap();
        for sent in [
            &b"T100 0 200 0\n"[..],
            b"D0755 0 sub\n",
            b"T300 0 400 0\n",
            b"C0644 3 b\n",
            b"xyz\0",
            b"E\n",
        ] {
            writes.write_all(sent).await.unwrap();
            reads.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte, [0], "after {}", String::from_utf8_lossy(sent));
        }
        writes.shutdown().await.unwrap();
        assert_eq!(serving.await.unwrap(), 0);
        let file = std::fs::metadata(root.path().join("in/sub/b")).unwrap();
        assert_eq!((file.mtime(), file.atime()), (300, 400));
        let directory = std::fs::metadata(root.path().join("in/sub")).unwrap();
        assert_eq!((directory.mtime(), directory.atime()), (100, 200));
    }

    /// A directory sent without its owner's write bit (Go's module cache is
    /// full of them) arrives with everything in it, and with the mode sent:
    /// it is made writable by its owner while what is in it arrives, as
    /// OpenSSH's sink makes it, and given the mode once all of it has. Run
    /// as root it passes either way, for root may write in it.
    #[tokio::test]
    async fn a_directory_without_its_owners_write_bit_arrives_with_what_is_in_it() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("in")).unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -r -t /in").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        let mut byte = [0u8; 1];
        // Each answer is waited for a few seconds at most: a sink that gives
        // none fails the test, never stalls it.
        let within = std::time::Duration::from_secs(5);
        tokio::time::timeout(within, reads.read_exact(&mut byte))
            .await
            .expect("the sink is ready")
            .unwrap();
        for sent in [&b"D0555 0 mod\n"[..], b"C0444 3 a.go\n", b"go!\0", b"E\n"] {
            writes.write_all(sent).await.unwrap();
            tokio::time::timeout(within, reads.read_exact(&mut byte))
                .await
                .unwrap_or_else(|_| panic!("no answer after {}", String::from_utf8_lossy(sent)))
                .unwrap();
            assert_eq!(byte, [0], "after {}", String::from_utf8_lossy(sent));
        }
        writes.shutdown().await.unwrap();
        let status = tokio::time::timeout(within, serving)
            .await
            .expect("the sink ends once the client has")
            .unwrap();
        let mode = |path: &str| {
            std::fs::metadata(root.path().join(path))
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        let file = std::fs::read(root.path().join("in/mod/a.go"));
        // Let the test's directory be removed whatever happened.
        let directory = mode("in/mod");
        std::fs::set_permissions(
            root.path().join("in/mod"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        assert_eq!(status, 0);
        assert_eq!(file.unwrap(), b"go!");
        assert_eq!(directory, 0o555);
    }

    /// A T record with a time past what a clock holds is given up as scp
    /// gives up a record it cannot read, and nothing panics.
    #[tokio::test]
    async fn a_time_past_any_clock_is_a_protocol_error() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("in")).unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -p -t /in").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        let mut byte = [0u8; 1];
        reads.read_exact(&mut byte).await.unwrap();
        writes
            .write_all(b"T18446744073709551615 0 0 0\n")
            .await
            .unwrap();
        let mut said = Vec::new();
        reads.read_to_end(&mut said).await.unwrap();
        assert!(
            String::from_utf8_lossy(&said).contains("protocol error: bad time"),
            "{said:?}"
        );
        assert_eq!(serving.await.expect("no panic"), 1);
    }

    /// Every record sent is one line: a name with a newline is skipped as
    /// OpenSSH's own scp skips it, said in a warning that is one line too,
    /// and the files beside it are sent.
    #[tokio::test]
    async fn each_name_sent_is_one_record() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("out")).unwrap();
        std::fs::write(root.path().join("out/a\nC0644 4 b"), b"x").unwrap();
        std::fs::write(root.path().join("out/kept"), b"y").unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -r -f /out").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        writes.write_all(&[0]).await.unwrap();
        let mut reads = BufReader::new(&mut reads);
        let mut lines = Vec::new();
        loop {
            let mut line = Vec::new();
            if reads.read_until(b'\n', &mut line).await.unwrap() == 0 {
                break;
            }
            if line.first() != Some(&1) {
                writes.write_all(&[0]).await.unwrap();
            }
            if line.first() == Some(&b'C') {
                let mut contents = [0u8; 2];
                reads.read_exact(&mut contents).await.unwrap();
                assert_eq!(&contents, b"y\0");
                writes.write_all(&[0]).await.unwrap();
            }
            lines.push(String::from_utf8_lossy(&line).into_owned());
        }
        // Whatever order the directory lists them in.
        lines[1..3].sort_unstable_by_key(|line| line.starts_with('C'));
        assert_eq!(
            lines,
            [
                "D0755 0 out\n".to_owned(),
                "\u{1}scp: /out/a\\012C0644 4 b: skipping, filename contains a newline\n"
                    .to_owned(),
                "C0644 1 kept\n".to_owned(),
                "E\n".to_owned(),
            ]
        );
        assert_eq!(serving.await.unwrap(), 1);
    }

    /// A path the client names is sent by its last part as given, as
    /// OpenSSH's own source sends it: `scp -r host:. backup/` sends the
    /// home as `D… .` and all in it.
    #[tokio::test]
    async fn the_home_named_as_dot_is_sent_whole() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(root.path().join("kept"), b"y").unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -r -f .").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });
        let (mut reads, mut writes) = tokio::io::split(client);
        writes.write_all(&[0]).await.unwrap();
        let mut reads = BufReader::new(&mut reads);
        let mut lines = Vec::new();
        loop {
            let mut line = Vec::new();
            if reads.read_until(b'\n', &mut line).await.unwrap() == 0 {
                break;
            }
            writes.write_all(&[0]).await.unwrap();
            if line.first() == Some(&b'C') {
                let mut contents = [0u8; 2];
                reads.read_exact(&mut contents).await.unwrap();
                assert_eq!(&contents, b"y\0");
                writes.write_all(&[0]).await.unwrap();
            }
            lines.push(String::from_utf8_lossy(&line).into_owned());
        }
        assert_eq!(lines, ["D0755 0 .\n", "C0644 1 kept\n", "E\n"]);
        assert_eq!(serving.await.unwrap(), 0);
    }

    /// A file sent from the machine is one file from its opening to its end:
    /// a new file renamed over its path while it is sent changes nothing of
    /// what is sent.
    #[tokio::test]
    async fn a_file_sent_is_the_one_opened_whatever_is_renamed_over_its_path() {
        const SIZE: usize = 3 << 20;
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("state"), vec![b'A'; SIZE]).unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -f /state").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });

        let (mut reads, mut writes) = tokio::io::split(client);
        writes.write_all(&[0]).await.unwrap();
        let mut reads = BufReader::new(&mut reads);
        let mut line = Vec::new();
        reads.read_until(b'\n', &mut line).await.unwrap();
        assert!(line.ends_with(format!(" {SIZE} state\n").as_bytes()));
        writes.write_all(&[0]).await.unwrap();
        // Half of the first piece read: the rest of it, and the pieces after,
        // are sent only once the file has been replaced.
        let mut sent = vec![0u8; 1 << 19];
        reads.read_exact(&mut sent).await.unwrap();
        std::fs::write(root.path().join("state.new"), vec![b'B'; SIZE]).unwrap();
        std::fs::rename(root.path().join("state.new"), root.path().join("state")).unwrap();
        let mut rest = vec![0u8; SIZE - sent.len() + 1];
        reads.read_exact(&mut rest).await.unwrap();
        sent.extend_from_slice(&rest);
        assert_eq!(sent.pop(), Some(0), "the file is said to be whole");
        let other = sent.iter().position(|byte| *byte != b'A');
        assert_eq!(
            other, None,
            "bytes from the file renamed over the path were sent"
        );
        writes.write_all(&[0]).await.unwrap();
        drop(writes);
        assert_eq!(serving.await.unwrap(), 0);
    }

    #[tokio::test]
    async fn files_sent_from_the_machine_come_with_their_records() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("out")).unwrap();
        std::fs::write(root.path().join("out/f"), b"contents").unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -r -f /out /missing").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });

        let (mut reads, mut writes) = tokio::io::split(client);
        writes.write_all(&[0]).await.unwrap();
        let mut reads = BufReader::new(&mut reads);
        let mut line = Vec::new();
        reads.read_until(b'\n', &mut line).await.unwrap();
        assert!(line.starts_with(b"D") && line.ends_with(b" 0 out\n"));
        writes.write_all(&[0]).await.unwrap();
        line.clear();
        reads.read_until(b'\n', &mut line).await.unwrap();
        assert!(line.starts_with(b"C") && line.ends_with(b" 8 f\n"));
        writes.write_all(&[0]).await.unwrap();
        let mut contents = [0u8; 9];
        reads.read_exact(&mut contents).await.unwrap();
        assert_eq!(&contents, b"contents\0");
        writes.write_all(&[0]).await.unwrap();
        line.clear();
        reads.read_until(b'\n', &mut line).await.unwrap();
        assert_eq!(line, b"E\n");
        writes.write_all(&[0]).await.unwrap();
        line.clear();
        reads.read_until(b'\n', &mut line).await.unwrap();
        assert!(line.starts_with(b"\x01scp: /missing: "));

        assert_eq!(serving.await.unwrap(), 1);
    }

    /// A directory more than MOST_DEPTH below the one named is refused as scp
    /// refuses (a warning, and one more failed), and what is above it is
    /// still sent whole: whatever init gives as children, no more than so
    /// many listings are held at once.
    #[tokio::test]
    async fn directories_deeper_than_the_most_are_refused() {
        let root = tempfile::tempdir().unwrap();
        let mut deepest = root.path().join("out");
        for _ in 0..MOST_DEPTH + 2 {
            deepest.push("d");
        }
        std::fs::create_dir_all(&deepest).unwrap();
        let init = init(root.path());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (server_reads, server_writes) = tokio::io::split(server);
        let scp = parse("scp -r -f /out").unwrap();
        let serving =
            tokio::spawn(async move { serve(&init, scp, server_reads, server_writes).await });

        let (mut reads, mut writes) = tokio::io::split(client);
        writes.write_all(&[0]).await.unwrap();
        let mut reads = BufReader::new(&mut reads);
        let (mut opened, mut ended, mut refused) = (0, 0, Vec::new());
        loop {
            let mut line = Vec::new();
            if reads.read_until(b'\n', &mut line).await.unwrap() == 0 {
                break;
            }
            match line.first() {
                Some(b'D') => opened += 1,
                Some(b'E') => ended += 1,
                Some(1) => refused.push(String::from_utf8_lossy(&line).into_owned()),
                other => panic!("unexpected {other:?}: {line:?}"),
            }
            if line.first() != Some(&1) {
                writes.write_all(&[0]).await.unwrap();
            }
        }
        assert_eq!(
            opened,
            MOST_DEPTH + 1,
            "the named one and MOST_DEPTH below it"
        );
        assert_eq!(ended, opened, "each sent whole");
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert!(
            refused[0].ends_with(": too many levels of directories\n"),
            "{refused:?}"
        );
        assert_eq!(serving.await.unwrap(), 1);
    }
}
