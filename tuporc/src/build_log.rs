use parking_lot::Mutex;
use std::fmt;
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

static FILE: Mutex<Option<File>> = Mutex::new(None);

pub(crate) fn start(path: &Path, command: &str) -> io::Result<()> {
    let mut file = File::create(path)?;
    writeln!(file, "Command: {command}")?;
    if let Ok(exe) = std::env::current_exe() {
        writeln!(file, "tuporc: {}", exe.display())?;
    }
    // Launcher-specific diagnostics belong in the file only.
    if let Ok(context) = std::env::var("TUPORC_LOG_CONTEXT") {
        for line in context.lines() {
            writeln!(file, "{}", console::strip_ansi_codes(line))?;
        }
    }
    *FILE.lock() = Some(file);
    Ok(())
}

fn write_to_file(write: impl FnOnce(&mut File) -> io::Result<()>) {
    let mut file = FILE.lock();
    if let Some(log) = file.as_mut() {
        if let Err(error) = write(log) {
            *file = None;
            eprintln!("Could not write the build log: {error}");
        }
    }
}

pub(crate) fn line(message: fmt::Arguments<'_>) {
    write_to_file(|file| writeln!(file, "{}", console::strip_ansi_codes(&message.to_string())));
}

pub(crate) fn stdout(message: fmt::Arguments<'_>) {
    line(message);
    println!("{message}");
}

pub(crate) fn stderr(message: fmt::Arguments<'_>) {
    line(message);
    eprintln!("{message}");
}

pub(crate) struct LogStderr;

impl Write for LogStderr {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        io::stderr().write_all(bytes)?;
        write_to_file(|file| file.write_all(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        io::stderr().flush()
    }
}
