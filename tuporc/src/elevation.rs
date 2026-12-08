use std::env;
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::ptr;

use windows_sys::Win32::UI::{Shell::ShellExecuteW, WindowsAndMessaging::SW_SHOWNORMAL};

pub(crate) fn relaunch() -> io::Result<()> {
    let exe = env::current_exe()?;
    let cwd = env::current_dir()?;
    let exe: Vec<_> = exe.as_os_str().encode_wide().chain([0]).collect();
    let cwd: Vec<_> = cwd.as_os_str().encode_wide().chain([0]).collect();

    let parameters = elevated_parameters(env::args_os().skip(1));
    let verb: Vec<_> = "runas".encode_utf16().chain([0]).collect();

    // These pointers refer to NUL-terminated buffers that live through this call.
    let result = unsafe {
        ShellExecuteW(
            ptr::null_mut(),
            verb.as_ptr(),
            exe.as_ptr(),
            parameters.as_ptr(),
            cwd.as_ptr(),
            SW_SHOWNORMAL,
        )
    };
    check_launch_result(result as isize)
}

fn check_launch_result(status: isize) -> io::Result<()> {
    if status <= 32 {
        return Err(io::Error::other(format!("Windows shell status {status}")));
    }
    Ok(())
}

fn elevated_parameters(args: impl IntoIterator<Item = OsString>) -> Vec<u16> {
    let mut parameters: Vec<_> = "--elevated".encode_utf16().collect();
    for arg in args {
        parameters.push(b' ' as u16);
        append_argument(&mut parameters, &arg);
    }
    parameters.push(0);
    parameters
}

fn append_argument(command_line: &mut Vec<u16>, arg: &OsStr) {
    const QUOTE: u16 = b'"' as u16;
    const BACKSLASH: u16 = b'\\' as u16;

    command_line.push(QUOTE);
    let mut backslashes = 0;
    for unit in arg.encode_wide() {
        if unit == BACKSLASH {
            backslashes += 1;
            continue;
        }
        // A literal quote needs an escape and doubles preceding backslashes.
        let count = if unit == QUOTE {
            2 * backslashes + 1
        } else {
            backslashes
        };
        command_line.extend(std::iter::repeat_n(BACKSLASH, count));
        command_line.push(unit);
        backslashes = 0;
    }
    command_line.extend(std::iter::repeat_n(BACKSLASH, 2 * backslashes));
    command_line.push(QUOTE);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn returns_an_error_when_windows_refuses_to_launch() {
        assert!(check_launch_result(5).is_err());
        assert!(check_launch_result(32).is_err());
        assert!(check_launch_result(33).is_ok());
    }

    #[test]
    fn puts_elevation_flag_before_the_update_subcommand() {
        let parameters = elevated_parameters(["upd", "."].map(OsString::from));
        assert_eq!(
            String::from_utf16(&parameters).unwrap(),
            "--elevated \"upd\" \".\"\0"
        );
    }

    #[test]
    fn quotes_update_arguments_for_windows() {
        for (arg, expected) in [
            (".", r#"".""#),
            ("", r#""""#),
            (r"C:\build folder\", r#""C:\build folder\\""#),
            (r#"a\"b"#, r#""a\\\"b""#),
            ("$name; résumé", r#""$name; résumé""#),
        ] {
            let mut command_line = Vec::new();
            append_argument(&mut command_line, OsStr::new(arg));
            assert_eq!(String::from_utf16(&command_line).unwrap(), expected);
        }
    }
}
