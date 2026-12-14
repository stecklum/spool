use std::{io, path::Path};

use spool::broker::store::backup::{create, verify};

pub(super) fn run(args: &[&str]) -> io::Result<()> {
    let version = match args {
        ["create", "--source", source, "--output", output] => {
            create(Path::new(source), Path::new(output))?
        }
        ["verify", path] => verify(Path::new(path))?,
        ["verify", path, "--expect-schema", expected] => {
            let expected = expected
                .parse::<u32>()
                .map_err(|_| super::invalid("invalid schema number"))?;
            let actual = verify(Path::new(path))?;
            if actual != expected {
                return Err(io::Error::other(format!(
                    "expected schema {expected}, found {actual}"
                )));
            }
            actual
        }
        _ => return Err(super::invalid(super::USAGE)),
    };
    println!("backup verified schema={version}");
    Ok(())
}
