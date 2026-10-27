use std::{env, io, process};

use micro_redis::server;
use tokio::net::TcpListener;

const USAGE: &str = "Usage: micro-redis [--port PORT]\nDefault: 127.0.0.1:6379";

#[tokio::main(flavor = "multi_thread")]
async fn main() -> io::Result<()> {
    let port = match parse_port(env::args().skip(1)) {
        Ok(Some(port)) => port,
        Ok(None) => {
            println!("{USAGE}");
            return Ok(());
        }
        Err(message) => {
            eprintln!("{message}\n{USAGE}");
            process::exit(2);
        }
    };

    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    println!("Listening on {}", listener.local_addr()?);
    server::serve(listener).await
}

// Some(port) starts the server; None prints help without starting it.
fn parse_port(mut args: impl Iterator<Item = String>) -> Result<Option<u16>, String> {
    match args.next().as_deref() {
        None => Ok(Some(6379)),
        Some("--help" | "-h") if args.next().is_none() => Ok(None),
        Some("--port") => {
            let value = args.next().ok_or("--port requires a number")?;
            let port = value
                .parse()
                .map_err(|_| "port must be an integer from 0 to 65535")?;
            if args.next().is_some() {
                return Err("unexpected extra argument".into());
            }
            Ok(Some(port))
        }
        _ => Err("unrecognized arguments".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_port;

    fn parse(args: &[&str]) -> Result<Option<u16>, String> {
        parse_port(args.iter().map(|arg| (*arg).to_owned()))
    }

    #[test]
    fn default_and_custom_ports() {
        assert_eq!(parse(&[]), Ok(Some(6379)));
        assert_eq!(parse(&["--port", "6380"]), Ok(Some(6380)));
        assert_eq!(parse(&["--port", "0"]), Ok(Some(0)));
    }

    #[test]
    fn help_does_not_start_server() {
        assert_eq!(parse(&["--help"]), Ok(None));
        assert_eq!(parse(&["-h"]), Ok(None));
    }

    #[test]
    fn invalid_arguments_are_errors() {
        for args in [
            vec!["--port"],
            vec!["--port", "-1"],
            vec!["--port", "65536"],
            vec!["--port", "hello"],
            vec!["--port", "6380", "extra"],
            vec!["--help", "extra"],
            vec!["--unknown"],
        ] {
            assert!(parse(&args).is_err(), "accepted {args:?}");
        }
    }
}
