use std::{env, io, net::Ipv4Addr, process};

use micro_redis::server;
use tokio::net::TcpListener;

const USAGE: &str =
    "Usage: micro-redis [--host IPV4_ADDRESS] [--port PORT]\nDefault: 127.0.0.1:6379";

#[derive(Debug, PartialEq, Eq)]
struct Options {
    host: Ipv4Addr,
    port: u16,
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> io::Result<()> {
    let options = match parse_options(env::args().skip(1)) {
        Ok(Some(options)) => options,
        Ok(None) => {
            println!("{USAGE}");
            return Ok(());
        }
        Err(message) => {
            eprintln!("{message}\n{USAGE}");
            process::exit(2);
        }
    };

    let listener = TcpListener::bind((options.host, options.port)).await?;
    println!("Listening on {}", listener.local_addr()?);
    server::serve(listener).await
}

// Defaults stay local. LAN access requires naming one address explicitly.
// None prints help without starting a server.
fn parse_options(mut args: impl Iterator<Item = String>) -> Result<Option<Options>, String> {
    let mut options = Options {
        host: Ipv4Addr::LOCALHOST,
        port: 6379,
    };
    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--port" => {
                let value = args.next().ok_or("--port requires a number")?;
                options.port = value
                    .parse()
                    .map_err(|_| "port must be an integer from 0 to 65535")?;
            }
            "--host" => {
                let value = args.next().ok_or("--host requires an IPv4 address")?;
                options.host = value
                    .parse()
                    .map_err(|_| "host must be an IPv4 address, such as 192.168.1.10")?;
                if options.host.is_unspecified() {
                    return Err("host must name one address; 0.0.0.0 is unsupported".into());
                }
            }
            "--help" | "-h" if args.next().is_none() => return Ok(None),
            _ => return Err("unrecognized arguments".into()),
        }
    }
    Ok(Some(options))
}

#[cfg(test)]
mod tests {
    use super::parse_options;

    fn parse(args: &[&str]) -> Result<Option<u16>, String> {
        parse_options(args.iter().map(|arg| (*arg).to_owned()))
            .map(|options| options.map(|options| options.port))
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

#[cfg(test)]
mod host_tests {
    use super::*;

    #[test]
    fn default_is_local_and_explicit_lan_address_works_in_either_flag_order() {
        assert_eq!(
            parse_options(std::iter::empty()).unwrap(),
            Some(Options {
                host: Ipv4Addr::LOCALHOST,
                port: 6379,
            })
        );
        for args in [
            ["--host", "192.168.1.10", "--port", "6380"],
            ["--port", "6380", "--host", "192.168.1.10"],
        ] {
            assert_eq!(
                parse_options(args.into_iter().map(String::from)).unwrap(),
                Some(Options {
                    host: Ipv4Addr::new(192, 168, 1, 10),
                    port: 6380,
                })
            );
        }
    }

    #[test]
    fn invalid_or_all_interface_addresses_are_rejected() {
        for args in [
            vec!["--host"],
            vec!["--host", "0.0.0.0"],
            vec!["--host", "not-an-address"],
            vec!["--host", "256.1.1.1"],
            vec!["--host", "::1"],
        ] {
            assert!(parse_options(args.into_iter().map(String::from)).is_err());
        }
    }
}
