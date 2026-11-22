//! Process entry point. Printing the usage text and exiting on `--help` is this
//! binary's job, so the two lints that ban those anywhere else are allowed here
//! and nowhere else.
#![allow(
    clippy::print_stdout,
    clippy::exit,
    reason = "the CLI prints its usage and exits on --help"
)]

use snowflake_emulator::config::AppConfig;
use snowflake_emulator::state::AppState;
use tracing::info;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let mut config = AppConfig::new().expect("error parsing configuration");
    apply_cli(&mut config);

    let app_state = AppState::new(config.clone())
        .await
        .expect("error initializing application state");
    let app = snowflake_emulator::routes::router(app_state);
    let listener_address = config.server.listener_address();
    let listener = tokio::net::TcpListener::bind(&listener_address)
        .await
        .expect("error binding app server listener");
    info!("snowflake-emulator listening on {}", listener_address);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");
}

fn apply_cli(config: &mut AppConfig) {
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--host" => {
                if let Some(value) = arguments.next() {
                    config.server.host = value;
                }
            }
            "--port" => {
                if let Some(value) = arguments.next()
                    && let Ok(port) = value.parse()
                {
                    config.server.port = port;
                }
            }
            "--storage-path" | "--db-path" => {
                if let Some(value) = arguments.next() {
                    config.storage.path = value;
                }
            }
            "--help" | "-h" => {
                println!("snowflake-emulator [--host HOST] [--port PORT] [--storage-path PATH]");
                std::process::exit(0);
            }
            _ => {}
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("shutting down");
}
