//! Initialize OpenTelemetry and run Oxidicom until shutdown.

use figment::Figment;
use figment::providers::Env;
use opentelemetry_sdk::trace::SdkTracerProvider;
use std::sync::LazyLock;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    init_tracing_subscriber()?;
    let provider = init_tracer_provider()?;
    let settings = CONFIG.extract()?;
    let shutdown = shutdown_signal()?;
    let on_start = |addr| tracing::info!("listening on: tcp://{}", addr);
    let result = oxidicom::run_everything_until(settings, None, Some(on_start), shutdown).await;
    provider.shutdown()?;
    result
}

#[cfg(unix)]
fn shutdown_signal() -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};

    // Install the handlers before starting the service, including as PID 1.
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> std::io::Result<impl Future<Output = ()>> {
    Ok(async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "could not listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    })
}

fn init_tracer_provider() -> Result<SdkTracerProvider, opentelemetry_otlp::ExporterBuildError> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()?;
    let resource = opentelemetry_sdk::Resource::builder().build();
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(resource)
        .build();
    Ok(provider)
}

fn init_tracing_subscriber() -> Result<(), tracing::dispatcher::SetGlobalDefaultError> {
    tracing::subscriber::set_global_default(
        tracing_subscriber::FmtSubscriber::builder()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .finish(),
    )
}

static CONFIG: LazyLock<Figment> = LazyLock::new(|| {
    Figment::new()
        .merge(Env::prefixed("OXIDICOM_").split("_"))
        .merge(Env::prefixed("OXIDICOM_"))
});
