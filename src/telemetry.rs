#[cfg(test)]
mod tests;

use opentelemetry::{global, trace::TracerProvider};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, WithExportConfig};
use opentelemetry_sdk::{
    Resource,
    logs::{SdkLogger, SdkLoggerProvider},
    metrics::SdkMeterProvider,
    propagation::TraceContextPropagator,
    trace::{SdkTracer, SdkTracerProvider},
};
use std::{env, io, time::Duration};
use tracing::Subscriber;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::{
    EnvFilter, Layer, filter::filter_fn, layer::SubscriberExt, registry::LookupSpan,
    util::SubscriberInitExt,
};

const EXPORT_TIMEOUT: Duration = Duration::from_secs(2);

fn local_filter() -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::new("spool=info,opentelemetry_sdk=warn,opentelemetry_otlp=warn")
    })
}

pub struct Telemetry {
    pub trace_provider: SdkTracerProvider,
    pub meter_provider: SdkMeterProvider,
    pub logger_provider: SdkLoggerProvider,
}

pub fn init_telemetry(
    service_name: String,
) -> Result<Telemetry, Box<dyn std::error::Error + Send + Sync>> {
    match env::var("SPOOL_TELEMETRY").as_deref() {
        Ok("off") => {
            tracing_subscriber::registry()
                .with(local_filter())
                .with(tracing_subscriber::fmt::layer())
                .try_init()?;
            global::set_text_map_propagator(TraceContextPropagator::new());
            return Ok(Telemetry {
                trace_provider: SdkTracerProvider::builder().build(),
                meter_provider: SdkMeterProvider::builder().build(),
                logger_provider: SdkLoggerProvider::builder().build(),
            });
        }
        Ok("otlp") | Err(env::VarError::NotPresent) => {}
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SPOOL_TELEMETRY must be otlp or off",
            )
            .into());
        }
    }
    let resource = Resource::builder().with_service_name(service_name).build();

    let meter_provider = init_metering(resource.clone())?;
    let (log_layer, logger_provider) = init_logging(resource.clone())?;
    let trace_provider = init_tracing(resource.clone(), log_layer)?;

    Ok(Telemetry {
        trace_provider,
        meter_provider,
        logger_provider,
    })
}

fn init_tracing(
    resource: Resource,
    log_layer: OpenTelemetryTracingBridge<SdkLoggerProvider, SdkLogger>,
) -> Result<SdkTracerProvider, Box<dyn std::error::Error + Send + Sync>> {
    let (otel_layer, provider) = init_otel_layer(resource)?;

    tracing_subscriber::registry()
        .with(local_filter())
        .with(tracing_subscriber::fmt::layer())
        .with(otel_layer)
        .with(log_layer.with_filter(filter_fn(|metadata| {
            !metadata.target().starts_with("opentelemetry")
        })))
        .try_init()?;

    Ok(provider)
}

fn init_otel_layer<S>(
    resource: Resource,
) -> Result<
    (OpenTelemetryLayer<S, SdkTracer>, SdkTracerProvider),
    Box<dyn std::error::Error + Send + Sync>,
>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_timeout(EXPORT_TIMEOUT)
        .build()?;

    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();

    let tracer = provider.tracer("spool");

    let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);

    global::set_text_map_propagator(TraceContextPropagator::new());

    Ok((otel_layer, provider))
}

fn init_metering(
    resource: Resource,
) -> Result<SdkMeterProvider, Box<dyn std::error::Error + Send + Sync>> {
    let exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_tonic()
        .with_timeout(EXPORT_TIMEOUT)
        .build()?;

    let meter_provider = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_periodic_exporter(exporter)
        .build();

    opentelemetry::global::set_meter_provider(meter_provider.clone());

    Ok(meter_provider)
}

fn init_logging(
    resource: Resource,
) -> Result<
    (
        OpenTelemetryTracingBridge<SdkLoggerProvider, SdkLogger>,
        SdkLoggerProvider,
    ),
    Box<dyn std::error::Error + Send + Sync>,
> {
    let exporter = LogExporter::builder()
        .with_tonic()
        .with_timeout(EXPORT_TIMEOUT)
        .build()?;

    let logger_provider = SdkLoggerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();

    let log_layer = OpenTelemetryTracingBridge::new(&logger_provider);

    Ok((log_layer, logger_provider))
}
