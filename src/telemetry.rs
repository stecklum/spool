#[cfg(test)]
mod tests;

use crate::broker::{
    access::AccessConfig,
    admin::telemetry::{INTERVAL, LogTap, MetricTap, TraceTap},
};
use opentelemetry::{global, trace::TracerProvider};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, WithExportConfig};
use opentelemetry_sdk::{
    Resource,
    logs::{SdkLogger, SdkLoggerProvider},
    metrics::{PeriodicReader, SdkMeterProvider},
    propagation::TraceContextPropagator,
    trace::SdkTracerProvider,
};
use std::{env, io, time::Duration};
use tracing_subscriber::{
    EnvFilter, Layer, filter::filter_fn, layer::SubscriberExt, util::SubscriberInitExt,
};

const EXPORT_TIMEOUT: Duration = Duration::from_secs(2);

fn local_filter() -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::new("spool=info,opentelemetry_sdk=warn,opentelemetry_otlp=warn")
    })
}

#[cfg(all(unix, feature = "amqp"))]
struct ProtocolLogFilter;

#[cfg(all(unix, feature = "amqp"))]
impl<S: tracing::Subscriber> Layer<S> for ProtocolLogFilter {
    fn event_enabled(
        &self,
        event: &tracing::Event<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        use tracing_log::NormalizeEvent as _;

        // The log bridge can carry the actual library target as a field.
        // Protocol diagnostics may contain credentials or message contents.
        let normalized = event.normalized_metadata();
        let target = normalized
            .as_ref()
            .unwrap_or_else(|| event.metadata())
            .target();
        !(target == "ntex" || target.starts_with("ntex_") || target.starts_with("ntex::"))
    }
}

pub struct Telemetry {
    pub trace_provider: SdkTracerProvider,
    pub meter_provider: SdkMeterProvider,
    pub logger_provider: SdkLoggerProvider,
}

pub fn init_telemetry(
    service_name: String,
) -> Result<Telemetry, Box<dyn std::error::Error + Send + Sync>> {
    init_for_config(service_name, AccessConfig::from_env()?.as_ref(), false)
}

pub(crate) fn init_for_config(
    service_name: String,
    auth: Option<&AccessConfig>,
    local_defaults: bool,
) -> Result<Telemetry, Box<dyn std::error::Error + Send + Sync>> {
    let local = local_defaults
        || auth.map_or_else(
            || env::var("SPOOL_ADMIN_ENABLED").as_deref() == Ok("1"),
            |config| config.management.is_some(),
        );
    let otlp = match env::var("SPOOL_TELEMETRY").as_deref() {
        Ok("off") => false,
        Ok("otlp") => true,
        Err(env::VarError::NotPresent) => !local_defaults,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SPOOL_TELEMETRY must be otlp or off",
            )
            .into());
        }
    };
    let resource = Resource::builder().with_service_name(service_name).build();
    let mut meter = SdkMeterProvider::builder().with_resource(resource.clone());
    let mut trace = SdkTracerProvider::builder().with_resource(resource.clone());
    let mut logger = SdkLoggerProvider::builder().with_resource(resource);
    if local {
        meter = meter.with_reader(
            PeriodicReader::builder(MetricTap)
                .with_interval(INTERVAL)
                .build(),
        );
        trace = trace.with_batch_exporter(TraceTap);
        logger = logger.with_batch_exporter(LogTap);
    }
    if otlp {
        meter = meter.with_periodic_exporter(
            opentelemetry_otlp::MetricExporter::builder()
                .with_tonic()
                .with_timeout(EXPORT_TIMEOUT)
                .build()?,
        );
        trace = trace.with_batch_exporter(
            opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .with_timeout(EXPORT_TIMEOUT)
                .build()?,
        );
        logger = logger.with_batch_exporter(
            LogExporter::builder()
                .with_tonic()
                .with_timeout(EXPORT_TIMEOUT)
                .build()?,
        );
    }
    let trace_provider: SdkTracerProvider = trace.build();
    let meter_provider = meter.build();
    let logger_provider: SdkLoggerProvider = logger.build();
    let signals = local || otlp;
    if signals {
        global::set_meter_provider(meter_provider.clone());
    }
    global::set_text_map_propagator(TraceContextPropagator::new());
    let log_layer =
        OpenTelemetryTracingBridge::<SdkLoggerProvider, SdkLogger>::new(&logger_provider)
            .with_filter(filter_fn(|metadata| {
                !metadata.target().starts_with("opentelemetry")
            }));
    let subscriber = tracing_subscriber::registry().with(local_filter());
    #[cfg(all(unix, feature = "amqp"))]
    let subscriber = subscriber.with(ProtocolLogFilter);
    subscriber
        .with(tracing_subscriber::fmt::layer())
        .with(
            signals.then(|| {
                tracing_opentelemetry::layer().with_tracer(trace_provider.tracer("spool"))
            }),
        )
        .with(signals.then_some(log_layer))
        .try_init()?;
    Ok(Telemetry {
        trace_provider,
        meter_provider,
        logger_provider,
    })
}
