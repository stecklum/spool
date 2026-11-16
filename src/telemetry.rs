use opentelemetry::{global, trace::TracerProvider};
use opentelemetry_sdk::{
    Resource,
    metrics::SdkMeterProvider,
    propagation::TraceContextPropagator,
    trace::{SdkTracer, SdkTracerProvider},
};
use tracing::Subscriber;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::{
    EnvFilter, layer::SubscriberExt, registry::LookupSpan, util::SubscriberInitExt,
};

pub struct Telemetry {
    pub trace_provider: SdkTracerProvider,
    pub meter_provider: SdkMeterProvider,
}

pub fn init_telemetry() -> Result<Telemetry, Box<dyn std::error::Error + Send + Sync>> {
    let trace_provider = init_tracing()?;
    let meter_provider = init_metering()?;

    Ok(Telemetry {
        trace_provider,
        meter_provider,
    })
}

fn init_tracing() -> Result<SdkTracerProvider, Box<dyn std::error::Error + Send + Sync>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("spool=info"));

    let (otel_layer, provider) = init_otel_layer()?;

    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(otel_layer)
        .try_init()?;

    Ok(provider)
}

fn init_otel_layer<S>() -> Result<
    (OpenTelemetryLayer<S, SdkTracer>, SdkTracerProvider),
    Box<dyn std::error::Error + Send + Sync>,
>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()?;

    let resource = Resource::builder().with_service_name("spool").build();

    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();

    let tracer = provider.tracer("spool");

    let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);

    global::set_text_map_propagator(TraceContextPropagator::new());

    Ok((otel_layer, provider))
}

fn init_metering() -> Result<SdkMeterProvider, Box<dyn std::error::Error + Send + Sync>> {
    let exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_tonic()
        .build()?;

    let resource = Resource::builder().with_service_name("spool").build();

    let meter_provider = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_periodic_exporter(exporter)
        .build();

    opentelemetry::global::set_meter_provider(meter_provider.clone());

    Ok(meter_provider)
}
