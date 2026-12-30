use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use opentelemetry::logs::LogRecord as _;
use opentelemetry::trace::Span as _;
use opentelemetry::{Context, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::transform::common::tonic::ResourceAttributesWithSchema;
use opentelemetry_proto::transform::logs::tonic::group_logs_by_resource_and_scope;
use opentelemetry_proto::transform::trace::tonic::group_spans_by_resource_and_scope;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::log_processor_with_async_runtime::BatchLogProcessor;
use opentelemetry_sdk::logs::{
    LogBatch, LogExporter, LogProcessor, SdkLogRecord, SdkLoggerProvider,
};
use opentelemetry_sdk::runtime::Tokio;
use opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor;
use opentelemetry_sdk::trace::{
    Sampler, SdkTracerProvider, Span, SpanData, SpanExporter, SpanProcessor,
};
use prost::Message;
use tokio::sync::mpsc;

const STREAM_CAPACITY: usize = 256;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const MACHINE: &str = "virtax.machine.id";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchKind {
    Traces,
    Logs,
}

#[derive(Debug, Clone)]
pub struct VmmBatch {
    pub kind: BatchKind,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Default)]
struct SinkState {
    traces: bool,
    logs: bool,
    sender: Option<mpsc::Sender<VmmBatch>>,
}

#[derive(Debug, Clone, Default)]
pub struct VmmSink {
    inner: Arc<Mutex<SinkState>>,
    machine: Arc<RwLock<Option<String>>>,
}

impl VmmSink {
    pub fn subscribe(&self, traces: bool, logs: bool) -> mpsc::Receiver<VmmBatch> {
        let (tx, rx) = mpsc::channel(STREAM_CAPACITY);
        if let Ok(mut guard) = self.inner.lock() {
            guard.traces = traces;
            guard.logs = logs;
            guard.sender = Some(tx);
        }
        rx
    }

    pub fn set_machine(&self, machine: Option<String>) {
        if let Ok(mut guard) = self.machine.write() {
            *guard = machine;
        }
    }

    pub fn close(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.sender = None;
        }
    }

    /// The machine this vmm's telemetry is labelled with, if any.
    pub fn machine(&self) -> Option<String> {
        self.machine.read().ok().and_then(|guard| guard.clone())
    }

    fn send(&self, kind: BatchKind, bytes: Vec<u8>) {
        let sender = self.inner.lock().ok().and_then(|guard| {
            let enabled = match kind {
                BatchKind::Traces => guard.traces,
                BatchKind::Logs => guard.logs,
            };
            enabled.then(|| guard.sender.clone()).flatten()
        });
        if let Some(tx) = sender {
            let _ = tx.try_send(VmmBatch { kind, bytes });
        }
    }

    fn accepts(&self, kind: BatchKind) -> bool {
        self.inner.lock().is_ok_and(|guard| {
            let enabled = match kind {
                BatchKind::Traces => guard.traces,
                BatchKind::Logs => guard.logs,
            };
            enabled && guard.sender.as_ref().is_some_and(|tx| !tx.is_closed())
        })
    }
}

#[derive(Debug)]
struct VmmSpanExporter {
    sink: VmmSink,
    resource: Mutex<ResourceAttributesWithSchema>,
}

impl SpanExporter for VmmSpanExporter {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        if !self.sink.accepts(BatchKind::Traces) || batch.is_empty() {
            return Ok(());
        }
        let bytes = {
            let guard = self.resource.lock();
            let fallback = ResourceAttributesWithSchema::default();
            let resource = guard.as_deref().unwrap_or(&fallback);
            let resource_spans = group_spans_by_resource_and_scope(batch, resource);
            ExportTraceServiceRequest { resource_spans }.encode_to_vec()
        };
        self.sink.send(BatchKind::Traces, bytes);
        Ok(())
    }

    fn set_resource(&mut self, resource: &Resource) {
        if let Ok(mut guard) = self.resource.lock() {
            *guard = resource.into();
        }
    }
}

#[derive(Debug)]
struct VmmLogExporter {
    sink: VmmSink,
    resource: Mutex<ResourceAttributesWithSchema>,
}

impl LogExporter for VmmLogExporter {
    async fn export(&self, batch: LogBatch<'_>) -> OTelSdkResult {
        if !self.sink.accepts(BatchKind::Logs) {
            return Ok(());
        }
        let resource_logs = {
            let guard = self.resource.lock();
            let fallback = ResourceAttributesWithSchema::default();
            let resource = guard.as_deref().unwrap_or(&fallback);
            group_logs_by_resource_and_scope(&batch, resource)
        };
        if resource_logs.is_empty() {
            return Ok(());
        }
        let bytes = ExportLogsServiceRequest { resource_logs }.encode_to_vec();
        self.sink.send(BatchKind::Logs, bytes);
        Ok(())
    }

    fn set_resource(&mut self, resource: &Resource) {
        if let Ok(mut guard) = self.resource.lock() {
            *guard = resource.into();
        }
    }
}

#[derive(Debug)]
struct MachineSpans(VmmSink);

impl SpanProcessor for MachineSpans {
    fn on_start(&self, span: &mut Span, _: &Context) {
        if let Some(machine) = self.0.machine() {
            span.set_attribute(KeyValue::new(MACHINE, machine));
        }
    }

    fn on_end(&self, _: SpanData) {}

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }
}

#[derive(Debug)]
struct MachineLogs(VmmSink);

impl LogProcessor for MachineLogs {
    fn emit(&self, record: &mut SdkLogRecord, _: &InstrumentationScope) {
        if let Some(machine) = self.0.machine() {
            record.add_attribute(MACHINE, machine);
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
}

#[derive(Clone)]
pub struct VmmTelemetry {
    sink: VmmSink,
    /// What exports the vmm's own spans and logs; none for a vmm that has no
    /// service.instance.id of its own and so exports nothing.
    providers: Option<(SdkTracerProvider, SdkLoggerProvider)>,
}

impl VmmTelemetry {
    pub(crate) fn build(resource: Resource) -> (Self, SdkTracerProvider, SdkLoggerProvider) {
        let sink = VmmSink::default();
        let span_exporter = VmmSpanExporter {
            sink: sink.clone(),
            resource: Mutex::new((&resource).into()),
        };
        let log_exporter = VmmLogExporter {
            sink: sink.clone(),
            resource: Mutex::new((&resource).into()),
        };
        let tracer_provider = SdkTracerProvider::builder()
            .with_resource(resource.clone())
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOff)))
            .with_span_processor(MachineSpans(sink.clone()))
            .with_span_processor(BatchSpanProcessor::builder(span_exporter, Tokio).build())
            .build();
        let logger_provider = SdkLoggerProvider::builder()
            .with_resource(resource)
            .with_log_processor(MachineLogs(sink.clone()))
            .with_log_processor(BatchLogProcessor::builder(log_exporter, Tokio).build())
            .build();
        let handle = Self {
            sink,
            providers: Some((tracer_provider.clone(), logger_provider.clone())),
        };
        (handle, tracer_provider, logger_provider)
    }

    /// A vmm's telemetry that exports nothing of its own.
    pub(crate) fn silent() -> Self {
        Self {
            sink: VmmSink::default(),
            providers: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn exports(&self) -> bool {
        self.providers.is_some()
    }

    pub fn sink(&self) -> VmmSink {
        self.sink.clone()
    }

    pub fn set_machine(&self, machine: Option<String>) {
        self.sink.set_machine(machine);
    }

    pub fn close(&self) {
        if let Some((tracer_provider, logger_provider)) = &self.providers {
            let _ = tracer_provider.force_flush();
            let _ = logger_provider.force_flush();
        }
        self.sink.close();
    }

    pub fn shutdown(self) {
        self.sink.close();
        if let Some((tracer_provider, logger_provider)) = self.providers {
            let _ = tracer_provider.shutdown_with_timeout(SHUTDOWN_TIMEOUT);
            let _ = logger_provider.shutdown_with_timeout(SHUTDOWN_TIMEOUT);
        }
    }
}
