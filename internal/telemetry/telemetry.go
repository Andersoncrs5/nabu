package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/Andersoncrs5/nabu/internal/logging"
)

type Config struct {
	// Endpoint do coletor OTLP/HTTP, host:porta (ex.: alloy:4318).
	// Vazio desliga tudo: os providers globais continuam noop.
	Endpoint       string
	ServiceName    string
	ServiceVersion string
	// InstanceID vira service.instance.id e, no Prometheus, o label "instance".
	InstanceID string
	// SampleRatio é a fração de traces amostrados (1 = todos).
	SampleRatio float64
	// MetricInterval é o intervalo de exportação das métricas (padrão 5s).
	MetricInterval time.Duration
}

type Telemetry struct {
	loggerProvider *sdklog.LoggerProvider
	shutdowns      []func(context.Context) error
}

// Setup sobe os três providers e os registra como globais
// (otel.GetTracerProvider, otel.GetMeterProvider, global.GetLoggerProvider).
func Setup(ctx context.Context, cfg Config) (*Telemetry, error) {
	t := &Telemetry{}
	if cfg.Endpoint == "" {
		return t, nil
	}
	if cfg.MetricInterval == 0 {
		cfg.MetricInterval = 5 * time.Second
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			attribute.String("service.name", cfg.ServiceName),
			attribute.String("service.version", cfg.ServiceVersion),
			attribute.String("service.instance.id", cfg.InstanceID),
		),
		resource.WithTelemetrySDK(),
		resource.WithHost(),
		resource.WithProcessRuntimeName(),
		resource.WithProcessRuntimeVersion(),
	)
	if err != nil && !errors.Is(err, resource.ErrPartialResource) {
		return nil, fmt.Errorf("telemetry: resource: %w", err)
	}

	// Se algo falhar no meio, desliga o que já tinha subido.
	ok := false
	defer func() {
		if !ok {
			t.Shutdown(context.Background())
		}
	}()

	// --- Traces -> Tempo ---
	traceExp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(cfg.Endpoint), otlptracehttp.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("telemetry: trace exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithBatcher(traceExp),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	)
	t.shutdowns = append(t.shutdowns, tp.Shutdown)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{}))

	// --- Métricas -> Prometheus ---
	metricExp, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpoint(cfg.Endpoint), otlpmetrichttp.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("telemetry: metric exporter: %w", err)
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp,
			sdkmetric.WithInterval(cfg.MetricInterval))),
	)
	t.shutdowns = append(t.shutdowns, mp.Shutdown)
	otel.SetMeterProvider(mp)

	// Goroutines, memória, GC.
	if err := runtime.Start(runtime.WithMeterProvider(mp)); err != nil {
		return nil, fmt.Errorf("telemetry: runtime metrics: %w", err)
	}

	// --- Logs -> Loki ---
	logExp, err := otlploghttp.New(ctx,
		otlploghttp.WithEndpoint(cfg.Endpoint), otlploghttp.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("telemetry: log exporter: %w", err)
	}
	lp := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExp)),
	)
	t.shutdowns = append(t.shutdowns, lp.Shutdown)
	global.SetLoggerProvider(lp)
	t.loggerProvider = lp

	ok = true
	return t, nil
}

func (t *Telemetry) Enabled() bool { return t.loggerProvider != nil }

func (t *Telemetry) Shutdown(ctx context.Context) error {
	var errs []error
	for i := len(t.shutdowns) - 1; i >= 0; i-- {
		errs = append(errs, t.shutdowns[i](ctx))
	}
	t.shutdowns = nil
	return errors.Join(errs...)
}

func (t *Telemetry) Handler(stderr slog.Handler, level slog.Leveler) slog.Handler {
	h := withTraceIDs(stderr)
	if t.loggerProvider == nil {
		return h
	}
	otelH := otelslog.NewHandler("github.com/Andersoncrs5/nabu",
		otelslog.WithLoggerProvider(t.loggerProvider))
	return logging.Fanout(h, logging.MinLevel(otelH, level))
}