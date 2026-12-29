from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)


class GatewayMetrics:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.requests_total = Counter(
            "infergate_http_requests",
            "Total chat requests by response status.",
            ["method", "route", "status"],
            registry=self.registry,
        )
        self.request_duration = Histogram(
            "infergate_http_request_duration_seconds",
            "Seconds from request start to response headers.",
            ["method", "route"],
            registry=self.registry,
            buckets=(
                0.005,
                0.01,
                0.025,
                0.05,
                0.1,
                0.25,
                0.5,
                1.0,
                2.5,
                5.0,
                10.0,
                30.0,
                60.0,
            ),
        )
        self.active_requests = Gauge(
            "infergate_active_requests",
            "Requests currently holding scheduler capacity.",
            registry=self.registry,
        )
        self.queued_requests = Gauge(
            "infergate_queued_requests",
            "Requests currently waiting for scheduler capacity.",
            registry=self.registry,
        )
        self.replica_healthy = Gauge(
            "infergate_replica_healthy",
            "Replica health: 1 is healthy and 0 is unhealthy.",
            ["replica"],
            registry=self.registry,
        )

    def render(self) -> bytes:
        return generate_latest(self.registry)
