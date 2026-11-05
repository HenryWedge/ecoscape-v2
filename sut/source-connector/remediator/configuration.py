import math
import os


class Configuration:
    def __init__(self):
        dry_run_value = os.getenv("DRY_RUN", "true").lower()
        if dry_run_value not in {"true", "false"}:
            raise ValueError("DRY_RUN must be either true or false")

        self.prometheus_url = os.environ["PROMETHEUS_URL"].rstrip("/")
        self.prometheus_query = os.environ["PROMETHEUS_QUERY"]
        self.maximum_latency_ms = float(os.environ["MAXIMUM_LATENCY_MS"])
        self.poll_interval_seconds = float(os.getenv("POLL_INTERVAL_SECONDS", "30"))
        self.cooldown_seconds = float(os.getenv("COOLDOWN_SECONDS", "180"))
        self.dry_run = dry_run_value == "true"
        self.optimization_dimension = os.getenv("OPTIMIZATION_DIMENSION", "batching").lower()
        self.connector_namespace = os.getenv("CONNECTOR_NAMESPACE", "kafka-benchmark")
        self.connector_name = os.getenv("CONNECTOR_NAME", "mqtt-image-source")
        self.minimum_tasks = int(os.getenv("MIN_TASKS", "1"))
        self.maximum_tasks = int(os.getenv("MAX_TASKS", "3"))
        self.current_tasks = int(os.getenv("CURRENT_TASKS", str(self.minimum_tasks)))
        self.tasks_per_adjustment = int(os.getenv("TASKS_PER_ADJUSTMENT", "1"))

        self.validate()
        self.minimum_drop_rate = float(os.getenv("MIN_DROP_RATE", "0"))
        self.maximum_drop_rate = float(os.getenv("MAX_DROP_RATE", "0.2"))
        self.current_drop_rate = float(os.getenv("CURRENT_DROP_RATE", str(self.minimum_drop_rate)))
        self.drop_rate_per_adjustment = float(os.getenv("DROP_RATE_PER_ADJUSTMENT", "0.01"))
        self.validate_drop_settings()

    def validate(self):
        if not math.isfinite(self.maximum_latency_ms) or self.maximum_latency_ms <= 0:
            raise ValueError("MAXIMUM_LATENCY_MS must be a finite number greater than zero")
        if not math.isfinite(self.poll_interval_seconds) or self.poll_interval_seconds <= 0:
            raise ValueError("POLL_INTERVAL_SECONDS must be a finite number greater than zero")
        if not math.isfinite(self.cooldown_seconds) or self.cooldown_seconds < 0:
            raise ValueError("COOLDOWN_SECONDS must be a finite non-negative number")
        if self.optimization_dimension not in {"batching", "tasks", "dropping"}:
            raise ValueError("OPTIMIZATION_DIMENSION must be batching, tasks, or dropping")
        if self.minimum_tasks < 1:
            raise ValueError("MIN_TASKS must be at least 1")
        if self.maximum_tasks < self.minimum_tasks:
            raise ValueError("MAX_TASKS must be greater than or equal to MIN_TASKS")
        if not self.minimum_tasks <= self.current_tasks <= self.maximum_tasks:
            raise ValueError("CURRENT_TASKS must be between MIN_TASKS and MAX_TASKS")
        if self.tasks_per_adjustment < 1:
            raise ValueError("TASKS_PER_ADJUSTMENT must be at least 1")

    def validate_drop_settings(self):
        drop_rates = (self.minimum_drop_rate, self.maximum_drop_rate,
                      self.current_drop_rate, self.drop_rate_per_adjustment)
        if not all(math.isfinite(drop_rate) for drop_rate in drop_rates):
            raise ValueError("Drop rate settings must be finite numbers")
        if not 0 <= self.minimum_drop_rate <= self.maximum_drop_rate <= 1:
            raise ValueError("Drop rate limits must satisfy 0 <= MIN_DROP_RATE <= MAX_DROP_RATE <= 1")
        if not self.minimum_drop_rate <= self.current_drop_rate <= self.maximum_drop_rate:
            raise ValueError("CURRENT_DROP_RATE must be between MIN_DROP_RATE and MAX_DROP_RATE")
        if self.drop_rate_per_adjustment <= 0:
            raise ValueError("DROP_RATE_PER_ADJUSTMENT must be greater than zero")
