import logging

from optimization_strategy import NO_CHANGE, OptimizationAction, RemediationStrategy


class DroppingStrategy(RemediationStrategy):
    def __init__(self, configuration, slo_checker, config_updater):
        self.configuration = configuration
        self.slo_checker = slo_checker
        self.config_updater = config_updater

    def evaluate(self):
        latency_ms = self.slo_checker.query_latency()
        current_drop_rate = self.config_updater.current_drop_rate
        logging.info(
            "p95 latency=%.2f ms; limit=%.2f ms; drop rate=%.3f",
            latency_ms,
            self.configuration.maximum_latency_ms,
            current_drop_rate,
        )

        if latency_ms > self.configuration.maximum_latency_ms:
            desired_drop_rate = min(
                current_drop_rate + self.configuration.drop_rate_per_adjustment,
                self.configuration.maximum_drop_rate,
            )
        else:
            desired_drop_rate = max(
                current_drop_rate - self.configuration.drop_rate_per_adjustment,
                self.configuration.minimum_drop_rate,
            )

        if desired_drop_rate == current_drop_rate:
            return NO_CHANGE
        return OptimizationAction("drop_rate", desired_drop_rate)

    def apply(self, action):
        self.config_updater.set_drop_rate(action.value)
