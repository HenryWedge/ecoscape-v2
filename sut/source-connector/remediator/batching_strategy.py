import logging

from optimization_strategy import NO_CHANGE, OptimizationAction, RemediationStrategy


class BatchingStrategy(RemediationStrategy):
    def __init__(self, configuration, slo_checker, config_updater):
        self.configuration = configuration
        self.slo_checker = slo_checker
        self.config_updater = config_updater

    def evaluate(self):
        latency_ms = self.slo_checker.query_latency()
        desired_profile = self.slo_checker.select_profile(latency_ms)
        logging.info(
            "p95 latency=%.2f ms; limit=%.2f ms; batching profile=%s",
            latency_ms,
            self.configuration.maximum_latency_ms,
            desired_profile,
        )

        if desired_profile == self.config_updater.current_profile:
            return NO_CHANGE
        return OptimizationAction("batching_profile", desired_profile)

    def apply(self, action):
        self.config_updater.apply_batching_profile(action.value)
