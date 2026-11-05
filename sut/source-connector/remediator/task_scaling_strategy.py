import logging

from optimization_strategy import NO_CHANGE, OptimizationAction, RemediationStrategy


class TaskScalingStrategy(RemediationStrategy):
    def __init__(self, configuration, slo_checker, config_updater):
        self.configuration = configuration
        self.slo_checker = slo_checker
        self.config_updater = config_updater

    def evaluate(self):
        latency_ms = self.slo_checker.query_latency()
        logging.info(
            "p95 latency=%.2f ms; limit=%.2f ms; tasks=%s/%s",
            latency_ms,
            self.configuration.maximum_latency_ms,
            self.config_updater.current_tasks,
            self.configuration.maximum_tasks,
        )

        if latency_ms <= self.configuration.maximum_latency_ms:
            return NO_CHANGE

        if self.config_updater.current_tasks >= self.configuration.maximum_tasks:
            logging.info("Maximum task count %s reached", self.configuration.maximum_tasks)
            return NO_CHANGE

        desired_task_count = min(
            self.config_updater.current_tasks + self.configuration.tasks_per_adjustment,
            self.configuration.maximum_tasks,
        )
        return OptimizationAction("task_count", desired_task_count)

    def apply(self, action):
        self.config_updater.set_task_count(action.value)
