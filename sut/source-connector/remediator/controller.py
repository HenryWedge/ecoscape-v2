import logging
import time

from kubernetes.client.rest import ApiException

from batching_strategy import BatchingStrategy
from config_updater import ConfigUpdater
from configuration import Configuration
from dropping_strategy import DroppingStrategy
from optimization_strategy import NO_CHANGE
from slo_checker import SloChecker
from task_scaling_strategy import TaskScalingStrategy


class Remediator:
    def __init__(self, configuration):
        self.configuration = configuration
        self.slo_checker = SloChecker(configuration)
        self.config_updater = ConfigUpdater(configuration)
        if configuration.optimization_dimension == "batching":
            self.strategy = BatchingStrategy(configuration, self.slo_checker, self.config_updater)
        elif configuration.optimization_dimension == "tasks":
            self.strategy = TaskScalingStrategy(configuration, self.slo_checker, self.config_updater)
        else:
            self.strategy = DroppingStrategy(configuration, self.slo_checker, self.config_updater)
        self.last_change_time = None

    def run(self):
        while True:
            try:
                self.evaluate_once()
            except (ApiException, OSError, TimeoutError, ValueError, KeyError) as error:
                logging.error("Optimizer iteration failed; leaving connector unchanged: %s", error)

            time.sleep(self.configuration.poll_interval_seconds)

    def evaluate_once(self):
        action = self.strategy.evaluate()
        if action == NO_CHANGE:
            return

        if self.cooldown_active():
            logging.info("Cooldown active; not applying %s action", action.name)
            return

        if self.configuration.dry_run:
            logging.info("DRY_RUN: would apply %s action with value %s", action.name, action.value)
            self.strategy.apply(action)
        else:
            self.strategy.apply(action)
            logging.info("Applied %s action with value %s", action.name, action.value)

        self.last_change_time = time.monotonic()

    def cooldown_active(self):
        return (
            self.last_change_time is not None
            and time.monotonic() - self.last_change_time < self.configuration.cooldown_seconds
        )


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    Remediator(Configuration()).run()


if __name__ == "__main__":
    main()
