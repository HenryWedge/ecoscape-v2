from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass(frozen=True)
class OptimizationAction:
    name: str
    value: object = None


NO_CHANGE = OptimizationAction("no_change")


class RemediationStrategy(ABC):
    @abstractmethod
    def evaluate(self):
        """Return the action recommended by this optimization strategy."""

    @abstractmethod
    def apply(self, action):
        """Apply an action returned by evaluate()."""
