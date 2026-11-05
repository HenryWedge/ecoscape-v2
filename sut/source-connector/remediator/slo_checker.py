import json
import math
from urllib.parse import urlencode
from urllib.request import urlopen


class SloChecker:
    def __init__(self, configuration):
        self.configuration = configuration

    def query_latency(self):
        query_url = (
            f"{self.configuration.prometheus_url}/api/v1/query?"
            f"{urlencode({'query': self.configuration.prometheus_query})}"
        )
        with urlopen(query_url, timeout=10) as response:
            result = json.loads(response.read().decode("utf-8"))

        if result.get("status") != "success":
            raise ValueError(f"Prometheus query failed: {result}")

        query_data = result.get("data", {})
        if query_data.get("resultType") == "vector":
            samples = query_data.get("result", [])
            if len(samples) != 1:
                raise ValueError(f"Expected one Prometheus result, got {len(samples)}")
            latency_ms = float(samples[0]["value"][1])
        elif query_data.get("resultType") == "scalar":
            latency_ms = float(query_data["result"][1])
        else:
            raise ValueError(f"Unsupported Prometheus result type: {query_data.get('resultType')}")

        if not math.isfinite(latency_ms):
            raise ValueError("Prometheus returned a non-finite latency value")
        return latency_ms * 1000

    def select_profile(self, latency_ms):
        latency_limit_ms = self.configuration.maximum_latency_ms
        if latency_ms > latency_limit_ms:
            return "latency"
        return "resource"
