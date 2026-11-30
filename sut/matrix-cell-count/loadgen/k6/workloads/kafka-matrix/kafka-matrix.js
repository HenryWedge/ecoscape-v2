// Steady state: 50 msgs/sec of 10x10 binary matrices to Kafka.

import { makeMatrixRecord, produceMessage, writer } from "./common.js";

export const options = {
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: 3000,
      timeUnit: "1s",
      duration: "10m",
      preAllocatedVUs: 10,
      maxVUs: 1000,
    },
  },
};

export default function () {
  produceMessage(makeMatrixRecord(50, 50), { scenario: "matrix-steady" });
}

export function teardown() {
  writer.close();
}
