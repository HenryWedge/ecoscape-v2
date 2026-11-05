import encoding from "k6/encoding";
import { randomSeed } from "k6";
import { SharedArray } from "k6/data";
import { Counter } from "k6/metrics";
import { Client } from "k6/x/mqtt";

const brokerAddress = __ENV.MQTT_BROKER_ADDRESS ||
  "mqtt://mqtt-broker.kafka-benchmark.svc.cluster.local:1883";
const mqttTopic = __ENV.MQTT_TOPIC || "images/test";
const clientIdPrefix = __ENV.CLIENT_ID_PREFIX || "k6-image-publisher";
const imageFilesCsvPath = __ENV.IMAGE_FILES_CSV_PATH || "/app/image-files.csv";
const seed = Number(__ENV.SEED || "42");
const virtualUsers = Number(__ENV.VUS || "1");
const publishIntervalMilliseconds = Number(__ENV.PUBLISH_INTERVAL_MS || "1000");
const duration = __ENV.DURATION || "10m";

if (!Number.isInteger(seed)) {
  throw new Error("SEED must be an integer");
}
if (!Number.isInteger(virtualUsers) || virtualUsers <= 0) {
  throw new Error("VUS must be an integer greater than zero");
}
if (!Number.isFinite(publishIntervalMilliseconds) || publishIntervalMilliseconds <= 0) {
  throw new Error("PUBLISH_INTERVAL_MS must be a number greater than zero");
}

function parseDurationMilliseconds(durationValue) {
  const durationMatch = durationValue.match(/^(\d+(?:\.\d+)?)(ms|s|m|h)$/);
  if (!durationMatch) {
    throw new Error("DURATION must be a number followed by ms, s, m, or h");
  }

  const durationValueNumber = Number(durationMatch[1]);
  const durationUnit = durationMatch[2];
  const durationMultiplier = {
    ms: 1,
    s: 1000,
    m: 60 * 1000,
    h: 60 * 60 * 1000,
  }[durationUnit];

  return durationValueNumber * durationMultiplier;
}

const durationMilliseconds = parseDurationMilliseconds(duration);
const imageFilesContent = __ENV.IMAGE_FILES || open(imageFilesCsvPath);
const imagePaths = imageFilesContent
  .split(/[\n,]/)
  .map((imagePath) => imagePath.trim())
  .filter((imagePath) => imagePath.length > 0);

if (imagePaths.length === 0) {
  throw new Error("No image paths found in IMAGE_FILES or IMAGE_FILES_CSV_PATH");
}

const images = new SharedArray("images", () => imagePaths.map((imagePath) => ({
  path: imagePath,
  data: encoding.b64encode(open(imagePath, "b")),
})));

const publishedMessages = new Counter("mqtt_published_messages");
const publishedPayloadBytes = new Counter("mqtt_published_payload_bytes");
const mqttErrors = new Counter("mqtt_errors");

export const options = {
  scenarios: {
    mqtt_image_publisher: {
      executor: "per-vu-iterations",
      vus: virtualUsers,
      iterations: 1,
      maxDuration: `${Math.ceil(durationMilliseconds / 1000) + 5}s`,
    },
  },
};

randomSeed(seed);

export function setup() {
  console.log(
    `Starting MQTT image publisher: images=${images.length}, broker=${brokerAddress}, topic=${mqttTopic}, VUs=${virtualUsers}, interval=${publishIntervalMilliseconds}ms, intendedRate=${(virtualUsers * 1000) / publishIntervalMilliseconds} messages/s, duration=${duration}, QoS=0`,
  );
}

export default function () {
  const mqttClient = new Client({
    client_id: `${clientIdPrefix}-${__VU}`,
  });
  let publishIntervalId;
  let runDurationTimeoutId;

  mqttClient.on("connect", () => {
    if (publishIntervalId !== undefined) {
      clearInterval(publishIntervalId);
    }
    if (runDurationTimeoutId !== undefined) {
      clearTimeout(runDurationTimeoutId);
    }

    publishIntervalId = setInterval(() => {
      const selectedImage = images[Math.floor(Math.random() * images.length)];
      const imagePayload = encoding.b64decode(selectedImage.data);

      mqttClient.publish(mqttTopic, imagePayload, {
        qos: 0,
        retain: false,
      });

      publishedMessages.add(1);
      publishedPayloadBytes.add(imagePayload.byteLength);
    }, publishIntervalMilliseconds);

    runDurationTimeoutId = setTimeout(() => {
      clearInterval(publishIntervalId);
      mqttClient.end();
    }, durationMilliseconds);
  });

  mqttClient.on("error", (error) => {
    mqttErrors.add(1);
    console.error(`MQTT ${error.method} error: ${error.message}`);
  });

  mqttClient.connect(brokerAddress, {
    clean_session: true,
    connect_timeout: 10000,
  });
}
