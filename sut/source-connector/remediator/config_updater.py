from kubernetes import client, config


LATENCY_PROFILE = {
    "producer.override.linger.ms": "0",
    "producer.override.batch.size": "16384",
    "producer.override.compression.type": "none",
}

RESOURCE_PROFILE = {
    "producer.override.linger.ms": "20",
    "producer.override.batch.size": "65536",
    "producer.override.compression.type": "lz4",
}


class ConfigUpdater:
    def __init__(self, configuration):
        self.configuration = configuration
        self.current_profile = None
        self.current_tasks = configuration.current_tasks
        self.current_drop_rate = configuration.current_drop_rate

        if self.configuration.dry_run:
            return

        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()

        self.custom_objects_api = client.CustomObjectsApi()
        connector_resource = self.get_connector_resource()
        self.current_profile = self.get_current_profile(connector_resource)
        self.current_tasks = int(connector_resource.get("spec", {}).get("tasksMax", self.current_tasks))
        try:
            self.current_drop_rate = float(connector_resource.get("spec", {}).get("config", {}).get(
                "mqtt.drop.rate", self.current_drop_rate))
        except (TypeError, ValueError):
            self.current_drop_rate = configuration.current_drop_rate

    def get_connector_resource(self):
        return self.custom_objects_api.get_namespaced_custom_object(
            group="kafka.strimzi.io",
            version="v1beta2",
            namespace=self.configuration.connector_namespace,
            plural="kafkaconnectors",
            name=self.configuration.connector_name,
        )

    def get_current_profile(self, resource):
        current_settings = resource.get("spec", {}).get("config", {})

        if self.profile_matches(current_settings, LATENCY_PROFILE):
            return "latency"
        if self.profile_matches(current_settings, RESOURCE_PROFILE):
            return "resource"
        return None

    @staticmethod
    def profile_matches(current_settings, profile):
        return all(current_settings.get(key) == value for key, value in profile.items())

    def apply_batching_profile(self, profile_name):
        profile = LATENCY_PROFILE if profile_name == "latency" else RESOURCE_PROFILE
        if self.configuration.dry_run:
            self.current_profile = profile_name
            return

        resource = self.get_connector_resource()
        connector_configuration = resource.get("spec", {}).get("config", {}).copy()
        connector_configuration.update(profile)

        self.custom_objects_api.patch_namespaced_custom_object(
            group="kafka.strimzi.io",
            version="v1beta2",
            namespace=self.configuration.connector_namespace,
            plural="kafkaconnectors",
            name=self.configuration.connector_name,
            body={"spec": {"config": connector_configuration}},
        )
        self.current_profile = profile_name

    def set_task_count(self, task_count):
        if self.configuration.dry_run:
            self.current_tasks = task_count
            return

        self.custom_objects_api.patch_namespaced_custom_object(
            group="kafka.strimzi.io",
            version="v1beta2",
            namespace=self.configuration.connector_namespace,
            plural="kafkaconnectors",
            name=self.configuration.connector_name,
            body={"spec": {"tasksMax": task_count}},
        )
        self.current_tasks = task_count

    def set_drop_rate(self, drop_rate):
        if self.configuration.dry_run:
            self.current_drop_rate = drop_rate
            return

        resource = self.get_connector_resource()
        connector_configuration = resource.get("spec", {}).get("config", {}).copy()
        connector_configuration["mqtt.drop.rate"] = str(drop_rate)
        self.custom_objects_api.patch_namespaced_custom_object(
            group="kafka.strimzi.io",
            version="v1beta2",
            namespace=self.configuration.connector_namespace,
            plural="kafkaconnectors",
            name=self.configuration.connector_name,
            body={"spec": {"config": connector_configuration}},
        )
        self.current_drop_rate = drop_rate
