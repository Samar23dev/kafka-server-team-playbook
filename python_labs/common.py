import json
import os
import time
import urllib.request
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

# Broker SASL configuration matching 3-broker kafka-stack docker-compose
KAFKA_BOOTSTRAP = "localhost:9092,localhost:9093,localhost:9094"
SASL_USER = "admin"
SASL_PASSWORD = "admin-secret-password"

def get_kafka_config(extra_config=None):
    """Returns base SASL_PLAINTEXT config dictionary for confluent-kafka."""
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": SASL_USER,
        "sasl.password": SASL_PASSWORD,
    }
    if extra_config:
        conf.update(extra_config)
    return conf

def get_vault_credentials(username, vault_url=None, vault_token=None):
    """Fetches SASL username/password from HashiCorp Vault KV v2 (enterprise profile)."""
    url = (vault_url or os.getenv("VAULT_ADDR", "http://localhost:8200")).rstrip("/")
    token = vault_token or os.getenv("VAULT_TOKEN", "dev-root-token")
    req = urllib.request.Request(
        f"{url}/v1/secret/data/kafka/{username}",
        headers={"X-Vault-Token": token},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
        return payload["data"]["data"]

def get_kafka_config_from_vault(username="admin", extra_config=None):
    """Returns SASL/SCRAM-SHA-256 config populated dynamically from HashiCorp Vault."""
    creds = get_vault_credentials(username)
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": creds["username"],
        "sasl.password": creds["password"],
    }
    if extra_config:
        conf.update(extra_config)
    return conf

def get_admin_client():
    return AdminClient(get_kafka_config())

def ensure_topic(topic_name, num_partitions=3, replication_factor=1):
    """Creates topic if it does not already exist."""
    admin = get_admin_client()
    cluster_metadata = admin.list_topics(timeout=10)
    
    if topic_name in cluster_metadata.topics:
        existing = cluster_metadata.topics[topic_name]
        print(f"Topic '{topic_name}' already exists ({len(existing.partitions)} partitions).")
        return

    new_topic = NewTopic(
        topic=topic_name,
        num_partitions=num_partitions,
        replication_factor=replication_factor,
    )
    
    futures = admin.create_topics([new_topic])
    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic '{topic}' with {num_partitions} partition(s).")
        except KafkaException as e:
            print(f"Failed to create topic '{topic}': {e}")
            raise
    time.sleep(1)  # Allow metadata to propagate
