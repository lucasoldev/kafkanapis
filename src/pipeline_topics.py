"""Effective topic names for the four external sources."""

from config import config

LOG_TOPICS = {
    f"/logs/{name}": f"pi-hole.logs.api.{name}"
    for name in ("dnsmasq", "ftl", "webserver")
}
IDEA_TOPICS = {
    "network_devices": config.PIHOLE_IDEAS_TOPIC_NETWORK_DEVICES,
    "top_clients": config.PIHOLE_IDEAS_TOPIC_TOP_CLIENTS,
    "upstreams": config.PIHOLE_IDEAS_TOPIC_UPSTREAMS,
    "ftl_status": config.PIHOLE_IDEAS_TOPIC_FTL_STATUS,
    "queries": config.PIHOLE_IDEAS_TOPIC_QUERIES,
}
TOPICS = [
    config.PIHOLE_LOCAL_LOG_TOPIC,
    *LOG_TOPICS.values(),
    *IDEA_TOPICS.values(),
    config.PUBLIC_APIS_TOPIC,
]
