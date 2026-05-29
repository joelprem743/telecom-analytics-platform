import json
import random
import time
from datetime import datetime

from google.cloud import pubsub_v1


# --------------------------------------------------
# GCP CONFIG
# --------------------------------------------------

PROJECT_ID = "active-area-495811-b9"

TOPIC_ID = "telecom-cdr-topic"


# --------------------------------------------------
# PUBSUB CLIENT
# --------------------------------------------------

publisher = pubsub_v1.PublisherClient()

topic_path = publisher.topic_path(
    PROJECT_ID,
    TOPIC_ID
)


# --------------------------------------------------
# STATIC DATA
# --------------------------------------------------

regions = [
    "Hyderabad",
    "Chennai",
    "Bangalore",
    "Mumbai",
    "Delhi"
]

network_types = [
    "4G",
    "5G"
]

device_types = [
    "Android",
    "iPhone"
]

call_types = [
    "OUTGOING",
    "INCOMING"
]

tower_mapping = {
    "Hyderabad": ["HYD_TWR_101", "HYD_TWR_102"],
    "Chennai": ["CHN_TWR_201", "CHN_TWR_202"],
    "Bangalore": ["BLR_TWR_301", "BLR_TWR_302"],
    "Mumbai": ["MUM_TWR_401", "MUM_TWR_402"],
    "Delhi": ["DEL_TWR_501", "DEL_TWR_502"]
}


# --------------------------------------------------
# FRAUD TEST SUBSCRIBERS
# --------------------------------------------------

spam_subscriber = "SUB_SPAM_1001"

short_call_subscriber = "SUB_SHORT_2001"

tower_hopper_subscriber = "SUB_HOPPER_3001"


# --------------------------------------------------
# NORMAL EVENT GENERATION
# --------------------------------------------------

def generate_normal_event():

    region = random.choice(regions)

    return {
        "subscriber_id": f"SUB_{random.randint(1000, 9999)}",
        "receiver_id": f"SUB_{random.randint(1000, 9999)}",
        "call_type": random.choice(call_types),
        "call_duration": random.randint(20, 600),
        "tower_id": random.choice(tower_mapping[region]),
        "region": region,
        "device_type": random.choice(device_types),
        "network_type": random.choice(network_types),
        "call_status": "SUCCESS",
        "roaming_flag": random.choice([True, False]),
        "event_timestamp": datetime.utcnow().isoformat()
    }


# --------------------------------------------------
# SPAM CALL FRAUD
# --------------------------------------------------

def generate_spam_call_event():

    region = random.choice(regions)

    return {
        "subscriber_id": spam_subscriber,
        "receiver_id": f"SUB_{random.randint(1000, 9999)}",
        "call_type": "OUTGOING",
        "call_duration": random.randint(30, 120),
        "tower_id": random.choice(tower_mapping[region]),
        "region": region,
        "device_type": "Android",
        "network_type": "5G",
        "call_status": "SUCCESS",
        "roaming_flag": False,
        "event_timestamp": datetime.utcnow().isoformat()
    }


# --------------------------------------------------
# SHORT CALL FRAUD
# --------------------------------------------------

def generate_short_call_event():

    region = random.choice(regions)

    return {
        "subscriber_id": short_call_subscriber,
        "receiver_id": f"SUB_{random.randint(1000, 9999)}",
        "call_type": "OUTGOING",
        "call_duration": random.randint(1, 5),
        "tower_id": random.choice(tower_mapping[region]),
        "region": region,
        "device_type": "iPhone",
        "network_type": "4G",
        "call_status": "SUCCESS",
        "roaming_flag": False,
        "event_timestamp": datetime.utcnow().isoformat()
    }


# --------------------------------------------------
# TOWER HOPPING FRAUD
# --------------------------------------------------

tower_hop_sequence = [
    ("Hyderabad", "HYD_TWR_101"),
    ("Chennai", "CHN_TWR_201"),
    ("Mumbai", "MUM_TWR_401"),
    ("Delhi", "DEL_TWR_501")
]

tower_hop_index = 0


def generate_tower_hop_event():

    global tower_hop_index

    region, tower = tower_hop_sequence[
        tower_hop_index % len(tower_hop_sequence)
    ]

    tower_hop_index += 1

    return {
        "subscriber_id": tower_hopper_subscriber,
        "receiver_id": f"SUB_{random.randint(1000, 9999)}",
        "call_type": "OUTGOING",
        "call_duration": random.randint(40, 200),
        "tower_id": tower,
        "region": region,
        "device_type": "Android",
        "network_type": "5G",
        "call_status": "SUCCESS",
        "roaming_flag": True,
        "event_timestamp": datetime.utcnow().isoformat()
    }


# --------------------------------------------------
# PUBLISH EVENT
# --------------------------------------------------

def publish_event(event):

    data = json.dumps(event).encode("utf-8")

    future = publisher.publish(
        topic_path,
        data=data
    )

    future.result()

    print(f"Published Event: {event}")


# --------------------------------------------------
# MAIN STREAM LOOP
# --------------------------------------------------

if __name__ == "__main__":

    while True:

        fraud_selector = random.randint(1, 100)

        # ~70% NORMAL TRAFFIC
        if fraud_selector <= 70:
            event = generate_normal_event()

        # ~15% SPAM FRAUD
        elif fraud_selector <= 85:
            event = generate_spam_call_event()

        # ~10% SHORT CALL FRAUD
        elif fraud_selector <= 95:
            event = generate_short_call_event()

        # ~5% TOWER HOPPING
        else:
            event = generate_tower_hop_event()

        publish_event(event)

        time.sleep(0.5)
