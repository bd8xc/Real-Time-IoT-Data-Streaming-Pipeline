import time
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewPartitions
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "sensors"
SLEEP_TIME = 0.001
MAX_PARTITIONS = 200

SENSOR_TYPES = ["Temperature", "Pressure", "Humidity", "Light", "Motion", "Vibration", "CO2", "Gas", "Flow", "Level", "DoorOpen", "Occupancy", "NoiseLevel", "AirQuality"]
LOCATIONS = ["BuildingA-Floor1-ZoneA", "BuildingA-Floor1-ZoneB", "BuildingB-Warehouse-Sec1", "BuildingB-Warehouse-Sec2",
             "Outdoor-North-Entry", "Outdoor-South-Exit", "ServerRoom-Rack1-UnitC", "ServerRoom-Rack2-UnitD",
             "Factory-Line1-StationA", "Factory-Line1-StationB", "Lab-SectionA-Bench1", "Lab-SectionB-Bench2",
             "Basement-Storage-Shelf1", "Attic-Ventilation-Unit"]
MANUFACTURERS = ["SensorTech Inc.", "IoT Solutions Co.", "Global Sensors Ltd.", "SmartSense Corp.", "ProData Devices", "NextGen Sensors", "EvoTech Systems"]
STATUS_CODES = ["OK", "WARNING", "ERROR", "CRITICAL", "MAINTENANCE", "OFFLINE", "PENDING_CALIBRATION"]
EVENT_TYPES = ["measurement", "alert", "status_update", "log_event", "system_health", "configuration_change", "audit_log"]

def generate_massive_sensor_data(sensor_id: int) -> dict:
    data = {
        "message_id": str(uuid.uuid4()),
        "sensor_id": sensor_id,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "event_type": random.choice(EVENT_TYPES),
        "location": random.choice(LOCATIONS),
        "sensor_type": random.choice(SENSOR_TYPES),
        "manufacturer": random.choice(MANUFACTURERS),
        "model_number": f"MDL-{random.randint(1000, 9999)}-{random.choice(['A','B','C'])}",
        "firmware_version": f"v{random.randint(1, 10)}.{random.randint(0, 99)}.{random.randint(0, 999)}",
        "hardware_version": f"HW-{random.randint(1, 5)}.{random.randint(0, 9)}",
        "serial_number": str(uuid.uuid4())[:16],
        "device_class": random.choice(["ClassA", "ClassB", "ClassC"]),
        "deployment_id": str(uuid.uuid4())[0:8],

        "readings": {
            "environmental": {
                "temperature_celsius": round(random.uniform(5.0, 45.0), 3),
                "pressure_hpa": round(random.uniform(850.0, 1150.0), 3),
                "humidity_percent": round(random.uniform(10.0, 100.0), 3),
                "light_lux": round(random.uniform(0.0, 2000.0), 3),
                "co2_ppm": random.randint(250, 5000),
                "co_ppm": random.randint(0, 50),
                "voc_ppb": random.randint(0, 1000),
                "pm2_5_ug_m3": round(random.uniform(0.0, 200.0), 2),
            },
            "motion_vibration": {
                "vibration_hz_x": round(random.uniform(0.0, 100.0), 3),
                "vibration_hz_y": round(random.uniform(0.0, 100.0), 3),
                "vibration_hz_z": round(random.uniform(0.0, 100.0), 3),
                "motion_detected": random.choice([True, False]),
                "occupancy_count": random.randint(0, 10),
            },
            "power": {
                "voltage_v": round(random.uniform(1.5, 24.0), 3),
                "current_ma": round(random.uniform(1.0, 500.0), 3),
                "power_mw": round(random.uniform(5.0, 2000.0), 3),
                "energy_kwh_total": round(random.uniform(0.0, 1000.0), 5),
                "battery_level_percent": round(random.uniform(5.0, 100.0), 2),
                "power_source": random.choice(["Battery", "Mains", "Solar"]),
            },
            "flow_level": {
                "flow_rate_lpm": round(random.uniform(0.0, 100.0), 3),
                "total_flow_liters": round(random.uniform(0.0, 10000.0), 2),
                "level_percent": round(random.uniform(0.0, 100.0), 2),
            },
            "misc": {
                "noise_db": round(random.uniform(20.0, 120.0), 2),
                "magnetic_field_gauss": round(random.uniform(0.0, 10.0), 2),
            }
        },

        "signal_strength_dbm": random.randint(-120, -30),
        "rssi_dbm": random.randint(-110, -20),
        "snr_db": round(random.uniform(0.0, 30.0), 2),
        "is_online": random.choice([True, False]),
        "uptime_seconds": random.randint(3600 * 24, 86400 * 365),
        "last_seen_timestamp": (datetime.now(timezone.utc) - timedelta(seconds=random.randint(0, 600))).isoformat(),
        "network_type": random.choice(["Wi-Fi", "Ethernet", "Cellular", "LoRaWAN", "Zigbee", "Bluetooth"]),
        "ip_address": f"{random.randint(10,254)}.{random.randint(0,254)}.{random.randint(0,254)}.{random.randint(0,254)}",
        "mac_address": ":".join(["%02x" % random.randint(0, 255) for _ in range(6)]),
        "network_ssid": random.choice(["IoT_Net_Prod", "Guest_IoT_Dev", "Corp_Secure_IoT", "Public_Sensor_Net"]),
        "packet_loss_percent": round(random.uniform(0.0, 5.0), 3),
        "latency_ms": random.randint(1, 1000),
        "reconnect_attempts": random.randint(0, 10),
        "last_connection_status": random.choice(["Connected", "Disconnected", "Connecting"]),

        "status_code": random.choice(STATUS_CODES),
        "status_message": random.choice(["Operational", "Degraded Performance", "Requires Attention", "Offline", "Error Condition", "Low Battery", "High Temp"]),
        "alert_triggered": random.choice([True, False]),
        "alert_type": random.choice([None, "HighTemperature", "LowBattery", "Offline", "HighCO2"]),
        "alert_severity": random.choice([None, "Low", "Medium", "High", "Critical"]),
        "next_ping_due_s": random.randint(10, 120),
        "health_score": random.randint(0, 100),

        "last_maintenance_date": (datetime.now(timezone.utc) - timedelta(days=random.randint(0, 1000))).isoformat(),
        "next_calibration_due": (datetime.now(timezone.utc) + timedelta(days=random.randint(0, 730))).isoformat(),
        "last_firmware_update": (datetime.now(timezone.utc) - timedelta(days=random.randint(0, 365))).isoformat(),
        "error_code": random.choice([None, "SYS_ERR_001", "COMM_FAIL_102", "SENSOR_FAULT_203", "BATT_LOW_401", "CALIB_NEEDED"]),
        "error_description": random.choice([None, "System reboot required", "Lost connection to gateway", "Temperature sensor reading out of spec", "Battery voltage critical", "Recalibration overdue"]),
        "maintenance_flag": random.choice([True, False]),
        "alert_threshold_temp_c": round(random.uniform(25.0, 35.0), 2),
        "alert_threshold_pressure_hpa": round(random.uniform(1050.0, 1100.0), 2),
        "install_date": (datetime.now(timezone.utc) - timedelta(days=random.randint(730, 1825))).isoformat(),
        "warranty_ends_date": (datetime.now(timezone.utc) + timedelta(days=random.randint(0, 365))).isoformat(),
        "is_active": True,
        "lifecycle_stage": random.choice(["production", "staging", "development", "retired", "decommissioned"]),
        "deployment_region": random.choice(["NA_East", "NA_West", "EU_Central", "APAC_South", "SA_Brazil"]),
        "data_frequency_s": random.randint(1, 300),
        "data_retention_days": random.choice([30, 90, 180, 365]),
        "processor_unit_temp_c": round(random.uniform(20.0, 80.0), 2),
        "storage_free_mb": random.randint(10, 500),
        "uptime_restart_count": random.randint(0, 50),
        "last_boot_time": (datetime.now(timezone.utc) - timedelta(seconds=random.randint(0, 86400 * 30))).isoformat(),

        "gps_coords": {
            "latitude": round(random.uniform(-90.0, 90.0), 8),
            "longitude": round(random.uniform(-180.0, 180.0), 8),
            "accuracy_meters": round(random.uniform(1.0, 50.0), 2),
            "geohash": str(uuid.uuid4())[:7]
        },
        "altitude_meters": round(random.uniform(0.0, 8000.0), 2),
        "pressure_at_altitude_hpa": round(random.uniform(400.0, 1100.0), 2),
        "speed_kmh": round(random.uniform(0.0, 100.0), 2) if "Motion" in SENSOR_TYPES else None,

        **{f"metadata_field_{i}": random.choice([random.randint(0, 10000), f"dynamic_value_{i}_" + str(uuid.uuid4())[:4], round(random.uniform(0.0, 500.0), 5), random.choice([True, False, None])]) for i in range(1, 71)},
        **{f"custom_tag_{i}": random.choice(["TagA", "TagB", "TagC", "TagD", "TagE"]) for i in range(1, 21)},
        **{f"sensor_calibration_offset_{i}": round(random.uniform(-0.5, 0.5), 3) for i in range(1, 11)}
    }
    return data

def get_kafka_clients():
    for i in range(20):
        try:
            print("Attempting to connect to Kafka...")
            admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks='all',
                retries=5,
                linger_ms=10,
                batch_size=16384 * 4
            )
            print("Connection to Kafka successful.")
            return admin_client, producer
        except NoBrokersAvailable:
            print(f"Kafka not ready. Retrying in 5s... ({i+1}/20)")
            time.sleep(5)
    raise ConnectionError("Could not connect to Kafka after multiple retries.")

def get_partition_count(admin_client, topic):
    topic_metadata = admin_client.describe_topics(topics=[topic])
    return len(topic_metadata[0]['partitions'])

def main():
    admin_client, producer = get_kafka_clients()

    sensor_counter = 1
    while True:
        current_partitions = get_partition_count(admin_client, TOPIC_NAME)
        if (sensor_counter % 5 == 0) and (current_partitions < MAX_PARTITIONS):
            new_partition_count = current_partitions + 1
            print(f"-> SCALING UP: Increasing partitions for '{TOPIC_NAME}' to {new_partition_count}")
            partition_map = {TOPIC_NAME: NewPartitions(total_count=new_partition_count)}
            try:
                admin_client.create_partitions(partition_map)
                print(f"Successfully increased partitions to {new_partition_count}.")
            except TopicAlreadyExistsError:
                print(f"Topic '{TOPIC_NAME}' already has {current_partitions} partitions. Skipping.")
            except Exception as e:
                print(f"Error creating partitions: {e}")
            time.sleep(2)
            current_partitions = get_partition_count(admin_client, TOPIC_NAME)

        sensor_id = random.randint(1, MAX_PARTITIONS * 10)
        sensor_data = generate_massive_sensor_data(sensor_id)
        
        producer.send(TOPIC_NAME, key=str(sensor_id).encode('utf-8'), value=sensor_data)
        print(f"Produced data for sensor_{sensor_id} | Current Partitions: {current_partitions} | Message ID: {sensor_data['message_id']}")
        
        sensor_counter += 1
        time.sleep(SLEEP_TIME)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nShutting down producer.")
    except Exception as e:
        print(f"An error occurred: {e}")