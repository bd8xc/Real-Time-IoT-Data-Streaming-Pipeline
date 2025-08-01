import json

from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource


def parse_and_filter(value: str) -> str | None:
    TEMP_THRESHOLD = 30.0
    data = json.loads(value)
    try:
        message_id = data["message_id"]
        sensor_id = data["sensor_id"]
        temperature = float(data["readings"]["environmental"]["temperature_celsius"])
        timestamp = data["timestamp_utc"]
        
        if temperature > TEMP_THRESHOLD:
            alert_message = {
                "message_id": message_id,
                "sensor_id": sensor_id,
                "temperature": temperature,
                "alert": "High temperature detected",
                "timestamp": timestamp
            }
            return json.dumps(alert_message)
    except KeyError as e:
        print(f"Skipping malformed message in parse_and_filter: Missing key {e} in data: {value[:100]}...")
    except Exception as e:
        print(f"An unexpected error occurred during parse_and_filter: {e} for data: {value[:100]}...")
    return None


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()

    root_dir_list = __file__.split("/")[:-2]
    root_dir = "/".join(root_dir_list)

    env.add_jars(
        f"file://{root_dir}/lib/flink-sql-connector-kafka-3.1.0-1.18.jar"
    )

    properties = {
        "bootstrap.servers": "kafka:19092",
        "group.id": "iot-sensors",
    }

    earliest = False
    offset = (
        KafkaOffsetsInitializer.earliest()
        if earliest
        else KafkaOffsetsInitializer.latest()
    )

    kafka_source = (
        KafkaSource.builder()
        .set_topics("sensors")
        .set_properties(properties)
        .set_starting_offsets(offset)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    data_stream = env.from_source(
        kafka_source, WatermarkStrategy.no_watermarks(), "Kafka sensors topic"
    )

    print("start reading data from kafka")

    alerts = data_stream.map(parse_and_filter).filter(lambda x: x is not None)

    alerts.print()

    env.execute("Kafka Sensor Consumer")


if __name__ == "__main__":
    main()