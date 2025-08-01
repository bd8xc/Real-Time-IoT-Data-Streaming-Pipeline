import json
import logging
from datetime import datetime

from pyflink.common import Row, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors import JdbcSink
from pyflink.datastream.connectors.jdbc import (
    JdbcConnectionOptions,
    JdbcExecutionOptions,
)
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)

KAFKA_HOST = "kafka:19092"
POSTGRES_HOST = "postgres:5432"

def parse_data(data: str) -> Row:
    data_json = json.loads(data)
    try:
        message_id = data_json["message_id"]
        sensor_id = int(data_json["sensor_id"])
        message_content = json.dumps(data_json["readings"])
        timestamp_str = data_json["timestamp_utc"]
        
        timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
        
        return Row(message_id, sensor_id, message_content, timestamp)
    except KeyError as e:
        print(f"Skipping malformed message in parse_data: Missing key {e} in data: {data[:100]}...")
        return Row(None, None, None, None)
    except Exception as e:
        print(f"An unexpected error occurred during parse_data: {e} for data: {data[:100]}...")
        return Row(None, None, None, None)


def filter_temperatures(value: str) -> str | None:
    TEMP_THRESHOLD = 30.0
    data_json = json.loads(value)
    try:
        message_id = data_json["message_id"]
        sensor_id = int(data_json["sensor_id"])
        temperature = float(data_json["readings"]["environmental"]["temperature_celsius"])
        timestamp = data_json["timestamp_utc"]

        if temperature > TEMP_THRESHOLD:
            alert_message = {
                "message_id": message_id,
                "sensor_id": sensor_id,
                "temperature": temperature,
                "alert": "High temperature detected",
                "timestamp": timestamp,
            }
            return json.dumps(alert_message)
    except KeyError as e:
        print(f"Skipping malformed message in filter_temperatures: Missing key {e} in data: {value[:100]}...")
    except Exception as e:
        print(f"An unexpected error occurred during filter_temperatures: {e} for data: {value[:100]}...")
    return None


def initialize_env() -> StreamExecutionEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()

    root_dir_list = __file__.split("/")[:-2]
    root_dir = "/".join(root_dir_list)

    env.add_jars(
        f"file://{root_dir}/lib/flink-connector-jdbc-3.1.2-1.18.jar",
        f"file://{root_dir}/lib/postgresql-42.7.3.jar",
        f"file://{root_dir}/lib/flink-sql-connector-kafka-3.1.0-1.18.jar",
    )

    return env


def configure_source(server: str, earliest: bool = False) -> KafkaSource:
    properties = {
        "bootstrap.servers": server,
        "group.id": "iot-sensors",
    }

    offset = KafkaOffsetsInitializer.latest()
    if earliest:
        offset = KafkaOffsetsInitializer.earliest()

    kafka_source = (
        KafkaSource.builder()
        .set_topics("sensors")
        .set_properties(properties)
        .set_starting_offsets(offset)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    return kafka_source


def configure_postgre_sink(sql_dml: str, type_info: Types) -> JdbcSink:
    return JdbcSink.sink(
        sql_dml,
        type_info,
        JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
        .with_url(f"jdbc:postgresql://{POSTGRES_HOST}/flinkdb")
        .with_driver_name("org.postgresql.Driver")
        .with_user_name("flinkuser")
        .with_password("flinkpassword")
        .build(),
        JdbcExecutionOptions.builder()
        .with_batch_interval_ms(1000)
        .with_batch_size(200)
        .with_max_retries(5)
        .build(),
    )


def configure_kafka_sink(server: str, topic_name: str) -> KafkaSink:

    return (
        KafkaSink.builder()
        .set_bootstrap_servers(server)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic_name)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def main() -> None:
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.INFO)
    logger.addHandler(logging.StreamHandler())

    logger.info("Initializing environment")
    env = initialize_env()

    logger.info("Configuring source and sinks")
    kafka_source = configure_source(KAFKA_HOST)
    sql_dml = (
        "INSERT INTO raw_sensors_data (message_id, sensor_id, message, timestamp) "
        "VALUES (?, ?, ?, ?)"
    )
    TYPE_INFO = Types.ROW(
        [
            Types.STRING(),
            Types.INT(),
            Types.STRING(),
            Types.SQL_TIMESTAMP(),
        ]
    )
    jdbc_sink = configure_postgre_sink(sql_dml, TYPE_INFO)
    kafka_sink = configure_kafka_sink(KAFKA_HOST, "alerts")
    logger.info("Source and sinks initialized")

    data_stream = env.from_source(
        kafka_source, WatermarkStrategy.no_watermarks(), "Kafka sensors topic"
    )

    parsed_data_stream = data_stream.map(parse_data, output_type=TYPE_INFO).filter(lambda x: x[0] is not None)
    
    alarms_data = data_stream.map(
        filter_temperatures, output_type=Types.STRING()
    ).filter(lambda x: x is not None)
    logger.info("Defined transformations to data stream")

    logger.info("Ready to sink data")
    alarms_data.print()
    alarms_data.sink_to(kafka_sink)
    parsed_data_stream.add_sink(jdbc_sink)

    env.execute("Flink PostgreSQL and Kafka Sink")


if __name__ == "__main__":
    main()