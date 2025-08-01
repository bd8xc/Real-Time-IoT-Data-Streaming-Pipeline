import streamlit as st
import subprocess
import re
import time
import pandas as pd
import json
from datetime import datetime

# --- Configuration ---
KAFKA_SERVICE_NAME = "kafka"
FLINK_JOBMANAGER_SERVICE_NAME = "flink-jobmanager"
KAFKA_DATA_PATH = "/var/lib/kafka/data" # Kafka's default data directory inside the container

# --- Streamlit UI ---
st.set_page_config(layout="wide")
st.title("Docker-Compose Application Monitor")

# Initialize session state for storing historical data
if 'disk_usage_history' not in st.session_state:
    st.session_state['disk_usage_history'] = pd.DataFrame(columns=['Timestamp', 'Usage_GB'])
if 'container_stats_history' not in st.session_state:
    st.session_state['container_stats_history'] = pd.DataFrame() # Will build dynamically

# --- Data Fetching Functions ---

def run_docker_exec_command(service_name, command_args, suppress_errors_for=None):
    """
    Helper to run a command inside a Docker service container.
    Optionally suppresses error output if specific text is found in stderr.
    """
    full_command = ["docker", "compose", "exec", service_name] + command_args
    try:
        process = subprocess.run(full_command, capture_output=True, text=True, check=True, encoding='utf-8', errors='ignore')
        return process.stdout.strip(), process.stderr.strip()
    except subprocess.CalledProcessError as e:
        if suppress_errors_for and suppress_errors_for in e.stderr:
            return "", e.stderr.strip() # Return empty stdout, but keep stderr for info
        st.error(f"Error executing command in {service_name}: {e.stderr}")
        return None, None
    except FileNotFoundError:
        st.error("Docker Compose command not found. Is Docker installed and in your PATH?")
        return None, None

def get_kafka_disk_usage():
    """Gets Kafka disk usage using du -sh inside the container."""
    output, _ = run_docker_exec_command(KAFKA_SERVICE_NAME, ["du", "-sh", KAFKA_DATA_PATH])
    if output:
        match = re.match(r"([\d.]+)([KMGT])\s+.*", output)
        if match:
            value = float(match.group(1))
            unit = match.group(2)
            
            # Convert to GB for consistency
            if unit == 'K':
                return value / (1024 * 1024)
            elif unit == 'M':
                return value / 1024
            elif unit == 'G':
                return value
            elif unit == 'T':
                return value * 1024
    return None

def get_kafka_topic_info(topic_name="sensors"):
    """Gets Kafka topic info using kafka-topics.sh describe."""
    output, _ = run_docker_exec_command(KAFKA_SERVICE_NAME, [
        "kafka-topics", "--bootstrap-server", "localhost:9092", "--describe", "--topic", topic_name
    ])
    info = {"topic_name": topic_name}
    if output:
        lines = output.split('\n')
        if len(lines) > 0:
            match_summary = re.search(r"PartitionCount: (\d+).*ReplicationFactor: (\d+)", lines[0])
            if match_summary:
                info["partition_count"] = int(match_summary.group(1))
                info["replication_factor"] = int(match_summary.group(2))
            
            partitions = []
            for line in lines[1:]:
                match_partition = re.search(r"Partition: (\d+)\s+Leader: (\d+)\s+Replicas: (\d+)\s+Isr: (\d+)", line)
                if match_partition:
                    partitions.append({
                        "id": int(match_partition.group(1)),
                        "leader": int(match_partition.group(2)),
                        "replicas": int(match_partition.group(3)),
                        "isr": int(match_partition.group(4))
                    })
            info["partitions_details"] = partitions
    return info

def get_flink_job_overview():
    """Gets Flink job overview using curl inside the flink-jobmanager container and processes it."""
    output, _ = run_docker_exec_command(FLINK_JOBMANAGER_SERVICE_NAME, ["curl", "http://localhost:8081/jobs/overview"])
    if output:
        try:
            overview_data = json.loads(output)
            
            # Recalculate job counts from the 'jobs' list for consistency
            running_jobs_count = 0
            finished_jobs_count = 0
            failed_jobs_count = 0
            
            processed_jobs = []
            if overview_data.get('jobs'):
                for job in overview_data['jobs']:
                    job_state = job['state']
                    if job_state == 'RUNNING':
                        running_jobs_count += 1
                    elif job_state == 'FINISHED':
                        finished_jobs_count += 1
                    elif job_state == 'FAILED':
                        failed_jobs_count += 1
                    
                    # Convert timestamps and handle end-time for display
                    start_time_ms = job['start-time']
                    end_time_ms = job['end-time']

                    job['start-time-readable'] = datetime.fromtimestamp(start_time_ms / 1000).strftime('%Y-%m-%d %H:%M:%S') if start_time_ms != -1 else "N/A"
                    job['end-time-readable'] = datetime.fromtimestamp(end_time_ms / 1000).strftime('%Y-%m-%d %H:%M:%S') if end_time_ms != -1 else "Running" if job_state == 'RUNNING' else "N/A"
                    
                    processed_jobs.append(job)
            
            return {
                "jobs_running": running_jobs_count,
                "jobs_finished": finished_jobs_count,
                "jobs_failed": failed_jobs_count,
                "jobs": processed_jobs # Return processed jobs for table display
            }
        except json.JSONDecodeError as e:
            st.error(f"Error parsing Flink job overview JSON: {e}")
            return None
    return None

def get_docker_compose_stats():
    """
    Gets real-time container stats using docker compose stats --format json.
    Parses each line as a separate JSON object.
    """
    try:
        command = ["docker", "compose", "stats", "--no-stream", "--format", "json"]
        process = subprocess.run(command, capture_output=True, text=True, check=True, encoding='utf-8', errors='ignore')
        
        stats_list = []
        for line in process.stdout.strip().split('\n'):
            if line.strip(): 
                try:
                    stats_list.append(json.loads(line))
                except json.JSONDecodeError as e:
                    st.warning(f"Could not parse line as JSON: {line}. Error: {e}")
                    continue
        return stats_list
    except subprocess.CalledProcessError as e:
        st.error(f"Error getting Docker Compose stats: {e.stderr}")
        return None
    except FileNotFoundError:
        st.error("Docker Compose command not found. Is Docker installed and in your PATH?")
        return None

# --- Streamlit Display Logic ---

# Auto-refresh mechanism in sidebar
st.sidebar.header("Settings")
refresh_interval_sec = st.sidebar.slider("Refresh Interval (seconds)", min_value=5, max_value=30, value=10)
st.sidebar.write(f"Refreshing every {refresh_interval_sec} seconds.")

st.sidebar.info("Data updates every few seconds. Ensure your Docker Compose services are running (`docker compose up`) and your producer is generating data.")


# --- Display sections ---

st.header("Kafka Metrics")

# Kafka Disk Usage
st.subheader("Kafka Disk Usage")
current_usage_gb = get_kafka_disk_usage()
if current_usage_gb is not None:
    st.metric(label="Total Kafka Data Usage", value=f"{current_usage_gb:.2f} GB")
    # Add current usage to history
    new_entry = pd.DataFrame([{'Timestamp': pd.Timestamp.now(), 'Usage_GB': current_usage_gb}])
    st.session_state['disk_usage_history'] = pd.concat([st.session_state['disk_usage_history'], new_entry], ignore_index=True)
    if len(st.session_state['disk_usage_history']) > 1:
        st.line_chart(st.session_state['disk_usage_history'].tail(50), x='Timestamp', y='Usage_GB', use_container_width=True)
    else:
        st.info("Produce more data to see the disk usage trend!")
else:
    st.info("Could not fetch Kafka disk usage. Ensure Kafka container is running.")


# Kafka Topic Info
st.subheader("Kafka Topic Details (sensors topic)")
topic_info = get_kafka_topic_info()
if topic_info and topic_info.get('partition_count') is not None:
    st.write(f"**Topic:** {topic_info.get('topic_name', 'N/A')}")
    st.write(f"**Partition Count:** {topic_info.get('partition_count', 'N/A')}")
    st.write(f"**Replication Factor:** {topic_info.get('replication_factor', 'N/A')}")
    if topic_info.get('partitions_details'):
        st.write("**Partition Details:**")
        st.dataframe(pd.DataFrame(topic_info['partitions_details']), use_container_width=True)
    else:
        st.info("No partition details found. Ensure topic exists.")
else:
    st.info("Could not fetch Kafka topic details. Ensure Kafka container is running.")


st.header("Flink Metrics")
flink_overview = get_flink_job_overview()
if flink_overview:
    st.subheader("Flink Job Overview")
    st.write(f"**Running Jobs:** {flink_overview.get('jobs_running', 0)}")
    st.write(f"**Finished Jobs:** {flink_overview.get('jobs_finished', 0)}")
    st.write(f"**Failed Jobs:** {flink_overview.get('jobs_failed', 0)}")

    if flink_overview.get('jobs'):
        st.write("**Job Details:**")
        jobs_df = pd.DataFrame(flink_overview['jobs'])
        # Display selected columns for readability
        st.dataframe(jobs_df[['name', 'state', 'start-time-readable', 'end-time-readable']], use_container_width=True)
    else:
        st.info("No Flink job details found.")
else:
    st.info("Could not fetch Flink job overview. Ensure Flink JobManager is running.")


st.header("Docker Container Resource Usage")
container_stats = get_docker_compose_stats()
if container_stats:
    current_stats_df = pd.DataFrame(container_stats)
    current_stats_df['Timestamp'] = pd.Timestamp.now()

    # Append new stats and manage history
    if st.session_state['container_stats_history'].empty:
        st.session_state['container_stats_history'] = current_stats_df
    else:
        st.session_state['container_stats_history'] = pd.concat([st.session_state['container_stats_history'], current_stats_df], ignore_index=True)
        max_history_points = 50 
        if len(st.session_state['container_stats_history']) > max_history_points:
            st.session_state['container_stats_history'] = st.session_state['container_stats_history'].tail(max_history_points)

    st.dataframe(current_stats_df[['Name', 'CPUPerc', 'MemUsage', 'NetIO', 'BlockIO']], use_container_width=True)

    # Plotting resource usage trends
    if not st.session_state['container_stats_history'].empty:
        st.subheader("Container CPU and Memory Trends")
        history_for_plot = st.session_state['container_stats_history'].copy()
        
        # Clean and convert CPUPerc (e.g., "0.12%" -> 0.12)
        history_for_plot['CPUPerc_Num'] = history_for_plot['CPUPerc'].str.replace('%', '').astype(float)
        
        # Simple parsing for MemUsage (e.g., "100.00MiB / 1.944GiB" -> 100.00)
        def parse_mem_usage(mem_str):
            if isinstance(mem_str, str) and '/' in mem_str:
                value_str = mem_str.split('/')[0].strip()
                if 'MiB' in value_str:
                    return float(value_str.replace('MiB', ''))
                elif 'GiB' in value_str:
                    return float(value_str.replace('GiB', '')) * 1024 # Convert GiB to MiB
            return 0.0

        history_for_plot['MemUsage_MiB'] = history_for_plot['MemUsage'].apply(parse_mem_usage)
        
        for service_name in history_for_plot['Name'].unique():
            service_data = history_for_plot[history_for_plot['Name'] == service_name]
            if len(service_data) > 1: # Need at least 2 points for a line chart
                st.write(f"**{service_name} CPU Usage (%)**")
                st.line_chart(service_data, x='Timestamp', y='CPUPerc_Num', use_container_width=True)
                st.write(f"**{service_name} Memory Usage (MiB)**")
                st.line_chart(service_data, x='Timestamp', y='MemUsage_MiB', use_container_width=True)
    else:
        st.info("No historical container stats yet. Data will appear after a few refreshes.")
else:
    st.info("Could not fetch Docker Compose container statistics.")

# Auto-refresh Streamlit
time.sleep(refresh_interval_sec)
st.rerun()