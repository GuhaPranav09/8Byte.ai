# Use official Airflow image as base (recommended)
FROM apache/airflow:2.9.2

# Switch to root to install extra dependencies
USER root

# Install any system dependencies you may need (example: git, nano, etc.)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    git \
    nano \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user
USER airflow

# Install Python packages if needed
# Example: RUN pip install some-package

# Install Python dependencies
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt

# Create necessary directories
USER root
RUN mkdir -p /opt/airflow/scripts /opt/airflow/logs /opt/airflow/dags /opt/airflow/plugins
RUN chown -R airflow: /opt/airflow/scripts /opt/airflow/logs /opt/airflow/dags /opt/airflow/plugins

USER airflow
