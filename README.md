# Real-Time Website Log Analyzer

This project is a real-time data streaming architecture built for analyzing website logs. It uses Apache Kafka for data ingestion, Apache Spark (PySpark) for real-time stream processing and aggregation, and Streamlit for interactive visualization. 

## Architecture Overview

1.  **Kafka Producer (`producer.py`)**: Simulates a web server by generating fake access logs (JSON format) and publishing them to a Kafka topic (`website_logs`).
2.  **Message Broker (`docker-compose.yml`)**: Apache Kafka and Zookeeper running in Docker containers.
3.  **Spark Streaming Analyzer (`analyzer.py`)**: PySpark application that consumes the Kafka stream, performs aggregations (status codes, URLs, traffic over 1-minute windows), and stores the results in a local SQLite database (`logs_analytics.db`).
4.  **Dashboard (`dashboard.py`)**: A Streamlit web application that queries the SQLite database and displays real-time metrics and charts.

## Prerequisites

Before running the application, ensure you have the following installed on your system:
-   **Docker Desktop** (to run Kafka and Zookeeper)
-   **Python 3.8+**
-   **Java 8 or 11+** (Required by PySpark)
-   **Visual C++ Redistributable** (Sometimes required on Windows for some Python packages)

## Setup Instructions

1.  **Create a Virtual Environment**
    Open your terminal or command prompt in the project directory and run:
    ```bash
    python -m venv venv
    ```
    Activate the virtual environment:
    -   **Windows**: `venv\Scripts\activate`
    -   **Mac/Linux**: `source venv/bin/activate`

2.  **Install Python Dependencies**
    ```bash
    pip install -r requirements.txt
    ```

## Execution Guide

You will need multiple terminal windows to run the different components simultaneously. Ensure your virtual environment is activated in each terminal where you run a Python script.

### Step 1: Start Kafka and Zookeeper

Open a terminal in the project directory and start the containers in detached mode:
```bash
docker-compose up -d
```
*Wait a few seconds for the broker to fully initialize before proceeding.*

### Step 2: Start the Log Producer

Open a new terminal, activate the virtual environment, and run:
```bash
python producer.py
```
*You should see logs being generated and sent to the Kafka broker.*

### Step 3: Start the PySpark Analyzer

Open another terminal, activate the virtual environment, and run:
```bash
python analyzer.py
```
*This script will start consuming logs from Kafka, processing them, and writing aggregated data to `logs_analytics.db`.*

### Step 4: Start the Streamlit Dashboard

Open a final terminal, activate the virtual environment, and run:
```bash
streamlit run dashboard.py
```
*This will automatically open the real-time dashboard in your default web browser (usually at http://localhost:8501).*

## Troubleshooting

-   **PySpark Configuration Error**: Ensure you have Java installed and the `JAVA_HOME` environment variable is set correctly.
-   **Kafka Connection Refused**: Verify that your Docker containers are running using `docker ps`. Sometimes Kafka needs a moment to start up. If it still fails, try `docker-compose restart`.
-   **Missing Data in Dashboard**: The Spark application processes traffic in 1-minute tumbling windows. You may need to wait up to a minute for the "Traffic Over Time" chart to populate.
