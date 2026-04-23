@echo off
echo Starting Real-Time Kafka Log Analyzer Project...

:: Check if virtual environment exists and create a command prefix
set "CMD_PREFIX="
if exist "venv\Scripts\activate.bat" (
    echo Found virtual environment 'venv'. It will be activated in the child processes.
    set "CMD_PREFIX=call venv\Scripts\activate.bat && "
) else if exist "abc\Scripts\activate.bat" (
    echo Found virtual environment 'abc'. It will be activated in the child processes.
    set "CMD_PREFIX=call abc\Scripts\activate.bat && "
)

echo.
echo Step 1: Starting Kafka and Zookeeper via Docker Compose...
call docker-compose up -d
if %errorlevel% neq 0 (
    echo [ERROR] Failed to start Docker containers. Please ensure Docker Desktop is running.
    pause
    exit /b %errorlevel%
)
echo Docker containers are up and running!

echo.
echo Waiting 10 seconds for Kafka to fully initialize...
ping -n 12 127.0.0.1 > nul 2>&1

echo.
echo Step 2: Starting the Log Producer...
start "Log Producer" cmd /k "%CMD_PREFIX%python producer.py"

echo.
echo Step 3: Starting PySpark Analyzer...
start "Spark Analyzer" cmd /k "%CMD_PREFIX%python analyzer.py"

echo.
echo Step 4: Starting Streamlit Dashboard...
start "Streamlit Dashboard" cmd /k "%CMD_PREFIX%streamlit run dashboard.py"

echo.
echo All components have been started in separate windows!
echo Close this window or press any key to exit this launcher...
pause >nul
