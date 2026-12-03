Issues pushing to GitHub
=========================
ERROR:\
git@github.com: Permission denied (publickey).
fatal: Could not read from remote repository.

Please make sure you have the correct access rights
and the repository exists.
-----------------
SOLUTION:\
Open PowerShell as Administrator and run:
Get-Service ssh-agent

If it shows Stopped, run:\
Set-Service -Name ssh-agent -StartupType Automatic\
Start-Service ssh-agent

Then verify: Get-Service ssh-agent

You want:

Status   Name
------   ----
Running  ssh-agent

After that, back to PyCharm terminal:\
ssh-add $HOME\.ssh\"your-ssh-key"

Then: ssh-add -l

Test GitHub: ssh -T git@github.com

You're ready to push!


Decimal formatting
==========
two decimal points ==> :.2f\
Ex. ==> print(f"{delayed_percent:.2f}% of vehicles are delayed")



Error running create_schema.py
============
ERROR:\
Traceback (most recent call last):
  File "C:\Users\kahnm\PycharmProjects\cis260-capstone-transit-analytics-platform\database\create_schema.py", line 58, in <module>
    create_schema()\
  File "C:\Users\kahnm\PycharmProjects\cis260-capstone-transit-analytics-platform\database\create_schema.py", line 17, in create_schema
    connection = psycopg.connect(
                 ^^^^^^^^^^^^^^^^ \
  File "C:\Users\kahnm\PycharmProjects\cis260-capstone-transit-analytics-platform\.venv\Lib\site-packages\psycopg\connection.py", line 126, in connect
    raise last_ex.with_traceback(None) \
psycopg.OperationalError: connection failed: connection to server at "localhost" (::1), port 5432 failed: fe_sendauth: no password supplied \

SOLUTION:\
Make sure nomenclature both in .env and files are the same

TIMESTAMPTZ
=======
TIMESTAMPTZ is short for TIMESTAMP WITH TIME ZONE


Issues loading GTFS
======
ERROR:\
Connected to database: mbta_pipeline
Connecting to PostgreSQL...
Connected.
Database: mbta_pipeline
Schema: public

Tables found:

Clearing existing GTFS data...

GTFS load failed. Changes rolled back.
Traceback (most recent call last):
  File "C:\Users\kahnm\PycharmProjects\cis260-capstone-transit-analytics-platform\ingestion\static\load_gtfs.py", line 331, in <module>
    load_gtfs()
  File "C:\Users\kahnm\PycharmProjects\cis260-capstone-transit-analytics-platform\ingestion\static\load_gtfs.py", line 303, in load_gtfs
    cursor.execute("""
  File "C:\Users\kahnm\PycharmProjects\cis260-capstone-transit-analytics-platform\.venv\Lib\site-packages\psycopg\cursor.py", line 117, in execute
    raise ex.with_traceback(None)
psycopg.errors.UndefinedTable: relation "stop_times" does not exist

SOLUTION:\
Check indentation and file structure in create_schema file, run diagnostic print statements,


pgAdmin password issues
=======
If password issues arise, right-click pg server > clear saved password>\
    right-click server again > reconnect > enter password

String indices when cleaning dictionaries
================
ERROR:\
Traceback (most recent call last):
  File "C:\Users\kahnm\PycharmProjects\data-engineering-practice\week_01\day_03_python.py", line 50, in <module>
    if v["vehicle_id"] is not None:
       ~^^^^^^^^^^^^^^
TypeError: string indices must be integers, not 'str'

SOLUTION:\
Check you're calling the entire list, not just the first index 
when reassigning dict/list names. Ex. mv = messy_vehicles[0]
Should be mv = messy_vehicles

Fetching dict values with .get() vs dict["value"]
========
You can use .get() if fetching straight from a dict.
If fetching from a list, you'd need dict[0].get("value"),
because vehicles[0] is the 1st dict in the list.\
Useful structure:\
dict  → .get("key")\
list  → [index] or loop through it\
str   → string methods, not .get()\
None  → cannot use .get()\
----------
Why use {} as the second argument?\
Because .get() can take a default value:\
dictionary.get("key", default_value)\
attributes = vehicle.get("attributes", {}) --> means:\
Get "attributes". If it doesn't exist, give me an empty dictionary instead.

Kafka Setup
===
> KAFKA PRODUCER
  - Download Apache Kafka
  - Make sure -> Java 17+
  - Initialize Kafka - Generate Kafka cluster ID
  - Format KRaft storage
  - Start Kafka broker
  - Create & verify Kafka topic
  - Install Python Kafka client - confluent-kafka
  - (The consumer at times appears to sit there doing nothing. 
    That's normal — it's waiting for new Kafka messages.)
  - Create Python producer script
  - Import Kafka producer script into ingestion file


  - Don't just repeatedly close the PyCharm process window if you can avoid it;\
using Ctrl+C gives consumer.close() a chance to run properly.
  - Start up Kafka broker on command line before running anything on IDE:
    - "KAFKA_DIRECTORY"
    - $env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
    - .\bin\windows\kafka-server-start.bat config\server.properties
    - Then test connection with: Test-NetConnection 127.0.0.1 -Port 9092
    - Test broker:
      - .\bin\windows\kafka-broker-api-versions.bat --bootstrap-server 127.0.0.1:9092

  - If kafka broker won't start, might be because:
    - it didn't shut down properly
    - still recognizing deleted files or OS wont let it delete files
  - Kafka does not run well in Windows
    - create a kafka broker container in docker so it lives in a linux env
      - recreate mbta topics in terminal
      - One useful command to keep handy from now on is:
      docker ps --filter "name=mbta-kafka"
      - If it says Up, Kafka is running. If nothing appears, start it with:
       docker start mbta-kafka

    - run the consumer first as a module instead from the terminal inside project root:
      python -m streaming.consumer
    - then run the producer
    - then run run_collectors.py

      - start broker: docker start mbta-kafka
      - stop broker: docker stop mbta-kafka
      
      ### Normal ingestion flow
    - docker start mbta-kafka
    - python -m streaming.consumer
    - python -m ingestion.realtime.run_collectors
    - PostgreSQL
    - Streamlit dashboard

    ### After compose integration:
    - Start Kafka only = docker compose up -d kafka
    - Start Kafka, consumer, and dashboard = docker compose up -d
    - Check running services = docker compose ps
    - View Kafka logs = docker compose logs -f kafka
    - Stop Kafka = docker compose stop kafka
    - Stop the Compose application = docker compose down
    - Run one collector session = docker compose run --rm collector 
    - View consumer logs in real time = docker compose logs -f consumer

    - run collector:
    - docker compose --profile manual up -d collector
    - stop collector:
    - docker compose stop collector
    - run producer:
    - python -m streaming.producer

    - When shutting down your entire platform, use:
    - docker compose --profile manual down

Airflow
====

-Start Airflow env on Ubuntu terminal:
wsl -d Ubuntu (Windows machine)
source ~/airflow-venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow standalone

Edit .conf if having trouble making airflow-pg connection

Dashboard url: http://localhost:8080/

to login into airflow dashboard:
un: admin
pw: retrieve with command below
cat ~/airflow/simple_auth_manager_passwords.json.generated

start Airflow from compose
docker compose --env-file .env.airflow -f compose.yaml -f compose.airflow.yaml up -d airflow-db airflow-api-server airflow-dag-processor airflow-scheduler


Streamlit dashboard
====
starting dashboard from project root terminal:
- docker run --rm -d --name mbta-dashboard -p 127.0.0.1:8501:8501 --env-file .env -e POSTGRES_HOST=host.docker.internal mbta-dashboard:dev
- paste "http://localhost:8501/" in your browser