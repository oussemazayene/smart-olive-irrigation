Smart Olive Grove Irrigation: Streaming Pipeline + LLM Agents

Real-time monitoring of soil moisture in an olive grove with Kafka and Spark Structured Streaming, a semantic layer of business rules, and two LLM agents (LangChain + Qwen 2.5 running locally with Ollama) that explain the situation to the farmer and answer questions about past data.

Mini-project for the Big Data II course, ENISo (École Nationale d'Ingénieurs de Sousse), 2026. Authors: Oussema Zayene and Oussema Dimassi. The starter kit (Docker setup, simulator, tests) was provided by the course; the TODO parts, the extra tools and the bonus were implemented by us.

Architecture
soil-readings
plot-status
agent-reports
Simulator24 sensors, 6 plots
Kafka
Spark Structured Streaming10-min windows +watermark
Kafka
Parquet archivepartitioned by day
Monitoring agentrule + Qwen 2.5 3B
Kafka
Farmer
Q&A agentpandas tools + Qwen

Design principle: the rule decides, the LLM explains, the human acts. The state of each plot (ok, dry, wet, sensor_fault), the alert level and the recommended action come from a tested Python rule. The LLM only writes the explanation. The agent never opens a valve: the farmer decides.

Features
Streaming aggregation (Spark): 10-minute tumbling windows per plot with a 10-minute watermark: average and minimum moisture, number of readings, sent as JSON to Kafka (key = plot_id).
Semantic layer: each plot has its olive variety and normal moisture range (plots.json). A broken sensor (value ≤ 1 %) is detected before the dryness check, so a fault is never mistaken for a drought.
Monitoring agent: LangChain create_agent with tools (get_plot_info, get_rain_forecast) and a structured output (PlotReport, Pydantic). The LLM is called only when a plot changes state, to save compute.
Rain-aware advice (bonus): for a dry plot, if ≥ 5 mm of rain is expected in the next 24 h, the agent advises to wait instead of irrigating.
Q&A agent: the farmer asks questions about the past (Which plot was the driest on 2026-07-01?). Tools read the Parquet archive with pandas: daily_moisture, driest_plots, moisture_trend.
Robust to LLM errors: if the model answers in plain text instead of the structured format, the agent asks again, then falls back to a report built from the rule.
Tech stack

Python · Apache Kafka (KRaft) · Apache Spark 3.5 Structured Streaming · Parquet · pandas · LangChain 1.x · Ollama · Qwen 2.5 (3B) · Pydantic · Docker Compose

Run it

Requirements: Docker Desktop, about 8 GB of RAM and 15 GB of free disk.

bash
docker compose up -d --build
docker compose exec ollama ollama pull qwen2.5:3b

# Kafka topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic soil-readings --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic plot-status --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic agent-reports --partitions 1

# Tests (FAKE_LLM=1 checks our code without the real model)
docker compose exec -e FAKE_LLM=1 python python tests/test_scenarios.py

Then start, in three terminals and in this order:

bash
docker compose exec spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/work/stream_job.py
docker compose exec python python agent_monitor.py
docker compose exec python python simulator.py

After about one minute the agent reports the broken sensor S18 on plot P5; after about 1 min 30 it reports that plot P3 is dry and advises waiting for the 12 mm of rain forecast.

Q&A agent (after a few minutes of simulation):

bash
docker compose exec -it python python agent_qa.py
Results
Tests: 3/3 with the fake model. With Qwen 2.5 3B: 1/3 on the first try (wrong alert levels), 3/3 once the level and the action were moved to the rule.
Both simulated incidents are detected: sensor fault on P5 and drought on P3, with rain-aware advice.
Limitations observed
Out-of-order windows: Spark emits several windows per micro-batch in no particular order. Comparing each status with the last one received produced 5 contradictory reports for a single sensor fault. Fix: ignore windows older than the last one seen for each plot.
Broken sensor in the average: the 0.0 of S18 pulled the average of P5 from about 27 % to 20.6 %. Fix: exclude values ≤ 1 % from the average and count faulty sensors separately.
LLM hallucinations: the small model sometimes invents numbers in its explanation (wrong normal ranges, wrong times in a trend). Decisions stay correct because they come from the rule.
Project structure
docker-compose.yml        # Kafka, Spark, Ollama, Python containers
python/Dockerfile
work/
  simulator.py            # 24 soil sensors -> Kafka soil-readings
  stream_job.py           # Spark: windows + watermark -> plot-status, Parquet archive
  semantic.py             # plots.json + business rule classify()
  agent_monitor.py        # monitoring agent (LangChain + Qwen)
  agent_qa.py             # question-answering agent on the archive
  plots.json, forecast.json
  tests/                  # scenarios + fake LLM