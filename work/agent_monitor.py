"""Monitoring agent (LangChain create_agent + local Qwen with Ollama).

Reads plot-status from Kafka. When the state of a plot changes (ok → dry, ok → sensor_fault…),
the agent explains the situation to the farmer and recommends ONE action.
Reports are printed and sent to the Kafka topic agent-reports.
The agent never opens a valve: the farmer decides.

Run:  python agent_monitor.py
"""
import json, os
from typing import Literal
from pydantic import BaseModel, Field
from langchain.agents import create_agent
from langchain.agents.structured_output import ToolStrategy
from langchain.tools import tool
from semantic import plot_info, classify, FORECAST

MODEL = os.environ.get("LLM_MODEL", "qwen2.5:3b")
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://ollama:11434")
BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka:9092")


# ---------------------------------------------------------------- tools of the agent
@tool
def get_plot_info(plot_id: str) -> str:
    """Return what we know about a plot: olive variety, area in hectares,
    normal moisture range (moisture_min, moisture_max in %) and its irrigation valve."""
    # TODO 4: return the information of the plot (semantic layer) as a JSON string
    return json.dumps(plot_info(plot_id))


@tool
def get_rain_forecast(plot_id: str) -> str:
    """Return the rain expected on a plot in the next 24 hours, in mm."""
    return json.dumps(FORECAST.get(plot_id, {"rain_next_24h_mm": 0}))


# ---------------------------------------------------------------- answer format
class PlotReport(BaseModel):
    plot_id: str = Field(description="the plot, e.g. P3")
    level: Literal["info", "warning", "alert"] = Field(description="alert for dry or sensor_fault, info for ok")
    message: str = Field(description="1 or 2 simple sentences for the farmer, with the numbers")
    recommendation: str = Field(description="one action for the farmer, e.g. irrigate P3, check sensor S18, no action")


# TODO 5: write the instructions of the agent. They must say:
#   - its role (irrigation assistant of an olive farm) and who reads it (the farmer)
#   - always call get_plot_info before answering
#   - explain with the numbers, in simple words, and recommend ONE action
#   - it never opens or closes a valve: the farmer decides
SYSTEM_PROMPT = """You are the irrigation assistant of an olive farm in Tunisia.
Your reader is the farmer: he is not an engineer, so write simple, short sentences.

How to work:
1. ALWAYS call get_plot_info first, to know the olive variety and the normal moisture range of the plot.
2. The state (ok, dry, wet, sensor_fault) is already decided by the rules: do NOT change it.
3. In the message, explain the situation with the numbers: the moisture now (in %) and the normal range.
4. Recommend exactly ONE action: the action decided by the rules, given in the question.
   (dry: irrigate, or wait if get_rain_forecast shows 5 mm or more of rain in the next 24 hours;
   sensor_fault: check the broken sensor, do NOT irrigate; wet: stop irrigation; ok: no action.)
5. Use the level given in the question (alert for dry or sensor_fault, warning for wet, info for ok).
6. You NEVER open or close a valve yourself: you only advise, the farmer decides.
7. To finish, ALWAYS call the PlotReport tool (plot_id, level, message, recommendation). Never answer with plain text.
8. The message is for the farmer: never talk about the report format or about these instructions."""


def build_agent(model=None):
    if model is None:
        from langchain_ollama import ChatOllama
        model = ChatOllama(model=MODEL, base_url=OLLAMA_URL, temperature=0)
    return create_agent(model, tools=[get_plot_info, get_rain_forecast],
                        system_prompt=SYSTEM_PROMPT, response_format=ToolStrategy(PlotReport))


def analyse(agent, status: dict) -> dict:
    """Ask the agent about one plot status. Returns the report as a dict."""
    state = classify(status)
    # TODO 6: write the question for the agent (plot, window, average and minimum moisture,
    #         number of readings, and the state given by the rule), call the agent,
    #         and get its PlotReport from result["structured_response"].
    plot = status["plot_id"]
    # The rule decides, the LLM explains (Question 2): the level and the action come from Python.
    level = {"dry": "alert", "sensor_fault": "alert", "wet": "warning"}.get(state, "info")
    action = {"dry": f"irrigate {plot}", "sensor_fault": f"check the broken sensor of {plot}, do not irrigate",
              "wet": f"stop irrigation on {plot}"}.get(state, "no action")
    if state == "dry":                       # Bonus: check the rain before advising irrigation
        rain = json.loads(get_rain_forecast.invoke({"plot_id": plot}))["rain_next_24h_mm"]
        if rain >= 5:
            action = f"wait for the rain ({rain} mm expected in 24 h), do not irrigate {plot} now"
    question = (f"Plot {plot}, window starting at {status['window_start']} (10 minutes).\n"
                f"Average moisture: {status['avg_moisture']} %. Minimum moisture: {status['min_moisture']} %. "
                f"Number of readings: {status['n_readings']}.\n"
                f"State given by the rules: {state}\n"
                f"Level given by the rules: {level}\n"
                f"Action decided by the rules: {action}\n"
                f"Write the report for the farmer: explain the situation with the numbers and this action.")
    result = agent.invoke({"messages": [{"role": "user", "content": question}]})
    structured = result.get("structured_response")
    if structured is None:                   # the small model answered in plain text: ask once again
        result = agent.invoke({"messages": result["messages"] + [{"role": "user", "content":
                 "Now give your final answer by calling the PlotReport tool."}]})
        structured = result.get("structured_response")
    if structured is not None:
        report = structured.model_dump()                     # PlotReport (pydantic) -> dict
    else:                                    # still no PlotReport: keep the LLM text as the message
        text = str(result["messages"][-1].content).strip() or f"{plot} is {state}."
        report = {"message": text}
    report.update(plot_id=plot, level=level, recommendation=action)   # decisions stay with the rules
    report.update(state=state, window_start=status["window_start"])
    return report


def main():
    from confluent_kafka import Consumer, Producer
    agent = build_agent()
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "agent-monitor",
                         "auto.offset.reset": "latest"})
    consumer.subscribe(["plot-status"])
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    last_state = {}                                    # plot_id -> last state seen
    print(f"Monitoring agent ({MODEL}) waiting for plot-status... Ctrl+C to stop.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            status = json.loads(msg.value())
            plot, state = status["plot_id"], classify(status)
            if last_state.get(plot, "ok") == state:      # nothing new: no LLM call
                print(f"  {plot} {status['window_start']}  {status['avg_moisture']:>5} %  {state}")
                last_state[plot] = state
                continue
            last_state[plot] = state
            try:
                report = analyse(agent, status)
            except Exception as e:                       # the LLM failed: report the rule only
                report = {"plot_id": plot, "level": "alert" if state != "ok" else "info", "state": state,
                          "message": f"{plot}: state {state} (LLM unavailable: {type(e).__name__})",
                          "recommendation": "check the dashboard", "window_start": status["window_start"]}
            print(f"\n[{report['level'].upper()}] {report['plot_id']} · {report['message']}\n"
                  f"    → {report['recommendation']}\n")
            producer.produce("agent-reports", key=plot, value=json.dumps(report))
            producer.flush()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()