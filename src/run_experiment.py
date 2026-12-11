"""Run the actual pipeline, kill Decision at midstream, wait two minutes, restart and verify."""
import csv
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from confluent_kafka import Consumer, TopicPartition
from common import (ROOT, BOOTSTRAP, VACANCIES, DECISION_GROUP, TABLE, catalog,
                    load_batch, save, event, utcnow)

def events(path):
    if not path.exists():
        return []
    result=[]
    for line in path.read_text(encoding="utf-8",errors="replace").splitlines():
        if line.startswith("{"):
            try:
                result.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return result

def main():
    count=len(load_batch())
    policy=json.loads((ROOT/"evidence/text-experiment.json").read_text(encoding="utf-8"))
    assert policy["vacancies"]==20 and policy["decision"]!="pending_review"
    table=catalog().load_table(TABLE)
    if table.current_snapshot() is not None and table.scan().to_arrow().num_rows:
        raise RuntimeError("The output table is not empty. Existing run evidence must be preserved.")
    env=os.environ.copy()
    env["PYTHONIOENCODING"]="utf-8"
    env["PYTHONUNBUFFERED"]="1"
    handles=[]
    def launch(module,label):
        log=(ROOT/f"evidence/{label}.log").open("w",encoding="utf-8")
        handles.append(log)
        return subprocess.Popen([sys.executable,str(ROOT/f"src/{module}.py")],
            cwd=ROOT,stdout=log,stderr=subprocess.STDOUT,env=env,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
    def cli_group(label):
        completed=subprocess.run(["docker","compose","exec","-T","kafka",
            "kafka-consumer-groups","--bootstrap-server","kafka:29092","--describe",
            "--group",DECISION_GROUP],cwd=ROOT,capture_output=True,text=True,
            encoding="utf-8",errors="replace")
        (ROOT/f"evidence/{label}.txt").write_text(completed.stdout+completed.stderr,encoding="utf-8")
        assert completed.returncode==0
    probe=Consumer({"bootstrap.servers":BOOTSTRAP,"group.id":DECISION_GROUP,
                    "enable.auto.commit":False,"client.id":"hw7-offset-monitor"})
    def offsets():
        high=probe.get_watermark_offsets(TopicPartition(VACANCIES,0),timeout=10)[1]
        committed=probe.committed([TopicPartition(VACANCIES,0)],timeout=10)[0].offset
        return max(0,committed),high
    sink=decision=None
    try:
        sink=launch("sink","10-sink")
        decision=launch("decision_service","09-decision-before-stop")
        current_log=ROOT/"evidence/09-decision-before-stop.log"
        started=time.monotonic()
        save("evidence/run-state.json",{"phase":"starting","started_utc":utcnow()})
        producer=subprocess.run([sys.executable,str(ROOT/"src/producer.py")],cwd=ROOT,
                                capture_output=True,env=env)
        (ROOT/"evidence/08-producer.log").write_bytes(producer.stdout+producer.stderr)
        if producer.returncode:
            raise RuntimeError("Producer failed")
        event("stream_started",sent=count,decision_pid=decision.pid,sink_pid=sink.pid)
        samples=[]
        last_sample=started
        previous_rows=0
        force_sample=True
        stopped=False
        restarted=False
        stop_time=None
        restart_time=None
        stop_offset=None
        pause_seconds=120
        while time.monotonic()-started<2400:
            now=time.monotonic()
            if sink.poll() is not None:
                raise RuntimeError("Sink exited; inspect evidence/10-sink.log")
            if decision.poll() is not None and not (stopped and not restarted):
                raise RuntimeError("Decision exited unexpectedly; inspect its log")
            committed=[r for r in events(current_log) if r.get("event")=="decision_committed"]
            if not stopped and committed and committed[-1]["next_offset"]>=75:
                # Forced termination can happen during the next in-flight model request.
                decision.kill()
                decision.wait(timeout=15)
                stopped=True
                stop_time=time.monotonic()
                stop_offset,high=offsets()
                cli_group("11-lag-after-kill")
                state={"phase":"stopped","stopped_utc":utcnow(),"committed_next_offset":stop_offset,
                       "log_end_offset":high,"lag":high-stop_offset,"decision_returncode":decision.returncode,
                       "planned_pause_seconds":pause_seconds}
                save("evidence/restart.json",state)
                save("evidence/run-state.json",state)
                event("decision_killed",**state)
            if stopped and not restarted and time.monotonic()-stop_time>=pause_seconds:
                frozen_offset,high=offsets()
                assert frozen_offset==stop_offset
                cli_group("12-lag-before-restart")
                decision=launch("decision_service","13-decision-after-restart")
                current_log=ROOT/"evidence/13-decision-after-restart.log"
                restarted=True
                restart_time=time.monotonic()
                event("decision_restarted",committed_next_offset=frozen_offset,pause_seconds=restart_time-stop_time,pid=decision.pid)
                state=json.loads((ROOT/"evidence/restart.json").read_text(encoding="utf-8"))
                state.update({"restarted_utc":utcnow(),"offset_during_pause":frozen_offset,
                              "actual_pause_seconds":restart_time-stop_time})
                save("evidence/restart.json",state)
                save("evidence/run-state.json",{**state,"phase":"resumed"})
            if force_sample or now-last_sample>=5:
                force_sample=False
                next_offset,high=offsets()
                table.refresh()
                rows=int(table.current_snapshot().summary["total-records"]) if table.current_snapshot() else 0
                phase="paused" if stopped and not restarted else "resumed" if restarted else "running"
                sample={"at":utcnow(),"elapsed_seconds":round(now-started,3),"phase":phase,
                    "vacancies_log_end_offset":high,"decision_committed_next_offset":next_offset,
                    "kafka_lag":high-next_offset,"iceberg_rows":rows,"end_to_end_backlog":count-rows,
                    "vacancies_per_minute":round((rows-previous_rows)*60/(now-last_sample),3)}
                samples.append(sample)
                save("evidence/metrics.json",samples)
                previous_rows=rows
                last_sample=now
                event("metrics",**sample)
                if restarted and rows==count and next_offset==high==count:
                    finished=time.monotonic()
                    break
            time.sleep(.1)
        else:
            raise TimeoutError("Pipeline did not finish in 40 minutes")
        first_after=next(r for r in events(current_log) if r.get("event")=="decision_committed")
        assert first_after["input_offset"]==stop_offset
        state=json.loads((ROOT/"evidence/restart.json").read_text(encoding="utf-8"))
        state.update({"phase":"complete","first_offset_after_restart":first_after["input_offset"],"resumed_from_saved_offset":True,
                      "finished_utc":utcnow(),"final_next_offset":count})
        save("evidence/restart.json",state)
        cli_group("14-lag-final")
        elapsed=finished-started
        actual_pause=restart_time-stop_time
        active=elapsed-actual_pause
        summary={"sent":count,"elapsed_seconds_including_pause":elapsed,
                 "pause_seconds":actual_pause,"active_seconds":active,
                 "average_vacancies_per_minute_including_pause":count*60/elapsed,
                 "average_vacancies_per_minute_excluding_pause":count*60/active,
                 "maximum_kafka_lag":max(s["kafka_lag"] for s in samples),
                 "final_kafka_lag":samples[-1]["kafka_lag"],"final_iceberg_rows":count,
                 "samples":len(samples)}
        save("evidence/performance.json",summary)
        with (ROOT/"results/metrics.csv").open("w",encoding="utf-8",newline="") as stream:
            writer=csv.DictWriter(stream,fieldnames=list(samples[0]))
            writer.writeheader()
            writer.writerows(samples)
        from verify import main as verify
        verify()
        save("evidence/run-state.json",{"phase":"complete",**summary})
        event("pipeline_complete",**summary)
    finally:
        for process in (decision,sink):
            if process is not None and process.poll() is None:
                process.kill()
                process.wait(timeout=15)
        probe.close()
        for handle in handles:
            handle.close()

if __name__=="__main__":
    main()