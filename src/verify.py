"""Validate actual Kafka answers against Iceberg, then export the required five columns."""
import csv
import json
from collections import Counter
from confluent_kafka import Consumer, KafkaError, TopicPartition
from common import (ROOT, TABLE, BOOTSTRAP, ANSWERS, CATALOG_PATH, catalog, load_batch,
                    save, event, validator)

def main():
    cat=catalog()
    table=cat.load_table(TABLE)
    data=table.scan().to_arrow()
    rows=data.to_pylist()
    expected_ids={r["vacancy_id"] for r in load_batch()}
    observed_ids=[r["vacancy_id"] for r in rows]
    duplicates=[k for k,v in Counter(observed_ids).items() if v>1]
    missing=sorted(expected_ids-set(observed_ids))
    extra=sorted(set(observed_ids)-expected_ids)
    check=validator("answers")
    for row in rows:
        check.validate(row)
    schema=json.loads((ROOT/"schemas/answers.json").read_text(encoding="utf-8"))
    columns=list(schema["properties"])
    assert data.column_names==columns
    assert len(rows)==150 and not (missing or extra or duplicates)
    # A new reader starts at offset zero but does not commit anything or join the service groups.
    reader=Consumer({"bootstrap.servers":BOOTSTRAP,"group.id":"hw7-verification",
        "enable.auto.commit":False,"isolation.level":"read_committed","enable.partition.eof":True})
    reader.assign([TopicPartition(ANSWERS,0,0)])
    messages=[]
    try:
        while True:
            message=reader.poll(10)
            if message is None:
                raise TimeoutError("Timed out reading the complete answers topic")
            if message.error():
                if message.error().code()==KafkaError._PARTITION_EOF:
                    break
                raise RuntimeError(str(message.error()))
            messages.append(json.loads(message.value()))
    finally:
        reader.close()
    assert len(messages)==150 and len({r["vacancy_id"] for r in messages})==150
    assert {r["vacancy_id"]:r for r in messages}=={r["vacancy_id"]:r for r in rows}
    rows.sort(key=lambda r:r["vacancy_id"],reverse=True)
    with (ROOT/"results/answers.csv").open("w",encoding="utf-8",newline="") as stream:
        writer=csv.DictWriter(stream,fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    summary={"expected":150,"iceberg_rows":len(rows),"unique_ids":len(set(observed_ids)),
        "missing":missing,"extra":extra,"duplicates":duplicates,
        "kafka_visible_answers":len(messages),"kafka_matches_iceberg":True,
        "export_columns":columns,"catalog_path":str(CATALOG_PATH),"table":TABLE,
        "snapshot_id":table.current_snapshot().snapshot_id,
        "shared_catalog_tables":[list(t) for ns in ("hw6","hw7") for t in cat.list_tables(ns)],
        "source_silver_snapshot":cat.load_table("hw6.silver").current_snapshot().snapshot_id,
        "grade_counts":dict(Counter(r["grade"] for r in rows)),
        "work_format_counts":dict(Counter(r["work_format"] for r in rows))}
    save("evidence/integrity.json",summary)
    save("evidence/answers-metadata.json",table.metadata.model_dump(mode="json",by_alias=True))
    save("evidence/answers-history.json",table.inspect.history().to_pylist())
    event("verified",**summary)
    return summary

if __name__=="__main__":
    main()