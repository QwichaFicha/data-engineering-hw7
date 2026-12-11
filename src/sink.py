"""Read committed answers, append them to Iceberg, then commit Kafka offsets."""
import json
import time
import pyarrow as pa
from confluent_kafka import Consumer, TopicPartition
from common import BOOTSTRAP, ANSWERS, SINK_GROUP, TABLE, catalog, validator, event

def main():
    table=catalog().load_table(TABLE)
    existing=set(table.scan(selected_fields=("vacancy_id",)).to_arrow().column("vacancy_id").to_pylist()) if table.current_snapshot() else set()
    consumer=Consumer({"bootstrap.servers":BOOTSTRAP,"group.id":SINK_GROUP,
        "enable.auto.commit":False,"auto.offset.reset":"earliest","isolation.level":"read_committed",
        "client.id":"hw7-iceberg-sink"})
    consumer.subscribe([ANSWERS])
    check=validator("answers")
    schema=table.schema().as_arrow()
    pending=[]
    offsets={}
    batch_ids=set()
    last_committed={}
    last_flush=time.monotonic()
    def flush():
        nonlocal last_flush
        if not offsets:
            return
        if pending:
            table.append(pa.Table.from_pylist(pending,schema=schema))
            existing.update(r["vacancy_id"] for r in pending)
        consumer.commit(offsets=[TopicPartition(topic,partition,offset+1)
            for (topic,partition),offset in offsets.items()],asynchronous=False)
        last_committed.update({(t,p):o+1 for (t,p),o in offsets.items()})
        event("iceberg_committed",new_rows=len(pending),total_rows=len(existing),
              snapshot_id=table.current_snapshot().snapshot_id,
              kafka_next_offsets={f"{t}:{p}":o+1 for (t,p),o in offsets.items()})
        pending.clear()
        offsets.clear()
        batch_ids.clear()
        last_flush=time.monotonic()
    event("sink_started",group=SINK_GROUP,existing_rows=len(existing),table=TABLE)
    try:
        while True:
            message=consumer.poll(.25)
            if message is not None:
                if message.error():
                    raise RuntimeError(str(message.error()))
                answer=json.loads(message.value())
                check.validate(answer)
                vacancy_id=answer["vacancy_id"]
                # Existing IDs are loaded from Iceberg at startup. A replay after a crash between the
                # Iceberg commit and Kafka offset commit therefore cannot append a duplicate vacancy.
                if vacancy_id not in existing and vacancy_id not in batch_ids:
                    pending.append(answer)
                    batch_ids.add(vacancy_id)
                offsets[(message.topic(),message.partition())]=message.offset()
            if len(pending)>=5 or offsets and time.monotonic()-last_flush>=1:
                flush()
            if message is None and not pending and not offsets and consumer.assignment():
                # Kafka transaction markers advance the read position without yielding an answer.
                # Acknowledge that advancement only after every received answer is durable.
                positions=consumer.position(consumer.assignment())
                advanced=[p for p in positions if p.offset>=0 and
                          p.offset>last_committed.get((p.topic,p.partition),-1)]
                if advanced:
                    consumer.commit(offsets=advanced,asynchronous=False)
                    last_committed.update({(p.topic,p.partition):p.offset for p in advanced})
                    event("read_position_committed",next_offsets={
                        f"{p.topic}:{p.partition}":p.offset for p in advanced})
    finally:
        flush()
        consumer.close()

if __name__=="__main__":
    main()