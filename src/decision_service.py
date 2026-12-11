"""Kafka input -> separate model backend -> Kafka output, with transactional offset commits."""
import json
import time
from confluent_kafka import Consumer, Producer, TopicPartition
from common import (BOOTSTRAP, VACANCIES, ANSWERS, DECISION_GROUP, MODEL_NAME,
                    ROOT, validator, utcnow, encode, event)
from model_client import decide

def main():
    policy=json.loads((ROOT/"evidence/text-experiment.json").read_text(encoding="utf-8"))
    consumer=Consumer({"bootstrap.servers":BOOTSTRAP,"group.id":DECISION_GROUP,
        "enable.auto.commit":False,"auto.offset.reset":"earliest",
        "max.poll.interval.ms":600000,"client.id":"hw7-decision"})
    producer=Producer({"bootstrap.servers":BOOTSTRAP,"transactional.id":"hw7-decision-transaction",
        "enable.idempotence":True,"acks":"all","transaction.timeout.ms":30000})
    producer.init_transactions(60)
    consumer.subscribe([VACANCIES])
    input_schema,output_schema=validator("vacancies"),validator("answers")
    event("decision_started",group=DECISION_GROUP,use_chunks=policy["use_chunks"])
    try:
        while True:
            message=consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            vacancy=json.loads(message.value())
            input_schema.validate(vacancy)
            event("inference_started",vacancy_id=vacancy["vacancy_id"],input_offset=message.offset())
            result=decide(vacancy,use_chunks=policy["use_chunks"])
            answer={"vacancy_id":vacancy["vacancy_id"],"grade":result["grade"],
                    "work_format":result["work_format"],"model":MODEL_NAME,"answered_at":utcnow()}
            output_schema.validate(answer)
            # Publishing the answer and advancing the input group offset happen in one Kafka transaction.
            # A crash leaves neither a visible answer nor a committed input offset for the in-flight record.
            producer.begin_transaction()
            producer.produce(ANSWERS,key=str(answer["vacancy_id"]),value=encode(answer))
            producer.send_offsets_to_transaction(
                [TopicPartition(message.topic(),message.partition(),message.offset()+1)],
                consumer.consumer_group_metadata(),30)
            producer.commit_transaction(30)
            event("decision_committed",vacancy_id=vacancy["vacancy_id"],input_offset=message.offset(),
                  next_offset=message.offset()+1,grade=answer["grade"],work_format=answer["work_format"],
                  inference_seconds=round(result["inference_seconds"],4))
    finally:
        consumer.close()

if __name__=="__main__":
    main()