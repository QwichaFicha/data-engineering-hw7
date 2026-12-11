"""Publish each saved vacancy as a separate schema-validated Kafka message."""
from confluent_kafka import Producer
from common import BOOTSTRAP, VACANCIES, load_batch, validator, utcnow, encode, event, save

def main():
    producer=Producer({"bootstrap.servers":BOOTSTRAP,"enable.idempotence":True,"acks":"all",
                       "client.id":"hw7-producer"})
    schema=validator("vacancies")
    delivered=[]
    errors=[]
    def callback(error,message):
        if error:
            errors.append(str(error))
        else:
            delivered.append({"offset":message.offset(),"partition":message.partition()})
    for row in load_batch():
        payload={key:row[key] for key in ("vacancy_id","name","description")}
        payload["sent_at"]=utcnow()
        schema.validate(payload)
        producer.produce(VACANCIES,key=str(row["vacancy_id"]),value=encode(payload),on_delivery=callback)
        producer.poll(0)
    remaining=producer.flush(30)
    assert not remaining and not errors,errors
    save("evidence/producer.json",{"sent":len(delivered),"deliveries":delivered,"errors":errors})
    event("producer_complete",sent=len(delivered))

if __name__=="__main__":
    main()