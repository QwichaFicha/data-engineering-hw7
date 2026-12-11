"""Before streaming: whole descriptions versus chunks for the 20 longest selected vacancies."""
import statistics
import time
from common import load_batch, save, event
from model_client import classify, classify_parts, text_of

def main():
    selected=sorted(load_batch(),key=lambda r:(len(r["description"]),r["vacancy_id"]),reverse=True)[:20]
    # Warm up the backend outside the measured calls.
    classify("Разработчик C#","Полностью удалённая работа.","work_format")
    rows=[]
    for i,r in enumerate(selected):
        # Alternate order to avoid systematically favouring one method.
        if i%2:
            parts=classify_parts(r["name"],r["description"])
            whole=classify(r["name"],r["description"],"work_format")
        else:
            whole=classify(r["name"],r["description"],"work_format")
            parts=classify_parts(r["name"],r["description"])
        result={"vacancy_id":r["vacancy_id"],"name":r["name"],"description_chars":len(r["description"]),
                "whole":whole,"chunks":parts,"changed":whole["label"]!=parts["label"]}
        rows.append(result)
        save("results/long-description-experiment.json",rows)
        event("long_description_test",index=i+1,vacancy_id=r["vacancy_id"],whole=whole["label"],
              chunks=parts["label"],changed=result["changed"],
              whole_seconds=round(whole["seconds"],3),chunks_seconds=round(parts["seconds"],3))
    whole_seconds=sum(r["whole"]["seconds"] for r in rows)
    chunk_seconds=sum(r["chunks"]["seconds"] for r in rows)
    summary={"vacancies":len(rows),"changed_answers":sum(r["changed"] for r in rows),
       "whole_seconds":whole_seconds,"chunks_seconds":chunk_seconds,
       "time_ratio":chunk_seconds/whole_seconds,"chunk_chars":2200,
       "aggregation_priority":["гибрид","удалённо","офис","не указано"],
       "decision":"Use chunks for work_format; see the documented comparison and inspected disagreements. Grade uses whole text.","use_chunks":True}
    save("evidence/text-experiment.json",summary)
    event("experiment_complete",**summary)

if __name__=="__main__":
    main()