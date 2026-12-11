"""Read Silver through Iceberg, strictly sort, deduplicate descriptions, take 150."""
import hashlib
import pyarrow as pa
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from common import ROOT, CATALOG_PATH, TABLE, catalog, save, event

def main():
    cat=catalog()
    table=cat.load_table("hw6.silver")
    rows=table.scan(selected_fields=("vacancy_id","name","description","published_at")).to_arrow().to_pylist()
    rows.sort(key=lambda r:(r["published_at"],r["vacancy_id"]), reverse=True)
    seen=set()
    unique=[]
    for row in rows:
        if row["description"] in seen:
            continue
        seen.add(row["description"])
        unique.append(row)
    batch=unique[:150]
    assert len(batch)==150 and all(isinstance(r["description"],str) for r in batch)
    save("data/selected-vacancies.json",batch)
    save("evidence/selection.json",{
        "source_table":"hw6.silver","source_snapshot":table.current_snapshot().snapshot_id,
        "catalog_path":str(CATALOG_PATH),"silver_rows":len(rows),"unique_descriptions":len(unique),
        "selected":len(batch),"order":"published_at DESC, vacancy_id DESC; then exact description dedup; then LIMIT 150",
        "first":{"vacancy_id":batch[0]["vacancy_id"],"published_at":batch[0]["published_at"]},
        "last":{"vacancy_id":batch[-1]["vacancy_id"],"published_at":batch[-1]["published_at"]},
        "batch_sha256":hashlib.sha256((ROOT/"data/selected-vacancies.json").read_bytes()).hexdigest()})
    try:
        cat.create_namespace("hw7")
    except NamespaceAlreadyExistsError:
        pass
    schema=pa.schema([pa.field("vacancy_id",pa.int64()),pa.field("grade",pa.string()),
                     pa.field("work_format",pa.string()),pa.field("model",pa.string()),
                     pa.field("answered_at",pa.string())])
    try:
        answers=cat.load_table(TABLE)
        assert answers.schema().as_arrow().names==schema.names
    except NoSuchTableError:
        answers=cat.create_table(TABLE,schema=schema,properties={"format-version":"2"})
    save("evidence/answers-schema.json",answers.schema().model_dump(mode="json",by_alias=True))
    event("prepared",silver_rows=len(rows),unique_descriptions=len(unique),selected=len(batch),
          min_chars=min(len(r["description"]) for r in batch),max_chars=max(len(r["description"]) for r in batch),
          table=TABLE,catalog_path=str(CATALOG_PATH))

if __name__=="__main__":
    main()