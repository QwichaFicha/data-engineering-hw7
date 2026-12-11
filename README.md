# ДЗ7: потоковая обработка вакансий

Вариант 4: программисты C# и .NET.

Модель Qwen2.5-1.5B-Instruct-Q4_K_M работает отдельным HTTP-бэкендом llama.cpp. Kafka запущена одним контейнером. Ответы хранятся в том же SQLite-каталоге и RustFS, что таблицы ДЗ6.

## Запуск

Для подготовленного способа запуска нужны Windows, Python 3.12, Docker Desktop, работающий RustFS из ДЗ6 и видеокарта с Vulkan для выбранной конфигурации модели. Ключи RustFS указать в .env по образцу .env.example. Каталог по умолчанию читается из соседнего data-engineering-hw6/catalog/catalog.db.

    python -m venv .venv
    .venv\Scripts\python -m pip install -r requirements.txt
    docker compose up -d --wait
    docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic vacancies --partitions 1 --replication-factor 1
    docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic answers --partitions 1 --replication-factor 1
    powershell -ExecutionPolicy Bypass -File start-model.ps1
    .venv\Scripts\python src\prepare.py
    .venv\Scripts\python src\experiment.py
    .venv\Scripts\python src\run_experiment.py

Начинать полный опыт нужно с пустыми топиками и пустой hw7.answers. Программа сохраняет существующие результаты и отказывается перезаписывать заполненную таблицу. Повторная проверка готового результата:

    .venv\Scripts\python src\verify.py

## Файлы

- schemas/ - JSON-схемы вакансий и ответов.
- src/producer.py, decision_service.py, sink.py - три сервиса.
- src/model_client.py - запросы к модели и объединение ответов по частям.
- src/prepare.py - отбор 150 вакансий из Silver по правилам задания.
- src/experiment.py - сравнение целого текста и частей на 20 длинных вакансиях.
- src/run_experiment.py - запуск, замеры и принудительная остановка с восстановлением.
- data/selected-vacancies.json - сохранённая исходная выборка.
- results/answers.csv - выгрузка ответов из Iceberg.
- results/, evidence/ - результаты опыта и журналы.
- hw7_report.pdf - отчет.

В Git не добавляются .env, .venv/, models/, run/ и настройки IDE. Веса модели и бинарники скачиваются по закреплённым ссылкам. Ключи доступа исключены из репозитория.