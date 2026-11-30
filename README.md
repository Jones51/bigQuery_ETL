# Multi-target ETL: API to PostgreSQL, MongoDB and BigQuery

## Business problem
The same source often has to feed a relational database, a document store and a cloud warehouse. This study builds one Python pipeline for the three.

## Architecture
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/architecture-dark.png">
  <img alt="Architecture: a public REST API, Python extraction with retries and Pandas transformation, appended to PostgreSQL, MongoDB and BigQuery." src="img/architecture.png" width="100%">
</picture>

## Stack
Python · Pandas · SQLAlchemy · PyMongo · google-cloud-bigquery

## How to run
1. `pip install -r requirements.txt`
2. Copy `.env.example` to `.env` and fill it in.
3. Authenticate with Google Cloud: `gcloud auth application-default login`
4. Create the BigQuery dataset.
5. `python project/scripts/etl_project.py`

## Screenshots

<img width="1308" height="179" alt="image" src="https://github.com/user-attachments/assets/68bb4e06-7534-4264-b944-90d5ebd043f6" />

<img width="1428" height="903" alt="image" src="https://github.com/user-attachments/assets/f5a27e62-5535-4e8f-92f6-9caf105a925f" />

<img width="1493" height="863" alt="image" src="https://github.com/user-attachments/assets/28f82611-53f2-4421-a7bc-342964ccbf3a" />

<img width="1552" height="824" alt="image" src="https://github.com/user-attachments/assets/bce0116d-4c02-4c38-bd52-0dd07c0bf96d" />

<img width="1524" height="826" alt="image" src="https://github.com/user-attachments/assets/568b3bff-be8c-4c63-b72b-c854c3c3e25a" />

## Results
One run extracts from the API, normalizes the JSON and appends it to the three targets. The code includes retry with exponential backoff and memory control.

## Known limitations and next steps
- Loads only append, so repeated runs can duplicate records: add keys and upserts
- Add tests for the transformation
- Add CI with GitHub Actions
