python -m src.generate_data
python -m src.load_postgres
python -m src.batch_pipeline
python -m src.quality_checks
python -m src.query_gold
