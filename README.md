# scooter-pipeline

Pipeline data perjalanan scooter: baca CSV → normalisasi → ringkasan JSON.

## Struktur

```
scooter-pipeline/
├── data/trips.csv                  # data contoh
├── src/scooter_pipeline/
│   ├── __main__.py                 # CLI
│   └── pipeline.py                 # extract → transform → load
├── tests/test_pipeline.py
└── pyproject.toml
```

## Jalanin

```bash
cd ~/scooter-pipeline
PYTHONPATH=src python3 -m scooter_pipeline              # pakai data/trips.csv
PYTHONPATH=src python3 -m scooter_pipeline data/trips.csv output/summary.json
```

Output: `output/summary.json` berisi total trip, total jarak/durasi, dan agregat per scooter.

## Test

```bash
cd ~/scooter-pipeline
python3 -m unittest discover -s tests -v
```

## Format input

CSV dengan kolom wajib: `trip_id, scooter_id, start_time, duration_min, distance_km`.
