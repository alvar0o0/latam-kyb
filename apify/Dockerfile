# Build context = repository root (see .actor/actor.json "dockerContextDir": "../..").
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONPATH=/usr/src/app/src
WORKDIR /usr/src/app

# Runtime deps come from pyproject.toml (single source of truth) + the Apify SDK (actor only).
COPY pyproject.toml ./
RUN python -c "import tomllib; print('\n'.join(tomllib.load(open('pyproject.toml','rb'))['project']['dependencies']))" > /tmp/req.txt \
 && pip install -r /tmp/req.txt "apify>=4,<5"  # apify<3 + crawlee 0.6 fail to import with pydantic 2.14 (verified)

COPY src ./src
COPY schemas ./schemas
COPY apify ./apify
# Bake a fresh, real --sample snapshot of the 4 official registries (~35 s, ~95 MB network) and self-check it.
# Rebuild the actor (e.g. weekly Apify schedule) to refresh; provenance/data_as_of travels with each record.
RUN python -m kyb.cli ingest --sample && rm -rf data/raw && python -m kyb.cli doctor

CMD ["python", "apify/main.py"]
