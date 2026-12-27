FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY jobforge ./jobforge
RUN pip install ".[dashboard]" \
    && useradd --create-home --uid 10001 app

USER app
EXPOSE 8107

CMD ["uvicorn", "jobforge.dashboard.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8107"]
