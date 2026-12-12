FROM python:3.11-slim

ARG VCS_REF
LABEL org.opencontainers.image.source="https://github.com/lward27/scraper_manager" \
      org.opencontainers.image.revision="${VCS_REF}"

WORKDIR /app

# Install dependencies first for better layer caching
COPY requirements-runtime.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements-runtime.lock

# Copy source and install package
COPY src/setup.py .
COPY src/scraper_manager ./scraper_manager
RUN pip install --no-cache-dir --no-deps .

# Non-root user for security
RUN useradd --create-home --shell /bin/bash app
USER app

# Health check port
EXPOSE 8080

ENTRYPOINT ["python", "-m", "scraper_manager"]
