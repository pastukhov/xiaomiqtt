FROM python:3.12-slim

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates ffmpeg \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml LICENSE NOTICE ./
COPY src/ src/
RUN pip install --no-cache-dir .

ENTRYPOINT ["xiaomiqtt"]
CMD ["-c", "/config/config.toml", "mqtt"]
