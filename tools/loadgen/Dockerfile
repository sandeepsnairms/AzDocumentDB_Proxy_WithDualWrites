FROM python:3.12-slim

WORKDIR /app

# Only pymongo + dnspython. No numpy — quantiles come from stdlib.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY loadgen.py .

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Run as non-root for defense in depth.
RUN useradd -r -u 1001 loadgen && chown -R loadgen /app
USER loadgen

ENTRYPOINT ["python","loadgen.py"]
