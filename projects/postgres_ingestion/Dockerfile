FROM python:latest

WORKDIR /app
COPY . /app

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

RUN python3 -m pip install -r requirements.txt
