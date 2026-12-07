FROM python:3.12-slim
WORKDIR /app
COPY server.py ./server.py
COPY intel.py ./intel.py
COPY scheduler.py ./scheduler.py
ENV HOST=0.0.0.0
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
CMD ["python", "-u", "server.py"]
