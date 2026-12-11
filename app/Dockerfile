# Built from the project root so the lab page (index.html) can be copied in.
FROM python:3.12-slim
WORKDIR /app
COPY app/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/main.py .
COPY worker/skin.py .
COPY index.html static/index.html
COPY defaults.json static/defaults.json
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
