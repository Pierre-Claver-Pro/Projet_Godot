FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py .
EXPOSE 8000
# 0.0.0.0 : indispensable pour que Godot (sur ta machine) puisse se connecter au conteneur
CMD ["python", "-m", "uvicorn", "engine:app", "--host", "0.0.0.0", "--port", "8000"]
