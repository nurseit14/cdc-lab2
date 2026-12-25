FROM python:3.13-slim
WORKDIR /app
COPY node.py .
EXPOSE 8000
CMD ["python3", "-u", "node.py"]
