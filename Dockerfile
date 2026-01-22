FROM apache/spark:3.5.0

WORKDIR /app

COPY main.py .
COPY data ./data

CMD ["/opt/spark/bin/spark-submit", "--master", "local[*]", "main.py"]
