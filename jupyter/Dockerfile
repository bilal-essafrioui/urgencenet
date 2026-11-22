FROM apache/spark:3.5.3-python3

USER root

RUN pip install --no-cache-dir jupyterlab==4.2.5 matplotlib pandas

ENV PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip"
ENV PYSPARK_PYTHON=python3

WORKDIR /workspace