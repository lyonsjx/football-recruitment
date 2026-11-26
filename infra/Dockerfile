FROM apache/spark:3.5.9-scala2.12-java17-python3-r-ubuntu

USER root

RUN python3 -m pip install --no-cache-dir \
    graphframes-py==0.12.2 \
    typing_extensions==4.16.0 \
    numpy==2.2.6

USER spark
