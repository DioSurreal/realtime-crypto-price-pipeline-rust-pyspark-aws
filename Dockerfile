# Dockerfile for pyspark-notebook with project dependencies preinstalled
FROM jupyter/pyspark-notebook:latest

USER root

# Install data/ML libraries so host machine does not need local pip installs.
RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    great_expectations==0.18.21 \
    python-dotenv \
    pyathena \
    boto3 \
    pandas \
    numpy \
    scikit-learn \
    pyarrow 
USER jovyan
