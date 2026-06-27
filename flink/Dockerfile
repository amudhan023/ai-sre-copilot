FROM flink:1.19-scala_2.12

# Install Python 3 and pip
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 \
    python3-pip \
    python3-dev \
    build-essential \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf /usr/bin/python3 /usr/bin/python

# Install PyFlink dependencies
COPY requirements.txt /tmp/flink-requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/flink-requirements.txt

# Copy Flink job scripts
COPY jobs/ /opt/flink/jobs/

# Set Python path so Flink can find modules
ENV PYTHONPATH=/opt/flink/jobs:${PYTHONPATH}

WORKDIR /opt/flink
