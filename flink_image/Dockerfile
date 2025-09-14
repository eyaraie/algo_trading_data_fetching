FROM flink:1.19

# Install full JDK (with headers), Python, and build tools.
# Then create EXACT path pemja expects and install PyFlink in the SAME layer.
RUN apt-get update && apt-get install -y --no-install-recommends \
      openjdk-17-jdk python3 python3-pip build-essential ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && mkdir -p /opt/java \
  # Hard-link JAVA_HOME for Ubuntu ARM64 (adjust if your base differs)
  && ln -sf /usr/lib/jvm/java-17-openjdk-arm64 /opt/java/openjdk \
  # Sanity check: ensure headers exist where pemja will look
  && test -f /usr/lib/jvm/java-17-openjdk-arm64/include/jni.h \
  && ls -la /opt/java/openjdk/include \
  # Install PyFlink (brings in pemja, apache-flink-libraries, etc.)
  && pip3 install --no-cache-dir "apache-flink==1.19.0"

# Set env so Flink/PyFlink know which Python/JDK to use
ENV JAVA_HOME=/opt/java/openjdk
ENV PYFLINK_CLIENT_EXECUTABLE=python3
ENV PYFLINK_PYTHON=python3
