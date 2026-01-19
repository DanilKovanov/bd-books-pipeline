FROM apache/spark:3.5.1-python3

USER root



ENV HOME=/tmp \
    XDG_CACHE_HOME=/warehouse/.cache


RUN python3 -m pip install --no-cache-dir \
  pandas pyarrow matplotlib
# Back to non-root user (as base image expects)
USER spark
