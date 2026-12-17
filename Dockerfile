FROM python:3.12-slim

LABEL maintainer="Davide"
LABEL description="Ceph Analyzer — offline diagnostic framework for Ceph clusters"

WORKDIR /app

# Copy application code
COPY core/ core/
COPY modules/ modules/
COPY analyze.py history_analyze.py collect.sh ./

# Create data directories
RUN mkdir -p data/latest_run data/history data/sample \
    && chmod +x collect.sh

# No dependencies to install — pure stdlib

# Default: run the analyzer on /data (mount your snapshot here)
ENTRYPOINT ["python3", "analyze.py"]
CMD ["--data-dir", "/data"]
