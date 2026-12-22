FROM python:3.12-slim

LABEL maintainer="Davide"
LABEL description="Ceph Analyzer — offline diagnostic framework for Ceph clusters"

WORKDIR /app

# Only the offline analyzer. collect.sh is left out on purpose: it needs ceph,
# cephadm or kubectl (and scp), which this image does not have. Run it on a
# cluster host and mount the snapshot here.
COPY core/ core/
COPY modules/ modules/
COPY analyze.py history_analyze.py ./

# No dependencies to install — pure stdlib

# The snapshot must be readable by this user, or run with
# --user "$(id -u):$(id -g)".
RUN useradd --system --uid 10001 --no-create-home analyzer \
    && mkdir -p data/latest_run data/history \
    && chown -R analyzer data
USER analyzer

# Default: run the analyzer on /data (mount your snapshot here)
ENTRYPOINT ["python3", "analyze.py"]
CMD ["--data-dir", "/data"]
