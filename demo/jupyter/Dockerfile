FROM python:3.12.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 HOME=/home/demo MPLCONFIGDIR=/home/demo/.config/matplotlib
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    groupadd --gid 1000 demo && useradd --uid 1000 --gid 1000 --create-home demo && \
    mkdir -p /notebooks && chown 1000:1000 /notebooks
WORKDIR /notebooks
COPY --chown=1000:1000 web-store.ipynb .
USER demo:demo
# Local demo only: the port is bound to loopback by Compose, like Zeppelin and Grafana.
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--IdentityProvider.token=", "--ServerApp.disable_check_xsrf=True"]
