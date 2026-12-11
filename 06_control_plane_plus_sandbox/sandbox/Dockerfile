# Hardened ephemeral execution sandbox image for Pattern 06 (Data Plane)
FROM python:3.12-slim

# Create unprivileged non-root sandbox user (UID/GID 1000) and workspace
RUN groupadd -g 1000 sandbox \
    && useradd -u 1000 -g 1000 -m -s /bin/sh sandbox \
    && mkdir -p /opt/sandbox /workspace \
    && chown -R sandbox:sandbox /workspace

# Install the immutable zero-dependency JSON-RPC tool agent on the read-only rootfs
COPY rpc_agent.py /opt/sandbox/rpc_agent.py
RUN chmod 555 /opt/sandbox/rpc_agent.py

USER 1000:1000
WORKDIR /workspace

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    TMPDIR=/tmp \
    SANDBOX_WORKSPACE=/workspace

# Container stays idle while Control Plane sends typed RPCs via `docker exec -i`
CMD ["sleep", "infinity"]
