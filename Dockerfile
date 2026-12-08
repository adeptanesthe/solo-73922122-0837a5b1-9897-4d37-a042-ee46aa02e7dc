FROM python:3.12-slim-bookworm

# strace：容器内对照 FIFO 空读（compose 以 SYS_PTRACE + seccomp=unconfined 运行）
# curl：演练脚本/健康检查辅助
RUN apt-get update \
    && apt-get install -y --no-install-recommends strace curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 先装依赖以利用层缓存
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /app/requirements.txt

# 应用、样例工具、演练脚本与测试
COPY app /app/app
COPY tool /app/tool
COPY scripts /app/scripts
COPY tests /app/tests

RUN mkdir -p /data /artifacts \
    && chmod 0777 /data /artifacts

ENV FIFO_PATH=/data/inspect.fifo \
    ARTIFACT_DIR=/artifacts \
    APP_MODE=busy \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

EXPOSE 8000

HEALTHCHECK --interval=2s --timeout=3s --start-period=5s --retries=30 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"

# PID 1 即 uvicorn，便于 `strace -p 1 -f` 附着
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
