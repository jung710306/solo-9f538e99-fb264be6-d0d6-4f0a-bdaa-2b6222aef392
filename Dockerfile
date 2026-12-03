# PTPv2 双步透明时钟演练台
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先装依赖, 利用层缓存
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# 复制应用与演练/测试脚本
COPY app ./app
COPY scripts ./scripts
COPY tests ./tests

RUN mkdir -p /app/data

# 正向: 8000/tcp, 3190/udp 入站, 3301/3302/udp 两路观测口
# 反向: 3401/3411/3421/3431 (A路), 3402/3422/3432/3442 (B路) 共 8 个 UDP 端点
EXPOSE 8000/tcp 3190/udp 3301/udp 3302/udp \
       3401/udp 3411/udp 3421/udp 3431/udp \
       3402/udp 3422/udp 3432/udp 3442/udp

HEALTHCHECK --interval=5s --timeout=3s --start-period=8s --retries=10 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3).status==200 else 1)"

# 容器内默认用 uvicorn 启动 FastAPI; UDP 端口由应用内 asyncio 监听
CMD ["uvicorn", "app.api:app", "--host", "0.0.0.0", "--port", "8000"]
