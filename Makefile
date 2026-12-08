.PHONY: help install test unit host demo compose-up compose-down logs analyze clean

PY ?= python3
VENV ?= /tmp/inspect-drill-venv
PORT ?= 8000

help:
	@echo "make install    用 uv 在 $(VENV) 创建环境并安装依赖"
	@echo "make test       运行标准库单元测试（无需 fastapi）"
	@echo "make unit       同 test"
	@echo "make host       宿主机原生演练（自动建环境、起服务、跑 selfcheck）"
	@echo "make strace-host 宿主机演练 + 全程 strace 分段对照 (STRACE=1)"
	@echo "make compose-up  docker compose 构建并后台启动"
	@echo "make demo       一键 Compose 全流程演示（含自测与 strace 窗口）"
	@echo "make down       停止 Compose 栈并删除卷"

install:
	uv venv $(VENV)
	uv pip install --python $(VENV)/bin/python -r requirements.txt

test:
	$(PY) -m unittest discover -s tests -v

unit: test

host:
	bash scripts/demo_host.sh

strace-host:
	STRACE=1 STRACE_BIN=/tmp/tooling/strace bash scripts/demo_host.sh

compose-up:
	docker compose up -d --build

demo:
	bash scripts/demo.sh

down:
	bash scripts/demo.sh down

logs:
	docker compose logs -f app

analyze:
	$(PY) scripts/analyze_trace.py segment artifacts/strace-host-full.log \
		--timeline artifacts/timeline.jsonl --fifo /tmp/inspect-fifo-drill/inspect.fifo
