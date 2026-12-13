# ============================================================
# ChainVault Makefile
#
# 常用目标:
#   make env        生成 .env(从 .env.example 复制 + 填入本机随机密码)
#   make up         启动 postgres / redis / geth
#   make down       干净停止并移除容器与网络(保留数据卷)
#   make down-v     停止并删除数据卷(彻底重置, 改 initdb 脚本后用)
#   make ps         查看服务状态
#   make logs       跟踪日志
#   make test       跑单元测试
#   make lint       静态检查(gofmt + go vet + golangci-lint 若已安装)
#   make run        运行 monitor 程序
#   make run-indexer 运行索引器(同进程带查询 API)
#   make run-walletd 运行出金守护进程
#   make migrate    执行数据库迁移
#   make accounts   打印 geth dev 账户地址并写入本地 .env
#   make rpc        手动发一条 JSON-RPC 请求
#   make verify     跑一遍验收检查(三个服务 healthy + RPC 返回 result)
# ============================================================

SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

# 编排文件与项目根目录
DEPLOY_DIR := deploy
COMPOSE_FILE := $(DEPLOY_DIR)/docker-compose.yml
ROOT_DIR := $(shell pwd)

# .env 在项目根目录, 而 compose 文件在 deploy/ 下。
# compose 的 ${VAR} 插值只认「项目目录下的 .env」或命令行 --env-file,
# 所以这里必须显式传 --env-file, 否则插值会失败。
ENV_FILE := $(ROOT_DIR)/.env
ENV_EXAMPLE := $(ROOT_DIR)/.env.example

# 所有 compose 调用统一走这个变量
COMPOSE := docker compose -f $(COMPOSE_FILE) --env-file $(ENV_FILE)

# 容器名(与 compose 里的 container_name 保持一致)
POSTGRES_CONTAINER := chainvault-postgres
REDIS_CONTAINER := chainvault-redis
GETH_CONTAINER := chainvault-geth

# 迁移工具: 优先用 golang-migrate, 缺失时给出明确提示而不是 cryptic error
MIGRATE := $(shell command -v migrate 2>/dev/null || echo "migrate")

# 从 .env 读取变量(供 make 内部使用)
ifneq (,$(wildcard $(ENV_FILE)))
include $(ENV_FILE)
export
endif

# 端口默认值(供验收检查使用)
POSTGRES_PORT ?= 5433
REDIS_PORT ?= 6379
GETH_HTTP_PORT ?= 8545

.PHONY: help env up down down-v ps logs test test-race test-it cover lint fmt vet run run-indexer migrate migrate-down accounts rpc verify

## help: 列出所有可用目标
help:
	@echo "ChainVault 可用目标:"
	@grep -hE '^## ' $(MAKEFILE_LIST) | sed -e 's/^##[ ]*//' | awk -F': ' '{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

## env: 从 .env.example 生成本地 .env, 并填入随机数据库密码
env:
	@if [ -f "$(ENV_FILE)" ]; then \
		echo "⚠️  .env 已存在, 不覆盖(如需重建请先手动删除)"; \
	else \
		cp "$(ENV_EXAMPLE)" "$(ENV_FILE)"; \
		PW=$$(openssl rand -base64 18 | tr -d '/+=' | cut -c1-20); \
		if [ "$(shell uname)" = "Darwin" ]; then \
			sed -i '' "s|CHANGE_ME_STRONG_PASSWORD|$$PW|g" "$(ENV_FILE)"; \
		else \
			sed -i "s|CHANGE_ME_STRONG_PASSWORD|$$PW|g" "$(ENV_FILE)"; \
		fi; \
		echo "✅ 已生成 .env(数据库密码已随机化), 记得只提交 .env.example"; \
		echo "   下一步: make up"; \
	fi

## up: 启动 postgres / redis / geth 三个服务
up:
	@$(MAKE) --no-print-directory env
	$(COMPOSE) up -d --wait
	@echo "✅ 服务已启动, 状态:"
	@$(COMPOSE) ps

## down: 停止并移除容器与网络(数据卷保留)
down:
	$(COMPOSE) down --remove-orphans
	@echo "✅ 已停止并清理容器/网络(数据卷保留; 用 make down-v 可连数据一起删)"

## down-v: 停止并删除数据卷(彻底重置本地数据)
down-v:
	$(COMPOSE) down --remove-orphans --volumes
	@echo "✅ 已停止并删除容器/网络/数据卷"

## ps: 查看三个服务的状态
ps:
	$(COMPOSE) ps

## logs: 跟踪所有服务日志
logs:
	$(COMPOSE) logs -f

## test: 跑单元测试
test:
	go test ./...

## test-race: 带竞态检测跑测试
test-race:
	go test -race ./...

## cover: 跑测试并输出覆盖率
cover:
	go test -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

## lint: 静态检查(gofmt + go vet + golangci-lint 若已安装)
lint: fmt vet
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
		echo "✅ golangci-lint 通过"; \
	else \
		echo "⚠️  未安装 golangci-lint, 跳过(安装: brew install golangci-lint)"; \
	fi

## fmt: 检查 gofmt 格式
fmt:
	@UNFORMATTED=$$(gofmt -l . | grep -v '^vendor/' || true); \
	if [ -n "$$UNFORMATTED" ]; then \
		echo "❌ 以下文件未格式化:"; echo "$$UNFORMATTED"; \
		echo "   修复: gofmt -w ."; exit 1; \
	fi; \
	echo "✅ gofmt 通过"

## vet: 跑 go vet
vet:
	go vet ./...
	@echo "✅ go vet 通过"

## run: 运行 monitor 程序(等价于 make run-monitor)
run: run-monitor

## run-indexer: 运行区块索引器(同进程带查询 API)
run-indexer:
	go run ./cmd/indexer

## run-monitor: 运行实时监控
run-monitor:
	go run ./cmd/monitor

## run-walletd: 运行出金守护进程
run-walletd:
	go run ./cmd/walletd

## test-it: 跑集成测试(需要 make up 起的 postgres 与 geth)
test-it:
	go test -tags integration ./internal/... -count=1

## migrate: 执行数据库迁移(需要 golang-migrate)
migrate:
	@if [ "$(MIGRATE)" = "migrate" ]; then \
		if command -v docker >/dev/null 2>&1; then \
			docker run --rm --network host -v "$(ROOT_DIR)/migrations:/migrations" migrate/migrate -path /migrations -database "$(DATABASE_URL)" up; \
		else \
			echo "❌ 未找到 migrate 命令, 且未安装 docker"; exit 1; \
		fi; \
	else \
		$(MIGRATE) -path migrations -database "$(DATABASE_URL)" up; \
	fi

## migrate-down: 回滚一次数据库迁移
migrate-down:
	@if [ "$(MIGRATE)" = "migrate" ]; then \
		echo "❌ 未找到 migrate 命令, 请先安装 golang-migrate"; exit 1; \
	fi
	$(MIGRATE) -path migrations -database "$(DATABASE_URL)" down 1

## accounts: 打印 geth dev 账户地址, 并写入本地 .env(自动转成 EIP-55 校验和格式)
accounts:
	@RPC_URL_LOCAL="http://localhost:$(GETH_HTTP_PORT)"; \
	ADDR=$$(curl -s -X POST -H 'Content-Type: application/json' --data '{"jsonrpc":"2.0","method":"eth_accounts","params":[],"id":1}' "$$RPC_URL_LOCAL" | grep -o '"0x[0-9a-fA-F]\{40\}"' | head -1 | tr -d '"'); \
	if [ -z "$$ADDR" ]; then \
		echo "❌ 取不到账户地址, 请先 make up"; exit 1; \
	fi; \
	CKSUM=$$(go run ./tools/addr -addr "$$ADDR"); \
	if [ -z "$$CKSUM" ]; then \
		echo "❌ 地址校验和转换失败: $$ADDR"; exit 1; \
	fi; \
	echo "账户地址: $$CKSUM"; \
	if [ -f "$(ENV_FILE)" ]; then \
		if [ "$(shell uname)" = "Darwin" ]; then \
			sed -i '' "s|^ADDRESS=.*|ADDRESS=$$CKSUM|" "$(ENV_FILE)"; \
		else \
			sed -i "s|^ADDRESS=.*|ADDRESS=$$CKSUM|" "$(ENV_FILE)"; \
		fi; \
		echo "✅ 已写入 $(ENV_FILE) 的 ADDRESS"; \
	fi

## rpc: 手动向 geth 发一条 JSON-RPC 请求
rpc:
	@curl -s -X POST -H 'Content-Type: application/json' \
		--data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' \
		http://localhost:$(GETH_HTTP_PORT)

## verify: 验收检查(三个服务 healthy + RPC 返回 result)
verify:
	@echo "== 1/3 检查三个服务状态 =="
	@$(COMPOSE) ps --format 'table {{.Name}}\t{{.Status}}' | tail -n +2
	@for svc in $(POSTGRES_CONTAINER) $(REDIS_CONTAINER) $(GETH_CONTAINER); do \
		ST=$$(docker inspect -f '{{.State.Health.Status}}' $$svc 2>/dev/null || echo "missing"); \
		if [ "$$ST" != "healthy" ]; then \
			echo "❌ $$svc 状态为 $$ST, 期望 healthy"; exit 1; \
		fi; \
		echo "  ✅ $$svc: healthy"; \
	done
	@echo "== 2/3 检查 JSON-RPC 返回 result =="
	@RESP=$$(curl -s -X POST -H 'Content-Type: application/json' \
		--data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' \
		http://localhost:$(GETH_HTTP_PORT)); \
	echo "  $$RESP"; \
	echo "$$RESP" | grep -q '"result"' || { echo "❌ RPC 未返回 result"; exit 1; }
	@echo "  ✅ RPC 返回 result"
	@echo "== 3/3 检查 PostgreSQL / Redis 连通 =="
	@docker exec $(POSTGRES_CONTAINER) pg_isready -U $${POSTGRES_USER:-app} -d $${POSTGRES_DB:-appdb} >/dev/null && echo "  ✅ postgres 可连"
	@docker exec $(REDIS_CONTAINER) redis-cli ping | grep -q PONG && echo "  ✅ redis 可连"
	@echo "✅ 验收通过"
