# ============================================================
# ChainVault 多阶段构建
#
#   构建阶段: go1.27 官方镜像, 静态编译(CGO_ENABLED=0)
#   运行阶段: distroless/static, 只含二进制 + ca-certificates + tzdata
#
# 三个进程(indexer/monitor/walletd)共用一份 Dockerfile,
# 用 --build-arg TARGET=xxx 选择要构建的子命令与入口 ——
# 依赖、基础镜像、最小权限用户的策略因此只有一处。
#
# 为什么用 distroless 而不是 alpine:
#   - 没有包管理器、没有 shell, 攻击面最小;
#   - 自带 ca-certificates, 出站 https 可用;
#   - 体积小, 且没有可以被利用的解释器。
# ============================================================

FROM golang:1.27 AS build

WORKDIR /src

# 先只拷贝依赖清单, 让 go mod download 这一层可被缓存
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# CGO_ENABLED=0: 纯静态二进制, 才能在 distroless/static 上运行
# -trimpath / -ldflags "-s -w": 去掉路径与调试信息, 缩小体积
ARG TARGET=indexer
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w" \
      -o /out/chainvault ./cmd/${TARGET}

# ------------------------------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /app

COPY --from=build /out/ /app/

# nonroot 用户(uid 65532), 以最小权限运行
USER nonroot:nonroot

# 入口固定为构建时选中的子命令(TARGET); 每个进程构建一个独立镜像。
ENTRYPOINT ["/app/chainvault"]
