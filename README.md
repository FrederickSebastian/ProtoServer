# ProtoServer

[简体中文](#简体中文) · [English](#english)

## 简体中文

ProtoServer 是一个用 C++17 编写的消息队列学习项目。它实现了一个消息代理和配套的生产者、消费者示例，可以从源码追踪一条消息如何经过网络传输、交换机路由、队列存储和消费确认。

### 项目功能

- **消息路由**。生产者将消息发布到交换机，由交换机通过绑定关系选择目标队列。支持 Direct（精确匹配）、Fanout（广播）和 Topic（通配符匹配）。
- **连接与消费**。客户端通过 TCP 连接打开信道，在信道上发布消息、订阅队列或取消订阅。消费者可以选择自动确认，也可以在处理完成后手动发送 ACK。
- **持久化与恢复**。SQLite 保存需要持久化的交换机、队列及绑定元数据。持久化队列中的持久化消息写入对应的队列文件，服务端启动时读取文件恢复尚未确认的持久化消息。
- **网络与协议**。使用 Muduo 处理 TCP 通信和事件循环，使用 Protocol Buffers 定义客户端与服务端之间的消息格式。

### 代码结构

| 目录 | 内容 |
| --- | --- |
| [`mqserver/`](mqserver/) | 消息代理，负责连接和信道管理、交换机与队列、消息路由及存储。 |
| [`mqclient/`](mqclient/) | 客户端的连接与信道接口，以及独立的生产者和消费者示例。 |
| [`mqcommon/`](mqcommon/) | Protobuf 协议定义及客户端、服务端共用的工具。 |
| [`mqtest/`](mqtest/) | 使用 GoogleTest 编写的测试，覆盖信道、队列、绑定和消息恢复等逻辑。 |

### 本地体验

构建依赖支持 C++17 的编译器、Make、Muduo、Protobuf、SQLite3 和 zlib。项目附带的编解码器会引用 Muduo 源码中的头文件，因此构建时需要提供 Muduo 源码目录。Makefile 默认在 `~/muduo` 查找源码，在 `/usr/local` 查找已安装的 Muduo 头文件和库，路径可通过 `MUDUO_SRC` 和 `MUDUO_PREFIX` 调整。

在仓库根目录执行以下命令构建服务端和客户端示例。

```sh
make -C mqserver
make -C mqclient
```

分别在三个终端中按顺序运行以下命令。服务端监听 `9088` 端口，`./mq-local-data` 用于存放本次演示的数据。

1. 运行 `./mqserver/main ./mq-local-data` 启动服务端。
2. 运行 `./mqclient/consume_main` 启动消费者。
3. 运行 `./mqclient/publish_main` 启动生产者。看到 `wait` 后按回车，生产者会发送五条 `Hello` 消息，消费者会打印消息并逐条确认。

## English

ProtoServer is a C++17 learning project that implements a message broker and example producer and consumer clients. You can follow a message through the source code, from network transport and exchange routing to queue storage and consumer acknowledgement.

### Features

- **Message routing.** Producers publish to an exchange, which uses bindings to select the destination queues. The broker supports direct routing (exact matches), fanout (broadcasting), and topic routing (wildcard matching).
- **Connections and consumption.** Clients open channels over a TCP connection to publish messages, subscribe to queues, and cancel subscriptions. Consumers can use automatic acknowledgement or send an ACK after processing a message.
- **Persistence and recovery.** SQLite stores durable exchange, queue, and binding metadata. Durable messages in durable queues are written to per-queue files. On startup, the broker reads those files to recover durable messages that are still awaiting acknowledgement.
- **Networking and protocol.** Muduo handles TCP connections and event loops. The client and server use Protocol Buffers for their shared message format.

### Repository layout

| Directory | Contents |
| --- | --- |
| [`mqserver/`](mqserver/) | The broker, including connection and channel management, exchanges, queues, routing, and storage. |
| [`mqclient/`](mqclient/) | Client connection and channel APIs, with standalone producer and consumer examples. |
| [`mqcommon/`](mqcommon/) | Protobuf protocol definitions and utilities shared by the client and server. |
| [`mqtest/`](mqtest/) | GoogleTest cases for channels, queues, bindings, message recovery, and related behavior. |

### Run locally

Building requires a C++17 compiler, Make, Muduo, Protobuf, SQLite3, and zlib. The bundled codec includes headers from the Muduo source tree. The Makefiles default to `~/muduo` for that source tree and `/usr/local` for the installed Muduo headers and libraries. Set `MUDUO_SRC` and `MUDUO_PREFIX` to override those paths.

Build the broker and example clients from the repository root.

```sh
make -C mqserver
make -C mqclient
```

Run the following commands in order, each in its own terminal. The broker listens on port `9088` and uses `./mq-local-data` for the demo's data.

1. Start the broker with `./mqserver/main ./mq-local-data`.
2. Start the consumer with `./mqclient/consume_main`.
3. Start the producer with `./mqclient/publish_main`. Press Enter when it prints `wait`. The producer sends five `Hello` messages, which the consumer prints and acknowledges individually.
