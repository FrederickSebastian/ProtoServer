#ifndef _CONNECTION_HPP_
#define _CONNECTION_HPP_

#include <muduo/base/Timestamp.h>
#include <muduo/net/Callbacks.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpClient.h>
#include <muduo/base/CountDownLatch.h>
#include <stdexcept>
#include "../third/codec/proto/dispatcher.h"
#include "../third/codec/proto/codec.h"
#include "channel.hpp"
#include "async_worker.hpp"

class Connection
{
private:
    muduo::CountDownLatch _latch{1};
    AsyncWorker::async_ptr _async;
    ChannelManager::cha_man_ptr _channel_manager;
    ProtobufDispatcher _dispatcher;
    ProtobufCodecPtr _codec;
    std::unique_ptr<muduo::net::TcpClient> _client;

private:
    void basicResponse(const muduo::net::TcpConnectionPtr&,
                       const basicCommonResponsePtr & message, muduo::Timestamp)
    {
        auto channel{_channel_manager->Get_channel(message->cid())};
        if (channel.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "No channel infomation.";
            return ;
        }
        channel->add_basic_response(message);
        return ;
    }

    void consumeResponse(const muduo::net::TcpConnectionPtr&, const basicConsumeResponsePtr& message, muduo::Timestamp)
    {
        auto channel{_channel_manager->Get_channel(message->cid())};
        if (channel.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "No channel infomation.";
            return ;
        }

        _async->pool.push([channel, message](){ channel->consume(message); });
        return ;
    }

    void onUnknownMessage(const muduo::net::TcpConnectionPtr& conn, const MessagePtr& message, muduo::Timestamp)
    {
        LOG(LogLevel::INFO) << "onUnknownMessage: " << message->GetTypeName() << ".";
        conn->shutdown();
    }

    void onConnection(const muduo::net::TcpConnectionPtr& conn)
    {
        if (conn->connected())
        {
            _channel_manager->SetConnectStatus(true);
            _latch.countDown();
        }
        // 连接断开时，给所属信道设置断连状态并 notify_all()，
        // 把该状态也加入等待谓词, 这样已经知道连接断开时，可以立即返回失败。
        // 首次连接的 _latch.wait() 是另一个等待点，
        // 也需要自己的连接超时。连接回调与建连等待
        else
        {
            _channel_manager->SetConnectStatus(false);
        }
    }

public:
    using conn_ptr = std::shared_ptr<Connection>;

    Connection(const std::string& ip, int port, const AsyncWorker::async_ptr& async)
        : _async(async),
          _channel_manager(std::make_shared<ChannelManager>()),
          _dispatcher([this](const auto& conn, const auto& message, muduo::Timestamp time) {
              onUnknownMessage(conn, message, time);
          }),
          _codec(std::make_shared<ProtobufCodec>(
              [this](const auto& conn, const auto& message, muduo::Timestamp time) {
                  _dispatcher.onProtobufMessage(conn, message, time);
              }))
    {
        if (!_async)
            throw std::invalid_argument("Connection requires an AsyncWorker");

        auto* loop = _async->GetLoop();
        if (loop->isInLoopThread())
            throw std::logic_error("Cannot wait for a connection on its event loop");

        using namespace std::placeholders;
        _dispatcher.registerMessageCallback<frederick::basicCommonResponse>(
            std::bind(&Connection::basicResponse, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<frederick::basicConsumeResponse>(
            std::bind(&Connection::consumeResponse, this, _1, _2, _3));

        _client = std::make_unique<muduo::net::TcpClient>(loop, muduo::net::InetAddress(ip, port), "Client");
        _client->setMessageCallback(std::bind(&ProtobufCodec::onMessage, _codec.get(), _1, _2, _3));
        _client->setConnectionCallback(std::bind(&Connection::onConnection, this, _1));
        _client->connect();
        _latch.wait();
    }

    ~Connection()
    {
        muduo::CountDownLatch closed{1};
        _client->getLoop()->runInLoop([this, &closed] {
            auto conn = _client->connection();
            if (conn)
            {
                conn->setMessageCallback(muduo::net::defaultMessageCallback);
                conn->setConnectionCallback(muduo::net::defaultConnectionCallback);
            }
            _client.reset();
            if (conn)
                conn->forceClose();
            closed.countDown();  // 这里的关闭行为没有看懂
        });
        closed.wait();
    }

    Channel::channel_ptr OpenChannel()
    {
        auto conn = _client->connection();
        if (!conn || !conn->connected())
        {
            _channel_manager->SetConnectStatus(false);
            return nullptr;
        }

        auto channel = _channel_manager->Create(conn, _codec);
        if (channel->OpenChannel())
            return channel;

        _channel_manager->Remove(channel->cid());
        return nullptr;
    }

    bool CloseChannel(const Channel::channel_ptr& channel)
    {
        if (!channel || _channel_manager->Get_channel(channel->cid()) != channel)
            return false;

        auto conn = _client->connection();
        if (!conn || !conn->connected() || !channel->CloseChannel())
            return false;

        _channel_manager->Remove(channel->cid());
        return true;
    }
};

#endif
