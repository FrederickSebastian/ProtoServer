#ifndef _SERVER_HPP_
#define _SERVER_HPP_

#include <muduo/net/TcpServer.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/Buffer.h>
#include <cctype>
#include <string>
#include <functional>

#include "channel.hpp"
#include "host.hpp"
#include "connection.hpp"
#include "consumer.hpp"
#include "../mqcommon/threadpool.hpp"

class Server
{
  private:
    muduo::net::EventLoop _baseloop;
    muduo::net::TcpServer _server;
    ProtobufDispatcher _dispatcher; // 注册请求处理函数
    ProtobufCodecPtr _codec;

    VirtualHost::vir_host_ptr _host;
    ConsumerManager::csm_man _consumer_manager;
    ConnectionManager::conn_man _connection_manager;
    ThreadPool::thr_pol_ptr _pool;

  public:
    Server(int port, const std::string& basedir)
        : _server(&_baseloop, muduo::net::InetAddress("0.0.0.0", port), "Server", muduo::net::TcpServer::kReusePort),
          _dispatcher(std::bind(&Server::onUnknownMessage, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3)),
          _codec(std::make_shared<ProtobufCodec>(std::bind(&ProtobufDispatcher::onProtobufMessage, &_dispatcher, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3))),
          _host(std::make_shared<VirtualHost>("MyVirtualHost", basedir, basedir + "/meta.db")),
          _consumer_manager(std::make_shared<ConsumerManager>()),
          _connection_manager(std::make_shared<ConnectionManager>()),
          _pool(std::make_shared<ThreadPool>())
    {
        using namespace std::placeholders;

        for (const auto& queue : _host->AllQueues())
            _consumer_manager->InitConsumerQueue(queue.first);

        _dispatcher.registerMessageCallback<openChannelRequest>(
            std::bind(&Server::onOpenChannle, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<closeChannelRequest>(
            std::bind(&Server::onCloseChannel, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<declareExchangeRequest>(
            std::bind(&Server::onDeclareExchange, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<deleteExchangeRequest>(
            std::bind(&Server::onDeleteExchange, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<declareQueueRequest>(
            std::bind(&Server::onDeclareQueue, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<deleteQueueRequest>(
            std::bind(&Server::onDeleteQueue, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<queueBindRequest>(
            std::bind(&Server::onQueueBind, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<queueUnBindRequest>(
            std::bind(&Server::onQueueUnBind, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<basicPublishRequest>(
            std::bind(&Server::onBasicPublish, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<basicAckRequest>(
            std::bind(&Server::onBasicAck, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<basicConsumeRequest>(
            std::bind(&Server::onBasicConsume, this, _1, _2, _3));
        _dispatcher.registerMessageCallback<basicCancelRequest>(
            std::bind(&Server::onBasicCancel, this, _1, _2, _3));

        _server.setMessageCallback(std::bind(&ProtobufCodec::onMessage, _codec.get(), _1, _2, _3));
        _server.setConnectionCallback(std::bind(&Server::onConnection, this, _1));
    }

    void Start(void)
    {
        _server.start();
        LOG(LogLevel::INFO) << "[READY] Server initialized and listening on " << _server.ipPort();
        _baseloop.loop();
        return;
    }

  private:
    // 打开Channel
    void onOpenChannle(const muduo::net::TcpConnectionPtr& conn, const openChannelRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp{_connection_manager->GetConnection(conn)};
        if (temp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when OpenChannel.";
            conn->shutdown();
            return;
        }
        temp->OpenChannel(message);
    }
    // 关闭Channel
    void onCloseChannel(const muduo::net::TcpConnectionPtr& conn, const closeChannelRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Close Channel.";
            conn->shutdown();
            return;
        }
        temp_conn->CloseChannel(message);
    }

    // 交换机声明删除
    void onDeclareExchange(const muduo::net::TcpConnectionPtr& conn, const declareExchangeRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Declare Exchange.";
            conn->shutdown();
            return ;
        }

        // 通过连接操作信道
        // 一个连接里有多个信道, 一个信道对应多个Exchange
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Declare Exchange.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return ;
        }
        cp->DeclareExchange(message);
    }
    void onDeleteExchange(const muduo::net::TcpConnectionPtr& conn, const deleteExchangeRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Delete Exchange.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Delete Exchange.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return;
        }
        cp->DeleteExchange(message);
    }

    // 队列 声明删除
    void onDeclareQueue(const muduo::net::TcpConnectionPtr& conn, const declareQueueRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Declare Queue.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Declare queue.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return;
        }
        cp->DeclareQueue(message);
    }
    void onDeleteQueue(const muduo::net::TcpConnectionPtr& conn, const deleteQueueRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Delete Queue.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Delete Queue.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return;
        }
        cp->DeleteQueue(message);
    }

    // 绑定
    void onQueueBind(const muduo::net::TcpConnectionPtr& conn, const queueBindRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Declare Queue.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when bind queue.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return;
        }
        cp->QueueBind(message);
    }

    // 解除绑定
    void onQueueUnBind(const muduo::net::TcpConnectionPtr& conn, const queueUnBindRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Unbind Queue.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Unbind Queue.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return;
        }
        cp->QueueUnbind(message);
    }

    // 消息发布
    void onBasicPublish(const muduo::net::TcpConnectionPtr& conn, const basicPublishRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Publish Message.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Publish Message.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);
            return;
        }
        cp->BasicPublish(message);
    }

    // 消息确认
    void onBasicAck(const muduo::net::TcpConnectionPtr& conn, const basicAckRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Acknowledge Message.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Acknowledge Message.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);
            return;
        }
        cp->BasicAck(message);
    }

    // 订阅
    void onBasicConsume(const muduo::net::TcpConnectionPtr& conn, const basicConsumeRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Subscribe.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Subscribe.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return;
        }
        cp->BasicSubscribe(message);
    }

    // 取消订阅
    void onBasicCancel(const muduo::net::TcpConnectionPtr& conn, const basicCancelRequestPtr& message, muduo::Timestamp)
    {
        Connection::conn_ptr temp_conn{_connection_manager->GetConnection(conn)};
        if (temp_conn.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found connection when Unsubscribe.";
            conn->shutdown();
            return;
        }
        Channel::_chn_ptr cp{temp_conn->GetChanel(message->cid())};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not found channel when Unsubscribe.";
            basicCommonResponse response;
            response.set_rid(message->rid());
            response.set_cid(message->cid());
            response.set_ok(false);
            _codec->send(conn, response);

            return;
        }
        cp->BasicUnsubscribe(message);
    }

    void onUnknownMessage(const muduo::net::TcpConnectionPtr& conn, const MessagePtr& message, muduo::Timestamp)
    {
        LOG(LogLevel::INFO) << "onUnknownMessage: " << message->GetTypeName() << ".";
        conn->shutdown();
    }

    void onConnection(const muduo::net::TcpConnectionPtr& conn)
    {
        if (conn->connected() == true)
        {
            _connection_manager->NewConnection(_host, _consumer_manager, _codec, conn, _pool);
        }
        else
        {
            _connection_manager->DeleteConnecion(conn);
        }
    }
};

#endif
