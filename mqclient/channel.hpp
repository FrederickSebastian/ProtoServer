#ifndef _CHANNEL_HPP_
#define _CHANNEL_HPP_

#include "../mqcommon/msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include <atomic>
#include <google/protobuf/message.h>
#include <muduo/net/Callbacks.h>
#include <muduo/net/TcpConnection.h>
#include "../third/codec/proto/codec.h"
#include "../mqcommon/uuid_helper.hpp"
#include "consumer.hpp"
#include <memory>
#include <mutex>
#include <string>
#include <condition_variable>
#include <unordered_map>

using message_ptr = std::shared_ptr<google::protobuf::Message>;
using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
using basicConsumeResponsePtr = std::shared_ptr<frederick::basicConsumeResponse>;
using basicCommonResponsePtr = std::shared_ptr<frederick::basicCommonResponse>;

class Channel
{
private:
    std::string _cid;
    muduo::net::TcpConnectionPtr _conn;
    ProtobufCodecPtr _codec;
    Consumer::consumer_ptr _consumer;
    std::mutex _subscription_mutex;
    std::mutex _mutex;
    std::condition_variable _cv;
    std::unordered_map<std::string, basicCommonResponsePtr> _resp_map;
    std::atomic<bool> _connect_status = false;
    // true为已连接
    
private:
    Consumer::consumer_ptr getConsumer()
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _consumer;
    }

    std::string sendCancelRequest(const Consumer& consumer)
    {
        std::string rid{UUIDHelper::uuid()};
        frederick::basicCancelRequest request;
        request.set_rid(rid);
        request.set_cid(_cid);
        request.set_queue_name(consumer._qname);
        request.set_consumer_tag(consumer._tag);
        _codec->send(_conn, request);
        return rid;
    }

    basicCommonResponsePtr waitResponse(const std::string & rid)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        const bool received = _cv.wait_for(lock, std::chrono::seconds(9), [&]
                                           { return _resp_map.find(rid) != _resp_map.end(); });
        if (!received || _connect_status == false)
        {
            auto it = _resp_map.find(rid);
            auto response = std::move(it->second);
            _resp_map.erase(it);
            return nullptr;
        }

        auto it = _resp_map.find(rid);
        auto response = std::move(it->second);
        _resp_map.erase(it);
        return response;  // 修复: 不再无限等待
    }

public:
    using channel_ptr = std::shared_ptr<Channel>;

    void add_basic_response(const basicCommonResponsePtr & response)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_resp_map.find(response->rid()) == _resp_map.end())
        {
            return ;
        }
        _resp_map.insert({response->rid(), response});
        _cv.notify_all();
    }

    void consume(const basicConsumeResponsePtr & response)  // 回调消息处理
    {
        auto consumer = getConsumer();
        if (consumer.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "No consumer infomation.";
            return ;
        }

        if (consumer->_tag != response->consumer_tag())
        {
            LOG(LogLevel::ERROR) << "Incorrect consumer tag.";
            return ;
        }
        consumer->_callback(response->consumer_tag(), response->properties(), response->body());
    }

    Channel(const muduo::net::TcpConnectionPtr& conn, const ProtobufCodecPtr& codec)
        : _cid(UUIDHelper::uuid()), _conn(conn), _codec(codec)
    {

    }

    ~Channel()
    {
        // 析构时，连接可能已无法将响应分发到当前信道。
        if (_consumer && _conn && _conn->connected())
            sendCancelRequest(*_consumer);
    }

    std::string cid(void)
    {
        return _cid;
    }

    bool OpenChannel(void)
    {
        std::string rid{UUIDHelper::uuid()};
        frederick::openChannelRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        _codec->send(_conn, req);
        basicCommonResponsePtr resp = waitResponse(rid);
        return resp->ok();
    }

    bool CloseChannel(void)
    {
        std::unique_lock<std::mutex> subscription_lock(_subscription_mutex);
        std::string rid{UUIDHelper::uuid()};
        frederick::closeChannelRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        _codec->send(_conn, req);
        if (!waitResponse(rid)->ok())
            return false;

        std::unique_lock<std::mutex> lock(_mutex);
        _consumer.reset();
        return true;
    }

    bool DeclareExchange(
        const std::string& name,
        frederick::ExchangeType type,
        bool durable,
        bool auto_delete,
        google::protobuf::Map<std::string, std::string>& args)
    {
        // 构造一个声明虚拟机的请求对象，
        std::string rid = UUIDHelper::uuid();
        frederick::declareExchangeRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        req.set_exchange_name(name);
        req.set_exchange_type(type);
        req.set_durable(durable);
        req.set_auto_delete(auto_delete);
        req.mutable_args()->swap(args);
        // 然后向服务器发送请求
        _codec->send(_conn, req);
        // 等待服务器的响应
        basicCommonResponsePtr resp = waitResponse(rid);
        // 返回
        return resp->ok();
    }

    void DeleteExchange(const std::string & name)
    {
        std::string rid{UUIDHelper::uuid()};
        frederick::deleteExchangeRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        req.set_exchange_name(name);
        _codec->send(_conn, req);
        waitResponse(rid);
    }

    bool declareQueue(
        const std::string& qname,
        bool durable,
        bool exclusive,
        bool auto_delete,
        google::protobuf::Map<std::string, std::string>& qargs)
    {
        std::string rid = UUIDHelper::uuid();
        frederick::declareQueueRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        req.set_queue_name(qname);
        req.set_durable(durable);
        req.set_auto_delete(auto_delete);
        req.set_exclusive(exclusive);
        req.mutable_args()->swap(qargs);
        _codec->send(_conn, req);
        basicCommonResponsePtr resp = waitResponse(rid);
        return resp->ok();
    }
    
    void DeleteQueue(const std::string & name)
    {
        std::string rid{UUIDHelper::uuid()};
        frederick::deleteQueueRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        req.set_queue_name(name);
        _codec->send(_conn, req);
        waitResponse(rid);
    }

    bool QueueBind(
        const std::string& ename,
        const std::string& qname,
        const std::string& key)
    {
        std::string rid = UUIDHelper::uuid();
        frederick::queueBindRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        req.set_exchange_name(ename);
        req.set_queue_name(qname);
        req.set_binding_key(key);
        _codec->send(_conn, req);
        basicCommonResponsePtr resp = waitResponse(rid);
        return resp->ok();
    }

    void QueueUnBind(const std::string& ename, const std::string& qname)
    {
        std::string rid{UUIDHelper::uuid()};
        frederick::queueUnBindRequest req;
        req.set_rid(rid);
        req.set_cid(_cid);
        req.set_exchange_name(ename);
        req.set_queue_name(qname);
        _codec->send(_conn, req);
        waitResponse(rid);
    }

    void BasicPublish(
        const std::string& ename,
        const frederick::BasicProperties* bp,
        const std::string& body)
    {
        std::string rid = UUIDHelper::uuid();
        frederick::basicPublishRequest request;
        request.set_rid(rid);
        request.set_cid(_cid);
        request.set_body(body);
        request.set_exchange_name(ename);
        if (bp != nullptr)
        {
            request.mutable_properties()->set_id(bp->id());
            request.mutable_properties()->set_delivery_mode(bp->delivery_mode());
            request.mutable_properties()->set_routing_key(bp->routing_key());
        }

        _resp_map.insert({rid, nullptr});
        _codec->send(_conn, request);
        auto ret{waitResponse(rid)};  // 与ack无关, 对方收到后发送commonResponse, 
        if (ret == nullptr)
        {
            LOG(LogLevel::ERROR) << "Wait for response TIMEOUT. \nMessage: " << body << " .";
            return ;
        }
        
        if (ret->ok() == false)
        {
            LOG(LogLevel::INFO) << "Publish message failed. \nMessage: " << body << " .";
            return ;
        }
        return ;
    }

    void BasicAck(const std::string & msgid)  
    {
        auto consumer = getConsumer();
        if (consumer.get() == nullptr)
        {
            LOG(LogLevel::ERROR) << "Can not find consumer when ack message.";
            return;
        }
        std::string rid = UUIDHelper::uuid();
        frederick::basicAckRequest request;
        request.set_rid(rid);
        request.set_cid(_cid);
        request.set_queue_name(consumer->_qname);
        request.set_message_id(msgid);
        _codec->send(_conn, request);
        // server在何处接收这个request
        auto ret{waitResponse(rid)};
        if (ret == nullptr)
        {
            LOG(LogLevel::ERROR) << "Wait for response ACK TIMEOUT. \nMessage: ";
            return;
        }

        if (ret->ok() == false)
        {
            LOG(LogLevel::INFO) << "ACK failed. \nMessage: ";
            return;
        }

        return;
    }

    void BasicUnsubscribe(void)
    {
        std::unique_lock<std::mutex> subscription_lock(_subscription_mutex);
        auto consumer = getConsumer();
        if (consumer.get() == nullptr)
            return;

        auto response = waitResponse(sendCancelRequest(*consumer));
        if (!response->ok())
        {
            LOG(LogLevel::ERROR) << "Unsubscribe failed.";
            return;
        }

        std::unique_lock<std::mutex> lock(_mutex);
        _consumer.reset();
    }

    bool BasicSubscribe(const std::string & c_tag, const std::string & qname,
                        bool auto_ack, const ConsumerCallBack & cb)
    {
        std::unique_lock<std::mutex> subscription_lock(_subscription_mutex);
        if (getConsumer())
        {
            LOG(LogLevel::INFO) << "Channel already has a consumer.";
            return false;
        }

        std::string rid{UUIDHelper::uuid()};
        frederick::basicConsumeRequest request;
        request.set_rid(rid);
        request.set_cid(_cid);
        request.set_queue_name(qname);
        request.set_consumer_tag(c_tag);
        request.set_auto_ack(auto_ack);

        auto consumer = std::make_shared<Consumer>(c_tag, qname, auto_ack, cb);
        // 提前注册回调函数, 如果订阅失败, 下面会自动释放

        _codec->send(_conn, request);
        basicCommonResponsePtr response{waitResponse(rid)};
        if (response->ok() == false)
        {
            LOG(LogLevel::ERROR) << "Subscribe failed.";
            return false;
        }

        std::unique_lock<std::mutex> lock(_mutex);
        _consumer = std::move(consumer);
        return true;
    }

    void CvNotifyAll(void)
    {
        _cv.notify_all();
        return ;
    }

    void SetConnectStatus(bool status)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _connect_status = status;
        return ;
    }
};

class ChannelManager
{
private:
    std::mutex _mutex;
    std::unordered_map<std::string, Channel::channel_ptr> _channels;
    std::atomic<bool> _connect_status = false;  
    // true为已连接, false为未连接

public:
    using cha_man_ptr = std::shared_ptr<ChannelManager>;

    Channel::channel_ptr Create(const muduo::net::TcpConnectionPtr& conn,
                        const ProtobufCodecPtr& codec)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_connect_status == false)
            return nullptr;
        auto channel = std::make_shared<Channel>(conn, codec);
        _channels.insert(std::make_pair(channel->cid(), channel));
        return channel;
    }
    void Remove(const std::string& cid)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _channels.erase(cid);
    }
    Channel::channel_ptr Get_channel(const std::string& cid)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it = _channels.find(cid);
        if (it == _channels.end())
        {
            return Channel::channel_ptr();
        }
        return it->second;
    }

    void NotifyAllDisconnected(void)
    {
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _connect_status = false;
        }
        for (auto & x : _channels)
            x.second->CvNotifyAll();
    }

    void SetConnectStatus(bool status)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _connect_status = status;
        for (auto x : _channels)
            x.second->SetConnectStatus(_connect_status);

        return ;
    }

    bool GetConnectionStatus(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _connect_status;
    }
};

#endif
