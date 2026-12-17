#ifndef _CHANNEL_HPP_
#define _CHANNEL_HPP_

#include "../mqcommon/file_helper.hpp"
#include "../mqcommon/Log.hpp"
#include "../mqcommon/mq_proto.pb.h"
#include "../mqcommon/msg.pb.h"
#include "../mqcommon/threadpool.hpp"
#include "host.hpp"
#include "route.hpp"
#include "consumer.hpp"

#include <muduo/net/TcpConnection.h>
#include "../third/codec/proto/codec.h"
#include "../third/codec/proto/dispatcher.h"

#include <memory>

using namespace frederick;
using LogModule::LogLevel;

using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
using openChannelRequestPtr = std::shared_ptr<openChannelRequest>;
using declareExchangeRequestPtr = std::shared_ptr<declareExchangeRequest>;
using deleteExchangeRequestPtr = std::shared_ptr<deleteExchangeRequest>;
using closeChannelRequestPtr = std::shared_ptr<closeChannelRequest>;
using declareChannelRequestPtr = std::shared_ptr<declareChannelRequest>;
using deleteChannelRequestPtr = std::shared_ptr<deleteChannelRequest>;
using declareQueueRequestPtr = std::shared_ptr<declareQueueRequest>;
using deleteQueueRequestPtr = std::shared_ptr<deleteQueueRequest>;
using queueBindRequestPtr = std::shared_ptr<queueBindRequest>;
using queueUnBindRequestPtr = std::shared_ptr<queueUnBindRequest>;
using basicPublishRequestPtr = std::shared_ptr<basicPublishRequest>;
using basicAckRequestPtr = std::shared_ptr<basicAckRequest>;
using basicConsumeRequestPtr = std::shared_ptr<basicConsumeRequest>;
using basicCancelRequestPtr = std::shared_ptr<basicCancelRequest>;
using basicConsumeResponsePtr = std::shared_ptr<basicConsumeResponse>;
using basicCommonResponsePtr = std::shared_ptr<basicCommonResponse>;

class Channel : public std::enable_shared_from_this<Channel>
{
  private:
    std::string _id;
    VirtualHost::vir_host_ptr _host;
    Consumer::csm_ptr _consumer; // 这个消费者是干什么的没看懂
    ConsumerManager::csm_man _csm_manager;

    // network part
    muduo::net::TcpConnectionPtr _conn;
    ProtobufCodecPtr _codec;

    ThreadPool::thr_pol_ptr _pool;

  public:
    using _chn_ptr = std::shared_ptr<Channel>;

    Channel(const std::string& id,
            const VirtualHost::vir_host_ptr& host,
            const ConsumerManager::csm_man& consumer_manager,
            const ProtobufCodecPtr& codec,
            const muduo::net::TcpConnectionPtr& conn,
            const ThreadPool::thr_pol_ptr& pool)
        : _id(id), _host(host), _csm_manager(consumer_manager),
          _conn(conn), _codec(codec), _pool(pool)
    {
        LOG(LogLevel::INFO) << "New Channal created.";
    }
    ~Channel()
    {
        if (_consumer.get() != nullptr)
        {
            _csm_manager->Remove(_consumer->_tag, _consumer->_que_name);
        }
    }

    void DeclareExchange(const declareExchangeRequestPtr& request)
    {
        bool ret{_host->DeclareExchange(request->exchange_name(), request->exchange_type(), request->durable(),
                                        request->auto_delete(), request->args())};

        basicResponse(ret, request->rid(), request->cid());
    }

    void DeleteExchange(const deleteExchangeRequestPtr& request)
    {
        _host->DeleteExchange(request->exchange_name());
        basicResponse(true, request->rid(), request->cid());
    }

    void DeclareQueue(const declareQueueRequestPtr& request)
    {
        bool ret{_host->DeclaerQueue(request->queue_name(), request->durable(),
                                     request->exclusive(), request->auto_delete(),
                                     request->args())};
        if (ret == false)
        {
            basicResponse(false, request->rid(), request->cid());
            return ;  // 修复两次回复
        }
        _csm_manager->InitConsumerQueue(request->queue_name());
        basicResponse(true, request->rid(), request->cid());
    }

    void DeleteQueue(const deleteQueueRequestPtr& request)
    {
        _host->DeleteQueue(request->queue_name());
        _csm_manager->DestoryQueueConsumer(request->queue_name());
        basicResponse(true, request->rid(), request->cid());
    }

    void QueueBind(const queueBindRequestPtr& request)
    {
        bool ret{_host->Bind(request->exchange_name(),
                             request->queue_name(), request->binding_key())};
        return basicResponse(ret, request->rid(), request->cid());
    }

    void QueueUnbind(const queueUnBindRequestPtr& request)
    {
        _host->UnBind(request->exchange_name(), request->queue_name());
        basicResponse(true, request->rid(), request->cid());
    }

    void BasicPublish(const basicPublishRequestPtr& request)
    {
        auto ep{_host->SelectExchange(request->exchange_name())};
        if (ep.get() == nullptr)
        {
            basicResponse(false, request->rid(), request->cid());
            return;
        }

        BasicProperties* bp{};
        std::string routing_key{};
        auto bindmap{_host->ExchangeBindings(request->exchange_name())};
        if (request->has_properties())
        {
            bp = request->mutable_properties();
            routing_key = bp->routing_key();
        }

        for (auto& x : bindmap)
        {
            if (Router::route(ep->_type, routing_key, x.second->_binding_key))
            // 判断是否路由
            {
                _host->BasicPublish(x.first, bp, request->body());
                _pool->push([channel = weak_from_this(), qname = x.first]
                            {
                    if (auto active = channel.lock())
                        active->consume(qname); });
            }
            else
            {
                LOG(LogModule::LogLevel::INFO) << "Message: " << request->body() << "\n route failed.";
                basicResponse(false, request->rid(), request->cid());
                return ;
            }
        }
        basicResponse(true, request->rid(), request->cid());
    }

    void BasicAck(const basicAckRequestPtr& request)
    {
        _host->BasicAck(request->queue_name(), request->message_id());
        basicResponse(true, request->rid(), request->cid());
    }

    // 订阅队列消息
    void BasicSubscribe(const basicConsumeRequestPtr& request)
    {
        bool ret{_host->ExistQueue(request->queue_name())};
        if (ret == false)
        {
            basicResponse(false, request->rid(), request->cid());
            return ;
        }

        auto qname{request->queue_name()};
        auto cb{std::bind(&Channel::callback, this, std::placeholders::_1,
                          std::placeholders::_2, std::placeholders::_3)};
        _consumer = _csm_manager->Create(request->consumer_tag(), request->queue_name(), request->auto_ack(), cb);
        // lambda写法
        //[this, qname](const std::string, const frederick::BasicProperties*, const std::string){ this->consume(qname); }
        // consumer的裸指针没有解决
        basicResponse(true, request->rid(), request->cid());

        scheduleConsumeBatch(request->queue_name());
    }

    void BasicUnsubscribe(const basicCancelRequestPtr& request)
    {
        _csm_manager->Remove(request->consumer_tag(), request->queue_name());
        basicResponse(true, request->rid(), request->cid());
    }

    /*
    int Get_msg_count(const std::string & qname)
    {
        auto ret = _host->Get_Msg_Count(qname);
        return ret;
    }
    */

  private:
    void callback(const std::string tag, const BasicProperties* bp, const std::string& body)
    {
        basicConsumeResponse response;
        response.set_cid(_id);
        response.set_body(body);
        response.set_consumer_tag(tag);

        if (bp != nullptr)
        {
            response.mutable_properties()->set_id(bp->id());
            response.mutable_properties()->set_delivery_mode(bp->delivery_mode());
            response.mutable_properties()->set_routing_key(bp->routing_key());
        }
        _codec->send(_conn, response);
    }

    bool consume(const std::string& qname)
    {
        Consumer::csm_ptr cp{_csm_manager->Get_Consumer(qname)};
        if (cp.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "Consume task failed: No consumer in the queue: " << qname;
            return false;
        }

        fMessagePtr mp{_host->BasicConsume(qname)};
        if (mp.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "Consume task failed: No task in the queue: " << qname;
            return false;
        } // 修复: 先区消费者, 再取消息
        // 防止消息停留在队列里

        cp->_cb(cp->_tag, mp->mutable_payload()->mutable_properties(), mp->payload().body());

        // 自动确认者不等待直接删除
        if (cp->_auto_ack == true)
        {
            _host->BasicAck(qname, mp->payload().properties().id());
        }
        return true;
    }

    void scheduleConsumeBatch(const std::string& qname)
    {
        _pool->push([channel = weak_from_this(), qname]
                    {
            if (auto active = channel.lock())
                active->consumeBatch(qname); });
        // - 捕获 weak_ptr 时，排队期间任务不延长信道的寿命，执行期间才用 lock() 临时取得所有权。
        // 如果信道已销毁，任务就跳过。如果还活着，就保证这一批执行期间对象有效。
    }

    void consumeBatch(const std::string& qname)
    {
        constexpr int batch_size = 32;
        for (int count = 0; count < batch_size; ++count)
        {
            if (!consume(qname))
                return;
        }
        // 满一批后把下一批排到线程池队尾，让其他已排队的任务先执行。
        scheduleConsumeBatch(qname); // 本质上是递归调用
    }

    void basicResponse(bool ok, const std::string& rid, const std::string& cid)
    {
        basicCommonResponse response;
        response.set_rid(rid);
        response.set_cid(cid);
        response.set_ok(ok);
        _codec->send(_conn, response);
        return;
    }
};

class ChannelManager
{
  private:
    std::mutex _mutex;
    std::unordered_map<std::string, Channel::_chn_ptr> _channels;

  public:
    using chan_man_ptr = std::shared_ptr<ChannelManager>;

    ChannelManager() = default;
    ~ChannelManager() = default;

    bool OpenChannel(const std::string& id,
                     const VirtualHost::vir_host_ptr& host,
                     const ConsumerManager::csm_man& cmp,
                     const ProtobufCodecPtr& codec,
                     const muduo::net::TcpConnectionPtr& conn,
                     const ThreadPool::thr_pol_ptr& pool)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it = _channels.find(id);
        if (it != _channels.end())
        {
            LOG(LogLevel::INFO) << "Channel: " << id << " is already exist.";
            return false;
        }
        auto channel = std::make_shared<Channel>(id, host, cmp, codec, conn, pool);
        _channels.insert(std::make_pair(id, channel));
        return true;
    }

    void CloseChannel(const std::string& id)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _channels.erase(id);
    }

    Channel::_chn_ptr GetChannel(const std::string& id)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it = _channels.find(id);
        if (it == _channels.end())
        {
            return Channel::_chn_ptr();
        }
        return it->second;
    }
};

#endif
