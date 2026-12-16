#ifndef _HOST_HPP_
#define _HOST_HPP_

#include <iostream>
#include <string>
#include "exchange.hpp"
#include "message.hpp"
#include "mqqueue.hpp"
#include "binding.hpp"
#include "../mqcommon/Log.hpp"

using namespace LogModule;

class VirtualHost
{
private:
    std::string _host_name;
    ExchangeManager::exch_man_ptr _exg_man;
    MsgQueueManager::msg_que_man_ptr _msg_que_man;
    BindingManager::bind_man_ptr _bind_man;
    MessageManager::msg_man_ptr _msg_man;
    // 以队列为单位
    // 主要负责内存中的消息管理

public:
    using vir_host_ptr = std::shared_ptr<VirtualHost>;

    VirtualHost(const std::string & hname, const std::string & basedir, const std::string & dbfile) : 
        _host_name(hname), 
        _exg_man(std::make_shared<ExchangeManager>(dbfile)),
        _msg_que_man(std::make_shared<MsgQueueManager>(dbfile)),
        _bind_man(std::make_shared<BindingManager>(dbfile)),
        _msg_man(std::make_shared<MessageManager>(basedir))
    {
        QueueMap qm{_msg_que_man->AllQueues()};
        for (auto & x : qm)
            _msg_man->InitQueueMessage(x.first);
    }
    
    bool DeclareExchange(const std::string & name, frederick::ExchangeType type, 
                         bool durable, bool auto_delete, 
                         const google::protobuf::Map<std::string, std::string> & args)
    {
        auto ret{_exg_man->DeclareExchange(name, type, durable, auto_delete, &args)};
        return ret;
    }

    void DeleteExchange(const std::string & name)
    {
        _bind_man->RemoveExchBind(name);
        _exg_man->DeleteExchange(name);  // 没返回值
        return ;
    }

    bool ExistExchange(const std::string & name)
    {
        auto ret{_exg_man->Exists(name)};
        return ret;
    }

    Exchange::exch_ptr SelectExchange(const std::string & name)
    {
        return _exg_man->SelectExchange(name);
    }

    bool DeclaerQueue(const std::string &qname, bool durable, bool exclusive, 
                      bool auto_delete,
                      const google::protobuf::Map<std::string, std::string> &args)
    {
        _msg_man->InitQueueMessage(qname);
        bool ret{_msg_que_man->DeclareQueue(qname, durable, exclusive, auto_delete, args)};
        return ret;
    }

    void DeleteQueue(const std::string & name)
    {
        _bind_man->RemoveQueBind(name);
        _msg_man->DestoryQueueMessage(name);
        _msg_que_man->DeleteQueue(name);
    }

    bool ExistQueue(const std::string & name)
    {
        return _msg_que_man->Exists(name);
    }

    QueueMap AllQueues(void)
    {
        return _msg_que_man->AllQueues();
    }

    bool Bind(const std::string & ename, const std::string & qname, const std::string & key)
    {
        Exchange::exch_ptr ep{_exg_man->SelectExchange(ename)};
        if (ep.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "Bind exchange failed: unexists exchange.";
            return false;
        }
        MsgQueue::msg_que_ptr mqp{_msg_que_man->SelectQueue(qname)};
        if (mqp.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "Bind exchange failed: unexists queue.";
            return false;
        }

        return _bind_man->Bind(ename, qname, key, ep->_durable);
    }

    void UnBind(const std::string &ename, const std::string &qname)
    {
        _bind_man->UnBind(ename, qname);
    }

    MsgQueueBindingMap ExchangeBindings(const std::string & ename)
    {
        return _bind_man->GetExchBind(ename);
    }

    bool ExistBinding(const std::string & ename, const std::string & qname)
    {
        return _bind_man->Exists(ename, qname);
    }

    bool BasicPublish(const std::string & qname, frederick::BasicProperties * bp, const std::string & body)
    {
        MsgQueue::msg_que_ptr mqp{_msg_que_man->SelectQueue(qname)};
        if (mqp.get() == nullptr)
        {
            LOG(LogLevel::INFO) << "Publish message failed: unexists queue.";
            return false;
        }

        return _msg_man->Insert(qname, bp, body, mqp->_durable);
    }

    fMessagePtr BasicConsume(const std::string & qname)
    {
        return _msg_man->Front(qname);  // 这里会直接弹出数据而不是仅仅取数据
    }

    void BasicAck(const std::string & qname, const std::string & msg_id)
    {
        return _msg_man->Ack(qname, msg_id);
    }

    void Clear(void)
    {
        _exg_man->Clear();
        _bind_man->Clear();
        _msg_que_man->Clear();
        _msg_man->Clear();
    }

    /*
    // 测试接口: 是否有消息积压
    int Get_Msg_Count(const std::string & qname)
    {
        auto ret{_msg_man->wait_ack_count(qname)};
        _msg_man->getable_count(qname);  // 没有消费的消息
        return ret;
    }
    */
};

#endif
