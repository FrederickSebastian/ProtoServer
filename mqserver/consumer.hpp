#ifndef _CONSUMER_HPP_
#define _CONSUMER_HPP_

#include "../mqcommon/msg.pb.h"
#include "../mqcommon/Log.hpp"
#include <functional>
#include <string>
#include <vector>
#include <unordered_map>
using LogModule::LogLevel;

using ConsumerCallBack = std::function<void(const std::string, const frederick::BasicProperties * bp, const std::string)>;

class Consumer
{
public:
    std::string _tag;
    std::string _que_name;
    bool _auto_ack;
    ConsumerCallBack _cb;

public:
    using csm_ptr = std::shared_ptr<Consumer>;

    Consumer() 
    {
        LOG(LogLevel::INFO) << "New consumer: " << this;
    }
    Consumer(const std::string & tag, const std::string & que_name, bool auto_ack, const ConsumerCallBack & cb) : 
             _tag(tag), _que_name(que_name),
             _auto_ack(auto_ack), _cb(cb)
    {

    }
    ~Consumer() = default;
};

class ConsumerQueue
{
private:
    std::string _qname;
    std::mutex _mutex;
    uint64_t _rr_seq;
    std:: vector<Consumer::csm_ptr> _consumers;
   
public:
    using csm_que = std::shared_ptr<ConsumerQueue>;

    ConsumerQueue(const std::string & qname) : _qname(qname)
    {
        _rr_seq = 0;  // 修复初始化 
    }
    ~ConsumerQueue() = default;

    Consumer::csm_ptr Create(const std::string & tag, const std::string & que_name, bool auto_ack, const ConsumerCallBack & cb)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        for (auto & x : _consumers)
            if (x->_tag == tag)
                return Consumer::csm_ptr();
        auto consumer{std::make_shared<Consumer>(tag, que_name, auto_ack, cb)};
        _consumers.emplace_back(consumer);
        return consumer;
    }

    void Remove(const std::string & tag)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        for (auto it{_consumers.begin()}; it < _consumers.end(); ++it)
            if ((*it)->_tag == tag)
            {
                _consumers.erase(it);
                return ;
            }

        return ;
    }

    Consumer::csm_ptr Get_Consumer(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_consumers.size() == 0)
        {
            LOG(LogLevel::INFO) << "Consumer list size is 0.";
            return Consumer::csm_ptr();
        }
        auto idx{_rr_seq % static_cast<int>(_consumers.size())};
        ++_rr_seq;
        return _consumers[idx];
    }

    bool Empty(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return (_consumers.size() == 0);
    }

    bool Exists(const std::string & tag)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        // 2. 遍历查找
        for (auto it = _consumers.begin(); it != _consumers.end(); ++it)
        {
            if ((*it)->_tag == tag)
            {
                return true;
            }
        }
        return false;
    }

    void Clear(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _consumers.clear();
        _rr_seq = 0;
    }
};

class ConsumerManager
{
private:
    std::mutex _mutex;
    std::unordered_map<std::string, ConsumerQueue::csm_que> _consumer_map;

private:
    std::unordered_map<std::string, ConsumerQueue::csm_que>::iterator get_it(const std::string & qname)
    {
        auto it{_consumer_map.find(qname)};
        if (it == _consumer_map.end())
        {
            LOG(LogLevel::ERROR) << "Unknown consumer.";
            return _consumer_map.end();
        }
        return it;
    }

public: 
    using csm_man = std::shared_ptr<ConsumerManager>;

    ConsumerManager() = default;
    ~ConsumerManager() = default;

    void InitConsumerQueue(const std::string & qname)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{get_it(qname)};
        if (it != _consumer_map.end())
            return ;
        auto temp{std::make_shared<ConsumerQueue>(qname)};
        _consumer_map.insert({qname, temp});
    }

    void DestoryQueueConsumer(const std::string & qname)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{get_it(qname)};
        if (it == _consumer_map.end())
            return ;
        _consumer_map.erase(qname);
    }

    Consumer::csm_ptr Create(const std::string & tag, const std::string & qname, bool auto_ack, const ConsumerCallBack & cb)
    {
        ConsumerQueue::csm_que temp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{get_it(qname)};
            if (it == _consumer_map.end())
                return Consumer::csm_ptr();
            temp = it->second;
        }
        return temp->Create(tag, qname, auto_ack, cb);
    }

    void Remove(const std::string & tag, const std::string & qname)
    {
        ConsumerQueue::csm_que temp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{get_it(qname)};
            if (it == _consumer_map.end())
                return ;
            temp = it->second;
        }
        temp->Remove(tag);
    }

    Consumer::csm_ptr Get_Consumer(const std::string & qname)
    {
        ConsumerQueue::csm_que temp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{get_it(qname)};
            if (it == _consumer_map.end())
                return Consumer::csm_ptr();
            temp = it->second;
        }
        return temp->Get_Consumer();
    }

    bool Empty(const std::string & qname)
    {
        ConsumerQueue::csm_que temp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{get_it(qname)};
            if (it == _consumer_map.end())
                return false;
            temp = it->second;
        }
        return temp->Empty();
    }

    bool Exists(const std::string & tag, const std::string & qname)
    {
        ConsumerQueue::csm_que temp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{get_it(qname)};
            if (it == _consumer_map.end())
                return false;
            temp = it->second;
        }
        return temp->Exists(tag);
    }

    void Clear(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _consumer_map.clear();
    }
};

#endif