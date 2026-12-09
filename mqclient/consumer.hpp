#ifndef _CONSUMER_HPP_
#define _CONSUMER_HPP_

#include "../mqcommon/mq_proto.pb.h"
#include "../mqcommon/Log.hpp"
#include <memory>
#include <functional>

using LogModule::LogLevel;

using ConsumerCallBack = std::function<void(const std::string , const frederick::BasicProperties, const std::string)>;

class Consumer
{
public:
    using consumer_ptr = std::shared_ptr<Consumer>;

    std::string _tag;
    std::string _qname;
    bool _auto_ack;
    ConsumerCallBack _callback;

    Consumer()
    {
        LOG(LogLevel::INFO) << "New consumer: " << this << ".";
    }

    Consumer(const std::string & tag, const std::string & qname, bool auto_ack, const ConsumerCallBack & cb) : 
        _tag(tag), _qname(qname), _auto_ack(auto_ack), _callback(cb)  // 这里需要用移动构造吗
    {
        LOG(LogLevel::INFO) << "New consumer: " << this << ".";
    }
    ~Consumer() = default;
};

#endif