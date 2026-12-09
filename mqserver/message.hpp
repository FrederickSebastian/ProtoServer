#ifndef _MESSAGE_HPP_
#define _MESSAGE_HPP_

#include "../mqcommon/sqlite_helper.hpp"
#include "../mqcommon/Log.hpp"
#include "../mqcommon/file_helper.hpp"
#include "../mqcommon/string_split.hpp"
#include "../mqcommon/msg.pb.h"
#include "../mqcommon/uuid_helper.hpp"
#include <iostream>
#include <unordered_map>
#include <string>
#include <mutex>
#include <memory>
#include <list>
#include <limits>

using std::unordered_map;
using std::cout;

const std::string DATAFILE_SUBFIX{".mqd"};
const std::string TMPFILE_SUBFIX{".mqd.tmp"};

using fMessagePtr = std::shared_ptr<frederick::message>;

class MessageMapper
{
private:
    std::string _qname;
    std::string _datafile;
    std::string _tmpfile;

private:
    // 持久化数据, 向文件加载, 而不是读取
    // 每条记录存储本机 size_t 长度，随后是序列化的 Payload。
    bool load(std::list<fMessagePtr> & result)
    {
        FileHelper file(_datafile);
        size_t offset{};
        size_t fsize{};
        if (!file.Size(fsize))
            return false;
        while (offset < fsize)
        {
            size_t msg_size{};
            if (fsize - offset < sizeof(msg_size) ||
                !file.ReadOnByte(reinterpret_cast<char *>(&msg_size), offset, sizeof(msg_size)))
            {
                LOG(LogLevel::ERROR) << "Read message length failed.";
                return false;
            }
            offset += sizeof(msg_size);
            if (msg_size > fsize - offset ||
                msg_size > std::numeric_limits<uint32_t>::max() ||
                offset > std::numeric_limits<uint32_t>::max())
            {
                LOG(LogLevel::ERROR) << "Invalid message length or offset in " << _datafile;
                return false;
            }
            std::string msg_body;
            if (!file.Read(msg_body, offset, msg_size))
            {
                LOG(LogLevel::ERROR) << "Read message body failed.";
                return false;
            }
            fMessagePtr msgp = std::make_shared<frederick::message>();
            if (!msgp->mutable_payload()->ParseFromString(msg_body))
            {
                LOG(LogLevel::ERROR) << "Parse message body failed in " << _datafile;
                return false;
            }
            msgp->set_offset(offset);
            msgp->set_length(msg_size);
            offset += msg_size;
            // 如果是无效消息，则直接处理下一个
            if (msgp->payload().valid() == "0")
            {
                LOG(LogLevel::INFO) << "Read an unvalid message: " << msgp->payload().body().c_str() << ".";
                continue;
            }
            // 有效消息则保存起来
            result.push_back(msgp);
        }
        return true;
    }
    bool insert(const std::string & filename, fMessagePtr & msg)
    {
        FileHelper file{filename};
        size_t fsize{};
        if (!file.Size(fsize) ||
            fsize > std::numeric_limits<uint32_t>::max() - sizeof(size_t))
            return false;

        if (msg->payload().valid().empty())
            msg->mutable_payload()->set_valid("1");
        std::string record{msg->payload().SerializeAsString()};
        const size_t msg_size = record.size();
        if (msg_size > std::numeric_limits<uint32_t>::max())
            return false;
        record.insert(0, reinterpret_cast<const char *>(&msg_size), sizeof(msg_size));
        if (!file.WriteOnByte(record.data(), fsize, record.size()))
        {
            std::error_code error;
            std::filesystem::resize_file(filename, fsize, error);
            if (error)
                LOG(LogLevel::ERROR) << "Roll back message append failed: " << error.message();
            return false;
        }
        msg->set_offset(fsize + sizeof(msg_size));
        msg->set_length(msg_size);
        return true;
    }

public:
    MessageMapper(std::string & basedir, const std::string & qname) : 
        _qname(qname)
    {
        if (basedir.back() != '/')
            basedir.push_back('/');
        _datafile = basedir + qname + DATAFILE_SUBFIX;
        _tmpfile = basedir + qname + TMPFILE_SUBFIX;
        FileHelper::CreateDir(basedir);
        
        CreateMsgFile();
    }

    bool CreateMsgFile(void)
    {
        if (FileHelper(_datafile).Exists() == true)
        {
            return true;
        }
        bool ret = FileHelper::CreateFile(_datafile);
        if (ret == false)
        {
            LOG(LogLevel::ERROR) << "Create Message queue failed";
            return false;
        }
        return true;
    }

    void RemoveMsgFile(void)
    {
        FileHelper::RemoveFile(_datafile);
        FileHelper::RemoveFile(_tmpfile);
        return ;
    }

    bool Insert(fMessagePtr & msg)
    {
        // 仅仅是一个对于私有函数的封装
        return insert(_datafile, msg);
    }

    bool Remove(fMessagePtr & msg)
    {
        auto payload = msg->payload();
        payload.set_valid("0");
        std::string body{payload.SerializeAsString()};
        // 原位更新有效标记，记录长度必须保持一致。
        if (body.size() != msg->length())
        {
            LOG(LogLevel::ERROR) << "Message size not equal to serialize size.";
            return false;
        }

        FileHelper file(_datafile);
        if (file.Write(body, msg->offset(), body.size()) != true)
        {
            LOG(LogLevel::ERROR) << "Write message to queue file failed.";
            return false;
        }
        msg->mutable_payload()->set_valid("0");
        return true;
    }

    // 恢复有效消息，并用压缩后的文件替换原文件。
    bool gc(std::list<fMessagePtr> & messages)
    {
        std::list<fMessagePtr> result;
        if (!load(result))
        {
            LOG(LogLevel::ERROR) << "Load data failed.";
            return false;
        }

        if (!FileHelper::CreateFile(_tmpfile))
            return false;
        for (auto & x : result)
            if (false == insert(_tmpfile, x))
            {
                LOG(LogLevel::ERROR) << "Write message to temp file failed.";
                return false;
            }
        
        if (!FileHelper::RenameFile(_tmpfile, _datafile))
        {
            LOG(LogLevel::ERROR) << "Rename tempfile failed.";
            return false;
        }
        messages = std::move(result);
        return true;
    }
};

class QueueMessage
{
private:
    std::mutex _mutex;
    std::string _qname;
    size_t _valid_count;
    size_t _total_count;
    MessageMapper _mapper;
    std::list<fMessagePtr> _msglist;
    unordered_map<std::string, fMessagePtr> _durable_msgs;
    unordered_map<std::string, fMessagePtr> _wait_msgs;

private:
    bool gc_check(void)
    {
        if (_total_count > 2000 && (_valid_count * 10) / _total_count < 5)
            return true;
        return false;
    }

    void gc(void)  // 这个函数没看懂怎么搞的
    {
        if (gc_check() != true)
            return ;
        std::list<fMessagePtr> msgs;
        if (!_mapper.gc(msgs))
            return;
        for (auto & x : msgs)
        {
            auto it{_durable_msgs.find(x->payload().properties().id())};
            if (it == _durable_msgs.end())
            {
                LOG(LogLevel::INFO) << "A durable message from does not in the list.";
                _msglist.emplace_back(x);
                _durable_msgs.insert({x->payload().properties().id(), x});
                continue;  // 这里为什么要直接继续而不是更新
            }
            it->second->set_offset(x->offset());
            it->second->set_length(x->length());  // 为什么要重新设置偏移量和长度 
        }
    }

public:
    using QueMsgPtr = std::shared_ptr<QueueMessage>;

    QueueMessage(std::string & basedir, const std::string & quename) : 
        _qname(quename), _valid_count(0), _total_count(0),
        _mapper(basedir, quename)
    {

    }
    ~QueueMessage() = default;

    bool Recovery(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (!_mapper.gc(_msglist))
            return false;
        _durable_msgs.clear();
        _wait_msgs.clear();
        for (auto & x : _msglist)
            _durable_msgs.insert({x->payload().properties().id(), x});
        
        _valid_count = _msglist.size();
        _total_count = _msglist.size();

        return true;
    }

    bool Insert(const frederick::BasicProperties * bp, const std::string & body, bool is_durable)
    {
        fMessagePtr msg = std::make_shared<frederick::message>();
        msg->mutable_payload()->set_body(body);

        using frederick::DeliveryMode;
        if (bp != nullptr)
        {
            DeliveryMode mode = is_durable ? bp->delivery_mode() : DeliveryMode::UNDURABLE;
            msg->mutable_payload()->mutable_properties()->set_id(bp->id());
            msg->mutable_payload()->mutable_properties()->set_delivery_mode(mode);
            msg->mutable_payload()->mutable_properties()->set_routing_key(bp->routing_key());
        }
        else
        {
            DeliveryMode mode = is_durable ? DeliveryMode::DURABLE : DeliveryMode::UNDURABLE;
            msg->mutable_payload()->mutable_properties()->set_id(UUIDHelper::uuid());
            msg->mutable_payload()->mutable_properties()->set_delivery_mode(mode);
            msg->mutable_payload()->mutable_properties()->set_routing_key("");
        }

        // 消息的持久化
        std::unique_lock<std::mutex> lock(_mutex);
        if (msg->payload().properties().delivery_mode() == DeliveryMode::DURABLE)
        {
            if (_mapper.Insert(msg) == false)
            {
                LOG(LogLevel::ERROR) << "Insert message to mapper failed.";
                return false;
            }
            _valid_count += 1; 
            _total_count += 1;
            _durable_msgs.insert({msg->payload().properties().id(), msg});
        }

        _msglist.emplace_back(msg);
        return true;
    }

    fMessagePtr Front(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_msglist.size() == 0)
            return fMessagePtr();
        auto msg{_msglist.front()};
        _msglist.pop_front();
        _wait_msgs.insert({msg->payload().properties().id(), msg});
        return msg;
    }

    bool Remove(const std::string & msg_id)
    {
        // 这里直接从待确认消息中查找
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{_wait_msgs.find(msg_id)};
        if (it == _wait_msgs.end())
        {
            LOG(LogLevel::INFO) << "Unkown msg_id.";
            return false;
        }
        if(it->second->payload().properties().delivery_mode() == frederick::DeliveryMode::DURABLE)
        {
            if (!_mapper.Remove(it->second))
                return false;
            _durable_msgs.erase(msg_id);
            _valid_count -= 1;
            gc();
        }
        _wait_msgs.erase(msg_id);
        return true;
    }

    size_t Getable_size(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _msglist.size();
    }

    size_t Total_count(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _total_count;
    }

    size_t Durable_count(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _durable_msgs.size();
    }

    size_t Wait_act_count(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _wait_msgs.size();
    }

    void Clear()
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _mapper.RemoveMsgFile();
        _msglist.clear();
        _durable_msgs.clear();
        _wait_msgs.clear();
        _valid_count = 0;
        _total_count = 0;
    }
};

class MessageManager
{
private:
    std::mutex _mutex;
    std::string _basedir;
    unordered_map<std::string, QueueMessage::QueMsgPtr> _msgs;

public:
    using msg_man_ptr = std::shared_ptr<MessageManager>;
    MessageManager(const std::string & dir) : _basedir(dir)
    {

    }
    ~MessageManager() = default;

    bool InitQueueMessage(const std::string & quename)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_msgs.find(quename) != _msgs.end())
            return true;
        auto qmp = std::make_shared<QueueMessage>(_basedir, quename);
        if (!qmp->Recovery())
            return false;
        _msgs.emplace(quename, qmp);
        return true;
    }

    void DestoryQueueMessage(const std::string & quename)
    {
        QueueMessage::QueMsgPtr qmp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{_msgs.find(quename)};
            if (it == _msgs.end())
                return; // queue already exists;
            qmp = it->second;
            _msgs.erase(it);
        }
        qmp->Clear();
    }

    void Clear(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        for (auto & x : _msgs)
            x.second->Clear();
        return ;
    }

    bool Insert(const std::string & qname, frederick::BasicProperties * bp, const std::string & body, bool que_is_durable)
    {
        QueueMessage::QueMsgPtr qmp;   // 这里定义一个指针, 因为下面的作用域会失效
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{_msgs.find(qname)};
            if (it == _msgs.end())
            {
                LOG(LogLevel::INFO) << "Unknown Message Queue.";
                return false;
            }
            qmp = it->second;
        }
        return qmp->Insert(bp, body, que_is_durable);
    }

    fMessagePtr Front(const std::string & qname)
    {
        QueueMessage::QueMsgPtr qmp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it{_msgs.find(qname)};
            if (it == _msgs.end())
            {
                LOG(LogLevel::INFO) << "Unknown Message Queue.";
                return fMessagePtr();
            }
            qmp = it->second;
        }
        return qmp->Front();
    }

    void Ack(const std::string & qname, const std::string & msg_id)
    {
        QueueMessage::QueMsgPtr qmp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msgs.find(qname);
            if (it == _msgs.end())
            {
                LOG(LogLevel::INFO) << "Failed to ack message: unknown message.";
                return;
            }
            qmp = it->second;
        }
        qmp->Remove(msg_id);
        return;
    }

    size_t getable_count(const std::string & name)
    {
        QueueMessage::QueMsgPtr qmp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msgs.find(name);
            if (it == _msgs.end())
            {
                LOG(LogLevel::INFO) << "Failed to get message count.";
                return 0;
            }
            qmp = it->second;
        }
        return qmp->Getable_size();
    }

    size_t total_count(const std::string & name)
    {
        QueueMessage::QueMsgPtr qmp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msgs.find(name);
            if (it == _msgs.end())
            {
                LOG(LogLevel::INFO) << "Failed to get message count.";
                return 0;
            }
            qmp = it->second;
        }
        return qmp->Total_count();
    }

    size_t durable_count(const std::string & name)
    {
        QueueMessage::QueMsgPtr qmp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msgs.find(name);
            if (it == _msgs.end())
            {
                LOG(LogLevel::INFO) << "Failed to get message count.";
                return 0;
            }
            qmp = it->second;
        }
        return qmp->Durable_count();
    }

    size_t wait_ack_count(const std::string & name)
    {
        QueueMessage::QueMsgPtr qmp;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _msgs.find(name);
            if (it == _msgs.end())
            {
                LOG(LogLevel::INFO) << "Failed to get message count.";
                return 0;
            }
            qmp = it->second;
        }
        return qmp->Durable_count();
    }
};

#endif
