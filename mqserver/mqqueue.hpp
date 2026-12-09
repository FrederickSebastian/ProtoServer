#ifndef _MQQUEUE_HPP_
#define _MQQUEUE_HPP_

#include "../mqcommon/sqlite_helper.hpp"
#include "../mqcommon/Log.hpp"
#include "../mqcommon/file_helper.hpp"
#include "../mqcommon/string_split.hpp"
#include "../mqcommon/msg.pb.h"
#include <unordered_map>
#include <string>
#include <mutex>
#include <memory>
#include <iostream>
#include <cstdlib>

using std::unordered_map;

class MsgQueue
{
public:
    using msg_que_ptr = std::shared_ptr<MsgQueue>;
    std::string _name;
    bool _durable;
    bool _exclusive;   // 是否独占标志, 暂时没有使用
    bool _auto_delete;
    google::protobuf::Map<std::string, std::string> _args;

public:
    MsgQueue()
    {

    }

    MsgQueue(const std::string & name, 
    bool durable, 
    bool exclusive,
    bool auto_delete,
    const google::protobuf::Map<std::string, std::string> & args) : 
        _name(name), _durable(durable), _exclusive(exclusive),
        _auto_delete(auto_delete), _args(args)
    {

    }

    void SetArgs(const std::string &str_args)
    {
        std::vector<std::string> sub_args;
        StrSplitHelper::split(str_args, "&", sub_args);
        for (auto &str : sub_args)
        {
            size_t pos = str.find("=");
            if (pos == std::string::npos)
                continue;
            std::string key = str.substr(0, pos);
            std::string val = str.substr(pos + 1);
            _args[key] = val;
        }
    }

    std::string GetArgs()
    {
        std::string result;
        for (auto start{_args.begin()}; start != _args.end(); ++start)
        {
            result += start->first + "=" + start->second + "&";
        }
        return result;
    }
};

using QueueMap = unordered_map<std::string, MsgQueue::msg_que_ptr>;
class MsgQueueMapper
{
private:
    SqliteHelper _sql;

private:
    using Statement = std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)>;

    Statement Prepare(const char *sql)
    {
        sqlite3_stmt *statement = nullptr;
        sqlite3_prepare_v2(_sql.handle(), sql, -1, &statement, nullptr);
        return Statement(statement, sqlite3_finalize);
    }

    static bool BindText(sqlite3_stmt *statement, int index, const std::string &value)
    {
        return sqlite3_bind_text64(statement, index, value.data(), value.size(),
                                   SQLITE_TRANSIENT, SQLITE_UTF8) == SQLITE_OK;
    }

    static int selectCallback(void* arg,int numcol,char** row,char** fields)
    {
        QueueMap *result = (QueueMap *)arg;
        MsgQueue::msg_que_ptr mqp = std::make_shared<MsgQueue>();
        mqp->_name = row[0];
        mqp->_durable = (bool)std::stoi(row[1]);
        mqp->_exclusive = (bool)std::stoi(row[2]);
        mqp->_auto_delete = (bool)std::stoi(row[3]);
        if (row[4])
            mqp->SetArgs(row[4]);
        result->insert(std::make_pair(mqp->_name, mqp));
        return 0;
    }

public:
    MsgQueueMapper(const std::string & dbfile) : _sql(dbfile)
    {
        std::string path = FileHelper::ParentDir(dbfile);
        FileHelper::CreateDir(path);
        _sql.open();
        CreateTable();  
    }

    ~MsgQueueMapper() { _sql.close(); }
    MsgQueueMapper(const MsgQueueMapper &) = delete;
    MsgQueueMapper &operator=(const MsgQueueMapper &) = delete;

    void CreateTable(void)
    {
        std::stringstream sql;
        sql << "create table if not exists queue_table(";
        sql << "name varchar(32) primary key, ";
        sql << "durable int, ";
        sql << "exclusive int, ";
        sql << "auto_delete int, ";
        sql << "args varchar(128));";
        if (!_sql.exec(sql.str(), nullptr, nullptr))
            std::abort();
    }

    bool RemoveAll(void)
    {
        return _sql.exec("delete from queue_table;", nullptr, nullptr);
    }

    bool Insert(MsgQueue::msg_que_ptr & queue)
    {
        auto statement = Prepare(
            "insert into queue_table (name, durable, exclusive, auto_delete, args) "
            "values (?, ?, ?, ?, ?)");
        const bool inserted = statement
            && BindText(statement.get(), 1, queue->_name)
            && sqlite3_bind_int(statement.get(), 2, queue->_durable) == SQLITE_OK
            && sqlite3_bind_int(statement.get(), 3, queue->_exclusive) == SQLITE_OK
            && sqlite3_bind_int(statement.get(), 4, queue->_auto_delete) == SQLITE_OK
            && BindText(statement.get(), 5, queue->GetArgs())
            && sqlite3_step(statement.get()) == SQLITE_DONE;
        if (!inserted)
            LOG(LogLevel::ERROR) << "Insert queue failed: " << sqlite3_errmsg(_sql.handle());
        return inserted;
    }

    bool Remove(const std::string & name)
    {
        auto statement = Prepare("delete from queue_table where name = ?");
        const bool removed = statement && BindText(statement.get(), 1, name)
            && sqlite3_step(statement.get()) == SQLITE_DONE;
        if (!removed)
            LOG(LogLevel::ERROR) << "Delete queue failed: " << sqlite3_errmsg(_sql.handle());
        return removed;
    }

    QueueMap Recovery(void)
    {
        QueueMap result;
        std::string sql = "select name, durable, exclusive, auto_delete, args from queue_table;";
        _sql.exec(sql, selectCallback, &result);
        return result;
    }
};

class MsgQueueManager
{
private:
    MsgQueueMapper _mapper;
    QueueMap _msg_queues;
    std::mutex _mutex;

public:
    using msg_que_man_ptr = std::shared_ptr<MsgQueueManager>;
    MsgQueueManager(const std::string & dbfile) : _mapper(dbfile)
    {
        _msg_queues = _mapper.Recovery();
    }
    ~MsgQueueManager() = default;

    bool DeclareQueue(const std::string &qname,
                      bool qdurable,
                      bool qexclusive,
                      bool qauto_delete,
                      const google::protobuf::Map<std::string, std::string> &qargs)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        {
            auto it{_msg_queues.find(qname)};
            if (it != _msg_queues.end())
                return true;
        }
        MsgQueue::msg_que_ptr mqp = std::make_shared<MsgQueue>();
        mqp->_name = qname;
        mqp->_durable = qdurable;
        mqp->_exclusive = qexclusive;
        mqp->_auto_delete = qauto_delete;
        mqp->_args = qargs;
        if (qdurable == true)
        {
            bool ret = _mapper.Insert(mqp);
            if (ret == false)
                return false;
        }
        _msg_queues.insert(std::make_pair(qname, mqp));
        return true;
    }
    void DeleteQueue(const std::string &name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it = _msg_queues.find(name);
        if (it == _msg_queues.end())
        {
            LOG(LogLevel::ERROR) << "Unknown Queue.";
            return;
        }
        if (it->second->_durable && !_mapper.Remove(name))
            return;
        _msg_queues.erase(it);
    }

    MsgQueue::msg_que_ptr SelectQueue(const std::string &name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it = _msg_queues.find(name);
        if (it == _msg_queues.end())
        {
            return MsgQueue::msg_que_ptr();
        }
        return it->second;
    }

    QueueMap AllQueues()
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _msg_queues;
    }

    bool Exists(const std::string &name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it = _msg_queues.find(name);
        if (it == _msg_queues.end())
        {
            return false;
        }
        return true;
    }
    size_t Size(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _msg_queues.size();
    }
    void Clear(void)
    {
        std::lock_guard<std::mutex> lock(_mutex);
        if (_mapper.RemoveAll())
            _msg_queues.clear();
    }
};

#endif
