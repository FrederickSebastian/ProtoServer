#ifndef _BINDING_HPP_
#define _BINDING_HPP_

#include "../mqcommon/Log.hpp"
#include "../mqcommon/file_helper.hpp"
#include "../mqcommon/sqlite_helper.hpp"
#include <unordered_map>
#include <mutex>
#include <memory>
#include <stdexcept>
#include <string>

using std::unordered_map;

class Binding
{
public:
    using bind_ptr = std::shared_ptr<Binding>;
    std::string _exchange_name;
    std::string _msgqueue_name;
    std::string _binding_key;

public:
    Binding() = default;
    Binding(const std::string &ename, const std::string &qname, const std::string &key) : 
            _exchange_name(ename), 
            _msgqueue_name(qname), _binding_key(key) 
    {

    }
    
};

// 绑定信息与队列信息一一对应
using MsgQueueBindingMap = unordered_map<std::string, Binding::bind_ptr>;
// 交换机与如上的绑定信息的对应
using ExchBindingMap = unordered_map<std::string, MsgQueueBindingMap>;

class BindingMapper
{
private:
    SqliteHelper _sql;

private:
    static int selectCallBack(void *arg, int numcol, char **row, char **fields)
    {
        ExchBindingMap *result{static_cast<ExchBindingMap *>(arg)};
        Binding::bind_ptr bp = std::make_shared<Binding>(row[0], row[1], row[2]);
        // 防止数据覆盖, 这里使用引用
        // 这里使用的引用的特性仍然需要重点解释
        // 这个问题主要是面向数据恢复时防止覆盖以前的?
        MsgQueueBindingMap &qmap = (*result)[bp->_exchange_name];
        qmap.insert({bp->_msgqueue_name, bp});
        return 0;
    }

public:
    BindingMapper(const std::string &dbfile) : _sql(dbfile)
    {
        std::string path = FileHelper::ParentDir(dbfile);
        FileHelper::CreateDir(path);
        try
        {
            if (!_sql.open())
                throw std::runtime_error("Failed to open binding database: " + dbfile);
            CreateTable();
        }
        catch (...)
        {
            _sql.close();
            throw;
        }
    }

    ~BindingMapper() { _sql.close(); }
    BindingMapper(const BindingMapper &) = delete;
    BindingMapper &operator=(const BindingMapper &) = delete;

    void CreateTable(void)
    {
        // create table if not exists binding_table(exchange_name varchar(32), msgqueue_name, binding_key)
        std::stringstream sql;
        sql << "create table if not exists binding_table(";
        sql << "exchange_name varchar(32), ";
        sql << "msgqueue_name varchar(32), ";
        sql << "binding_key varchar(128));";
        if (!_sql.exec(sql.str(), nullptr, nullptr))
            throw std::runtime_error(sqlite3_errmsg(_sql.handle()));
    }

    void RemoveTable(void)
    {
        std::string sql = "drop table if exists binding_table;";
        _sql.exec(sql, nullptr, nullptr);
    }

    bool Insert(Binding::bind_ptr &binding)
    {
        std::stringstream sql;
        sql << "insert into binding_table values(";
        sql << "'" << binding->_exchange_name << "', ";
        sql << "'" << binding->_msgqueue_name << "', ";
        sql << "'" << binding->_binding_key << "');";
        return _sql.exec(sql.str(), nullptr, nullptr);
    }

    void RemoveExchQue(const std::string &exch_name, const std::string &que_name)
    {
        std::stringstream sql;
        sql << "delete from binding_table where ";
        sql << "exchange_name='" << exch_name << "' and ";
        sql << "msgqueue_name='" << que_name << "';";
        _sql.exec(sql.str(), nullptr, nullptr);
    }

    void RemoveExchBind(const std::string &exch_name)
    {
        std::stringstream sql;
        sql << "delete from binding_table where ";
        sql << "exchange_name='" << exch_name << "';";
        _sql.exec(sql.str(), nullptr, nullptr);
    }

    bool RemoveQueBind(const std::string &qname)
    {
        std::stringstream sql;
        sql << "delete from binding_table where ";
        sql << "msgqueue_name='" << qname << "';";
        return _sql.exec(sql.str(), nullptr, nullptr);
    }

    ExchBindingMap Recovery(void)
    {
        ExchBindingMap result;
        std::string sql{"select exchange_name, msgqueue_name, binding_key from binding_table;"};
        if (!_sql.exec(sql, selectCallBack, &result))
            throw std::runtime_error(sqlite3_errmsg(_sql.handle()));
        return result;
    }
};

class BindingManager
{
private:
    std::mutex _mutex;
    BindingMapper _mapper;
    ExchBindingMap _bindmap;

public:
    using bind_man_ptr = std::shared_ptr<BindingManager>;

    BindingManager(const std::string & dbfile) : _mapper(dbfile)
    {
        _bindmap = _mapper.Recovery();
    }
    ~BindingManager() = default;

    bool Bind(const std::string & exch_name , 
              const std::string & que_name, 
              const std::string & key, bool durable)
    {
        // 没看懂上面的Key是干啥的, 下面也没用
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{_bindmap.find(exch_name)};
        if (it != _bindmap.end() && it->second.find(que_name) != it->second.end())
            return true;
        Binding::bind_ptr bp = std::make_shared<Binding>(exch_name, que_name, key);
        if (durable == true)
            if (_mapper.Insert(bp) != true)
                return false;

        // 存在就修改, 不存在就创建
        // 上述if只讨论了交换机与队列都存在的情况, 
        // 这里处理交换机存在但队列不存在的情况
        // 如果交换机不存在就创建交换机然后插入队列绑定信息 
        // 如果交换机存在就修改队列绑定信息
        auto &qbmap = _bindmap[exch_name];
        qbmap.insert({que_name, bp});
        return true;
    }

    bool UnBind(const std::string & exch_name, const std::string & que_name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto eit{_bindmap.find(exch_name)};
        if (eit == _bindmap.end())
            return false;
        auto qit{eit->second.find(que_name)};
        if (qit == eit->second.end())
            return false;
        _mapper.RemoveExchQue(exch_name, que_name);
        _bindmap[exch_name].erase(que_name);
        return true;
    }

    bool RemoveExchBind(const std::string & exch_name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{_bindmap.find(exch_name)};
        if (it == _bindmap.end())
            return false;
        _mapper.RemoveExchBind(exch_name);
        _bindmap.erase(exch_name);
        return true;
    }

    bool RemoveQueBind(const std::string & que_name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (!_mapper.RemoveQueBind(que_name))
            return false;

        size_t removed = 0;
        for (auto &entry : _bindmap)
            removed += entry.second.erase(que_name);
        return removed != 0;
    }

    MsgQueueBindingMap GetExchBind(const std::string & exch_name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{_bindmap.find(exch_name)};
        if (it == _bindmap.end())
            return MsgQueueBindingMap();
        return it->second;
    }

    Binding::bind_ptr GetQueBind(const std::string & exch_name, const std::string & que_name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto eit = _bindmap.find(exch_name);
        if (eit == _bindmap.end())
        {
            return Binding::bind_ptr();
        }
        auto qit = eit->second.find(que_name);
        if (qit == eit->second.end())
        {
            return Binding::bind_ptr();  // 返回空智能指针对象
        }
        return qit->second;
    }

    bool Exists(const std::string &exch_name, 
                const std::string &que_name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto eit = _bindmap.find(exch_name);
        if (eit == _bindmap.end())
        {
            return false;
        }
        auto qit = eit->second.find(que_name);
        if (qit == eit->second.end())
        {
            return false;
        }
        return true;
    }

    size_t Size(void)  // 这里的Size需要改名以消歧义
    {
        size_t total_size = 0;
        std::unique_lock<std::mutex> lock(_mutex);
        for (auto it{_bindmap.begin()}; it != _bindmap.end(); ++it)
        {
            // 遍历每个交换机的绑定信息
            total_size += it->second.size();
        }
        return total_size;
    }

    void Clear(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _mapper.RemoveTable();
        _bindmap.clear();
    }
};

#endif
