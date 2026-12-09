#ifndef _EXCHANTE_HPP_
#define _EXCHANTE_HPP_

#include "../mqcommon/sqlite_helper.hpp"
#include "../mqcommon/file_helper.hpp"
#include "../mqcommon/msg.pb.h"
#include "../mqcommon/Log.hpp"
#include "../mqcommon/string_split.hpp"
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <unordered_map>

// 交换机类
class Exchange
{
public:
    using exch_ptr = std::shared_ptr<Exchange>;
    std::string _name;
    frederick::ExchangeType _type{};
    bool _durable{false};
    bool _auto_delete{false};
    // 其他参数
    google::protobuf::Map<std::string, std::string> _other_args;

public:
    Exchange() = default;
    Exchange(const std::string & name, frederick::ExchangeType type,
             bool dur, bool autodelete,
             const google::protobuf::Map<std::string, std::string> &otherargs = {}) :
            _name(name), _type(type),
            _durable(dur), _auto_delete(autodelete), 
            _other_args(otherargs)
    {

    }
    ~Exchange() = default;

    // args存储键值对，在存储数据库的时候，会组织一个格式字符串进行存储 key=val&key=val....
    // 内部解析str_args字符串，将内容存储到成员中
    void SetArgs(const std::string & str_args)
    {
        // key=val&key=val&
        std::vector<std::string> sub_args;
        StrSplitHelper::split(str_args, "&", sub_args);
        for (const auto & x : sub_args)
        {
            auto pos{x.find('=')};
            if (pos == std::string::npos)
                continue;
            auto key{x.substr(0, pos)};
            auto value{x.substr(pos + 1)};
            _other_args[key] = value;
        }
    }

    std::string GetArgs(void) const
    {
        std::string result;
        for (auto start = _other_args.begin(); start != _other_args.end(); ++start)
        {
            result += start->first + "=" + start->second + "&";
        }
        if (!result.empty())
            result.pop_back();
        return result;
    }
};

using ExchangeMap = std::unordered_map<std::string, Exchange::exch_ptr>;
// 定义交换机数据持久化管理类--数据存储在sqlite数据库中
// 为什么这个类不用加锁
class ExchangeMapper  // 持久化管理类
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

    static std::string ReadText(sqlite3_stmt *statement, int column)
    {
        const auto *value = sqlite3_column_text(statement, column);
        if (!value)
            return {};
        return std::string(reinterpret_cast<const char *>(value),
                           sqlite3_column_bytes(statement, column));
    }
    
public:
    ExchangeMapper(const std::string & dbfile) : _sql(dbfile)
    {
        std::string path{FileHelper::ParentDir(dbfile)};
        if (!std::filesystem::exists(path))
            FileHelper::CreateDir(path);
        if (!_sql.open())
        {
            _sql.close();
            LOG(LogLevel::ERROR) << "Open exchange database failed.";
            throw std::runtime_error("Open exchange database failed");
        }
        CreateTable();
    }

    ~ExchangeMapper() { _sql.close(); }
    ExchangeMapper(const ExchangeMapper &) = delete;
    ExchangeMapper &operator=(const ExchangeMapper &) = delete;

    void CreateTable(void)
    {
#define CREATE_TABLE "create table if not exists exchange_table(\
                    name varchar(32) primary key, \
                    type int, \
                    durable int, \
                    auto_delete int, \
                    args varchar(128));"
        bool ret{_sql.exec(CREATE_TABLE, nullptr, nullptr)};
        if (ret != true)
        {
            LOG(LogLevel::FATAL)<< "Create Exchange table fail.";
            abort();
        }
    }

    void RemoveTable()
    {
#define DROP_TABLE "drop table if exists exchange_table"
        bool ret{_sql.exec(DROP_TABLE, nullptr, nullptr)};
        if (ret != true)
        {
            LOG(LogLevel::FATAL) << "Drop Exchange table fail.";
            abort();
        }
    }

    bool Insert(Exchange::exch_ptr & exch)
    {
        auto statement = Prepare(
            "insert into exchange_table (name, type, durable, auto_delete, args) "
            "values (?, ?, ?, ?, ?)");
        const bool inserted = statement
            && BindText(statement.get(), 1, exch->_name)
            && sqlite3_bind_int(statement.get(), 2, exch->_type) == SQLITE_OK
            && sqlite3_bind_int(statement.get(), 3, exch->_durable) == SQLITE_OK
            && sqlite3_bind_int(statement.get(), 4, exch->_auto_delete) == SQLITE_OK
            && BindText(statement.get(), 5, exch->GetArgs())
            && sqlite3_step(statement.get()) == SQLITE_DONE;
        if (!inserted)
            LOG(LogLevel::ERROR) << "Insert exchange failed: " << sqlite3_errmsg(_sql.handle());
        return inserted;
    }

    // 删除特定的交换机
    bool RemoveExchange(const std::string & name)
    {
        auto statement = Prepare("delete from exchange_table where name = ?");
        const bool removed = statement && BindText(statement.get(), 1, name)
            && sqlite3_step(statement.get()) == SQLITE_DONE;
        if (!removed)
            LOG(LogLevel::ERROR) << "Delete exchange failed: " << sqlite3_errmsg(_sql.handle());
        return removed;
    }

    bool ClearExchanges()
    {
        return _sql.exec("delete from exchange_table", nullptr, nullptr);
    }

    ExchangeMap Recovery(void)
    {
        ExchangeMap result;
        auto statement = Prepare("select name, type, durable, auto_delete, args from exchange_table");
        if (!statement)
        {
            throw std::runtime_error(sqlite3_errmsg(_sql.handle()));
        }

        int status;
        while ((status = sqlite3_step(statement.get())) == SQLITE_ROW)
        {
            auto exch = std::make_shared<Exchange>();
            exch->_name = ReadText(statement.get(), 0);
            exch->_type = static_cast<frederick::ExchangeType>(sqlite3_column_int(statement.get(), 1));
            exch->_durable = sqlite3_column_int(statement.get(), 2) != 0;
            exch->_auto_delete = sqlite3_column_int(statement.get(), 3) != 0;
            exch->SetArgs(ReadText(statement.get(), 4));
            result.emplace(exch->_name, exch);
        }
        if (status != SQLITE_DONE)
        {
            LOG(LogLevel::ERROR) << "Recover from sql failed.";
            throw std::runtime_error(sqlite3_errmsg(_sql.handle()));
        }

        return result;
    }
};

// 交换机数据内存管理类
class ExchangeManager
{
private:
    std::mutex _mutex;
    ExchangeMapper _mapper;  // 持久化管理类
    ExchangeMap _exchanges;

public:
    using exch_man_ptr = std::shared_ptr<ExchangeManager>;

    ExchangeManager(const std::string & dbfile) : _mapper(dbfile)
    {
        _exchanges = _mapper.Recovery();
    }

    bool DeclareExchange(const std::string & name, 
        frederick::ExchangeType type, bool durable,
        bool auto_delete, 
        const google::protobuf::Map<std::string, std::string> *args)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{_exchanges.find(name)};
        if (it != _exchanges.end())
        {
            // 交换机已经存在, 无需创建
            return true;
        }

        auto exch = std::make_shared<Exchange>(name, type, durable, auto_delete);
        if (args)
            exch->_other_args = *args;
        if (durable && !_mapper.Insert(exch))
            return false;
        _exchanges.insert({name, exch});
        return true;
    }

    void DeleteExchange(const std::string & name)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        auto it{_exchanges.find(name)};
        if (it == _exchanges.end())
        {
            // 不存在
            return ;
        }
        if (it->second->_durable && !_mapper.RemoveExchange(name))
            return;
        _exchanges.erase(it);
    }

    Exchange::exch_ptr SelectExchange(const std::string & name)
    {
        std::lock_guard<std::mutex> lock(_mutex);
        auto it{_exchanges.find(name)};
        if (it == _exchanges.end())
        {
            LOG(LogLevel::ERROR) << "Exchange does not exists";
            return nullptr;
        }

        return it->second;
    }

    bool Exists(const std::string & name)
    {
        std::lock_guard<std::mutex> lock(_mutex);
        return _exchanges.find(name) != _exchanges.end();
    }

    size_t Size(void)
    {
        std::unique_lock<std::mutex> lock(_mutex);
        return _exchanges.size();
    }

    void Clear(void)  // 清理所有的交换机数据
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_mapper.ClearExchanges())
            _exchanges.clear();
    }
};

#endif
