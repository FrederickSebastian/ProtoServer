#include <sqlite3.h>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <string>

using std::cout;
using std::cin;

// 操作流程
// 0.  查看当前数据库在编译阶段是否启动了线程安全
// 1. 连接数据库文件并返回句柄
// 2. 执行语句
// 3. 销毁句柄

class SqliteHelper
{
public:
    typedef int (*sqlite_callback)(void *, int, char **, char **);
    SqliteHelper() : _db_handler(nullptr) {}
    ~SqliteHelper() { close(); }
    bool connect(const std::string &filename,
                 uint32_t thread_safe_level = SQLITE_OPEN_FULLMUTEX)
    {
        uint32_t flag = SQLITE_OPEN_READWRITE |
                        SQLITE_OPEN_CREATE | thread_safe_level;
        if (sqlite3_open_v2(filename.c_str(),
                            &_db_handler, flag, nullptr) != SQLITE_OK)
        {
            std::cout << "open db file " << filename << " failed!\n";
            std::cout << sqlite3_errmsg(_db_handler) << std::endl;
            sqlite3_close(_db_handler);
            return false;
        }
        return true;
    }
    void close()
    {
        if (_db_handler)
            sqlite3_close(_db_handler);
        _db_handler = nullptr;
    }
    bool begin()
    {
        int ret = sqlite3_exec(_db_handler, "begin;",
                               nullptr, nullptr, nullptr);
        if (ret != SQLITE_OK)
        {
            std::cout << "begin transaction failed reason: ";
            std::cout << sqlite3_errmsg(_db_handler) << std::endl;
            return false;
        }
        return true;
    }
    bool commit()
    {
        int ret = sqlite3_exec(_db_handler, "commit;",
                               nullptr, nullptr, nullptr);
        if (ret != SQLITE_OK)
        {
            std::cout << "commit transaction failed reason: ";
            std::cout << sqlite3_errmsg(_db_handler) << std::endl;
            return false;
        }
        return true;
    }
    bool rollback(const std::string &point = "")
    {
        char sql[1024];
        if (point.empty())
        {
            sprintf(sql, "%s;", "rollback");
        }
        else
        {
            sprintf(sql, "rollback to %s;", point.c_str());
        }
        int ret = sqlite3_exec(_db_handler, sql, nullptr,
                               nullptr, nullptr);
        if (ret != SQLITE_OK)
        {
            std::cout << "rollback transaction failed reason: ";
            std::cout << sqlite3_errmsg(_db_handler) << std::endl;
            return false;
        }
        return true;
    }
    bool savepoint(const std::string &point)
    {
        char sql[1024];
        sprintf(sql, "savepoint %s;", point.c_str());
        int ret = sqlite3_exec(_db_handler, sql, nullptr,
                               nullptr, nullptr);
        if (ret != SQLITE_OK)
        {
            std::cout << "savepoint failed reason: ";
            std::cout << sqlite3_errmsg(_db_handler) << std::endl;
            return false;
        }
        return true;
    }
    bool excute(const std::string &sql, sqlite_callback cb = nullptr,
                void *arg = nullptr)
    {
        int ret = sqlite3_exec(_db_handler, sql.c_str(), cb,
                               arg, nullptr);
        if (ret != SQLITE_OK)
        {
            std::cout << "excute sql: " << sql << " failed!\n";
            std::cout << "reason: " << sqlite3_errmsg(_db_handler) << std::endl;
            return false;
        }
        return true;
    }

private:
    sqlite3 *_db_handler;
};