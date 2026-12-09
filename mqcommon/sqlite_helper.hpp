#pragma once

#include <sqlite3.h>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <string>
#include "Log.hpp"

using std::cin;
using std::cout;

// 操作流程
// 0.  查看当前数据库在编译阶段是否启动了线程安全
// 1. 连接数据库文件并返回句柄
// 2. 执行语句
// 3. 销毁句柄

class SqliteHelper
{
public:
    typedef int (*SqliteCallback)(void *, int, char **, char **);
    SqliteHelper(const std::string &dbfile) : _dbfile(dbfile), _handler(nullptr) {}

    bool open(int safe_leve = SQLITE_OPEN_FULLMUTEX)
    {
        // int sqlite3_open_v2(const char *filename, sqlite3 **ppDb, int flags, const char *zVfs );
        int ret = sqlite3_open_v2(_dbfile.c_str(), &_handler, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | safe_leve, nullptr);
        if (ret != SQLITE_OK)
        {
            LOG(LogModule::LogLevel::ERROR) << "Create or open sql databases: " << sqlite3_errmsg(_handler) << " fail.";
            return false;
        }
        return true;
    }
    bool exec(const std::string &sql, SqliteCallback cb, void *arg)
    {
        // int sqlite3_exec(sqlite3*, char *sql, int (*callback)(void*,int,char**,char**), void* arg, char **err)
        int ret = sqlite3_exec(_handler, sql.c_str(), cb, arg, nullptr);
        if (ret != SQLITE_OK)
        {
            LOG(LogModule::LogLevel::ERROR) << "Excecut sql: " << sql.c_str() << " fail: " << sqlite3_errmsg(_handler);
            return false;
        }
        return true;
    }
    void close()
    {
        if (_handler)
            sqlite3_close_v2(_handler);
    }
    sqlite3 *handle() const
    {
        return _handler;
    }

private:
    std::string _dbfile;
    sqlite3 *_handler;
};
