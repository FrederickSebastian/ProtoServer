#ifndef _LOG_HPP_
#define _LOG_HPP_

#include <unistd.h>
#include <string>
#include <iostream>
#include <fstream>
#include <filesystem>
#include <ctime>
#include <sstream>
#include <memory>
#include <mutex>

using std::cout;
using std::endl;

namespace LogModule
{
    const std::string Default_path{"./log/"};
    const std::string Default_filename{"log.txt"};

    enum class LogLevel
    {
        DEBUG,
        INFO,
        WARNING,
        ERROR,
        FATAL
    };
    // 头文件中的函数使用 inline，允许多个翻译单元包含而不产生重复定义。
    inline std::string LogLevelToString(LogLevel level)
    {
        switch (level)
        {
        case LogLevel::DEBUG:
            return "DEBUG";
        case LogLevel::INFO:
            return "INFO";
        case LogLevel::WARNING:
            return "WARNING";
        case LogLevel::ERROR:
            return "ERROR";
        case LogLevel::FATAL:
            return "FATAL";
        default:
            return "UNKNOWN";
        }
    }

    inline std::string GetCurrTime()  // get current time
    {
        time_t tm = time(nullptr);
        struct tm curr;
        localtime_r(&tm, &curr);
        char timebuffer[64];
        snprintf(timebuffer, sizeof(timebuffer), "%4d-%02d-%02d %02d:%02d:%02d",
                 curr.tm_year + 1900,
                 curr.tm_mon + 1,  // tm_mon 的范围是 0～11，显示月份需加 1。
                 curr.tm_mday,
                 curr.tm_hour,
                 curr.tm_min,
                 curr.tm_sec);
        return timebuffer;
    }

    // 策略模式
    class Strategy  // 虚基类
    {
    public:
        virtual ~Strategy() = default;
        virtual void SyncMessage(const std::string & mes) = 0; 
        //没有禁用其他函数
    };

    class ConsoleStrategy : public Strategy
    {
    private:
        std::string _message;
        std::mutex _mutex;
    public:
        virtual void SyncMessage(const std::string & mes) override
        {
            std::lock_guard<std::mutex> lock(_mutex);
            std::cerr << mes << endl;
        }
        virtual ~ConsoleStrategy() = default;
    };

    class FileStrategy : public Strategy
    {
    private:
        std::mutex _mutex;
        std::string _output_info;
        std::string _path;
        std::string _filename;
    public:
        FileStrategy(const std::string & path = Default_path, const std::string filename = Default_filename)
            : _path(path), _filename(filename)
        {
            if (std::filesystem::exists(_path))
            {
                return ;
            }
            try
            {
                std::filesystem::create_directory(_path);
            }
            catch(std::filesystem::filesystem_error e)
            {
                std::cerr << e.what() << endl;
            }
        }
        virtual void SyncMessage(const std::string & mes) override
        {
            // 按路径组件拼接，目录末尾有无分隔符都能得到正确的文件位置。
            const auto completed_path = std::filesystem::path(_path) / _filename;
            // RAII 保证打开失败提前返回或发生异常时，也会释放锁。
            std::lock_guard<std::mutex> lock(_mutex);
            std::ofstream file(completed_path, std::ios::app);
            if (file.is_open() != true)
                return ;
            file << mes << '\n';
            file.close();
        }
        virtual ~FileStrategy() override
        {
            ;
        }
    };

    class Log
    {
    private:
        std::unique_ptr<Strategy> _log_strategy;
        // 同一把锁保护策略的替换和整个写入过程，防止旧策略在使用中被销毁。
        std::mutex _strategy_mutex;

        void SyncMessage(const std::string & message)
        {
            std::lock_guard<std::mutex> lock(_strategy_mutex);
            if (_log_strategy)
                _log_strategy->SyncMessage(message);
        }
    public:
        class LogMessage
        {
        private:
            Log & _logger;
            LogLevel _loglevel;
            std::string _filename;
            std::string _time;
            int _line_no;
            pid_t _pid;
            std::string _complete_info;
        public:
            LogMessage(Log & logger, LogLevel level, std::string filename, int lineno)
                : _loglevel(level), _filename(filename), _line_no(lineno), 
                _time(GetCurrTime()),
                _pid(getpid()),
                _logger(logger)
            {
                std::stringstream ss;
                ss << '[' << _time << "] "
                    << '[' << LogLevelToString(_loglevel) << "] " 
                    << "pid: " << _pid
                    << ' ' << _filename
                    << " Line: " << _line_no
                    << endl;
                _complete_info = ss.str();
            }
            ~LogMessage()
            {
                _logger.SyncMessage(_complete_info);
            }
            template<typename T>
            LogMessage & operator<<(const T & info)
            {
                std::stringstream ss;
                ss << info;
                _complete_info += ss.str();
                return *this;
            }
        };

    public:
        Log()
        {
            UseConsoleStrategy();
        }
        ~Log() = default;

        // 可与日志写入并发调用；每条日志在 LogMessage 析构时使用当前策略。
        // Log 对象本身仍须存活到所有使用它的线程和 LogMessage 结束。
        void UseConsoleStrategy(void)
        {
            std::lock_guard<std::mutex> lock(_strategy_mutex);
            _log_strategy = std::make_unique<ConsoleStrategy>();       
        }
        void UseFileStrategy(void)
        {
            std::lock_guard<std::mutex> lock(_strategy_mutex);
            _log_strategy = std::make_unique<FileStrategy>();
        }
        LogMessage operator()(LogLevel l, std::string filename, int line)
        {
            return LogMessage(*this, l, filename, line);
        }  // 也没看懂
    };

    // C++17 inline 变量在多个翻译单元中共享同一个 logger，避免重复定义。
    inline Log logger;
// 使用宏，可以进行代码插入，方便随时获取文件名和行号
#define LOG(type) LogModule::logger(type, __FILE__, __LINE__)
// 使用全局限定名，确保切换全局 logger，不依赖调用处是否存在名为 log 的变量。
#define ENABLE_CONSOLE_LOG_STRATEGY() ::LogModule::logger.UseConsoleStrategy()
#define ENABLE_FILE_LOG_STRATEGY() ::LogModule::logger.UseFileStrategy()
};

#endif
